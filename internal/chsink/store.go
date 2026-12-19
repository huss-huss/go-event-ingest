// Package chsink writes event records to ClickHouse.
package chsink

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"sort"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"github.com/huss-huss/go-event-ingest/internal/consumer"
	"github.com/huss-huss/go-event-ingest/internal/record"
)

//go:embed migrations/*.sql
var migrations embed.FS

// Config holds connection settings.
type Config struct {
	Addr     []string
	Database string
	Username string
	Password string
	MaxConns int // connection pool size; 0 = 4. query-api sets it above its query concurrency.
}

// Store is a ClickHouse-backed event store.
type Store struct {
	conn driver.Conn
}

// Open connects to ClickHouse (native protocol, lz4 compression).
func Open(ctx context.Context, cfg Config) (*Store, error) {
	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr:            cfg.Addr,
		Auth:            clickhouse.Auth{Database: cfg.Database, Username: cfg.Username, Password: cfg.Password},
		Compression:     &clickhouse.Compression{Method: clickhouse.CompressionLZ4},
		DialTimeout:     5 * time.Second,
		MaxOpenConns:    poolSize(cfg.MaxConns),
		ConnMaxLifetime: time.Hour,
		ReadTimeout:     30 * time.Second,
	})
	if err != nil {
		return nil, fmt.Errorf("clickhouse open: %w", err)
	}
	s := &Store{conn: conn}
	if err := s.Ping(ctx); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return s, nil
}

// Conn exposes the driver connection (used by the query API).
func (s *Store) Conn() driver.Conn { return s.conn }

// Ping checks connectivity.
func (s *Store) Ping(ctx context.Context) error {
	if err := s.conn.Ping(ctx); err != nil {
		return fmt.Errorf("clickhouse ping: %w", err)
	}
	return nil
}

// Close closes the connection pool.
func (s *Store) Close() error { return s.conn.Close() }

// Migrate applies the embedded migrations in file-name order. Each file is
// idempotent (IF NOT EXISTS), so running it on every start is safe. Files may
// hold several statements separated by ";\n".
func (s *Store) Migrate(ctx context.Context) error {
	names, err := fs.Glob(migrations, "migrations/*.sql")
	if err != nil {
		return err
	}
	sort.Strings(names)
	for _, n := range names {
		b, err := migrations.ReadFile(n)
		if err != nil {
			return err
		}
		for _, stmt := range splitStatements(string(b)) {
			if err := s.conn.Exec(ctx, stmt); err != nil {
				return fmt.Errorf("migration %s: %w", n, err)
			}
		}
	}
	return nil
}

func splitStatements(sql string) []string {
	var out []string
	for _, part := range strings.Split(sql, ";\n") {
		var lines []string
		for _, l := range strings.Split(part, "\n") {
			if t := strings.TrimSpace(l); t != "" && !strings.HasPrefix(t, "--") {
				lines = append(lines, l)
			}
		}
		if stmt := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(strings.Join(lines, "\n")), ";")); stmt != "" {
			out = append(out, stmt)
		}
	}
	return out
}

// Insert writes records as one batch (one INSERT = one part in ClickHouse;
// large, infrequent inserts are what MergeTree wants).
func (s *Store) Insert(ctx context.Context, recs []record.Record) error {
	if len(recs) == 0 {
		return nil
	}
	b, err := s.conn.PrepareBatch(ctx, "INSERT INTO events (tenant_id, event_id, type, ts, received_at, user_id, session_id, properties)")
	if err != nil {
		return fmt.Errorf("clickhouse prepare: %w", err)
	}
	defer func() { _ = b.Abort() }()
	for i := range recs {
		r := &recs[i]
		props := string(r.Properties)
		if props == "" {
			props = "{}"
		}
		if err := b.Append(r.TenantID, r.EventID, r.Type, r.Timestamp, r.ReceivedAt, r.UserID, r.SessionID, props); err != nil {
			// Client-side conversion failure: this row can never be inserted.
			return fmt.Errorf("clickhouse append row %d: %w: %w", i, consumer.ErrPermanent, err)
		}
	}
	if err := b.Send(); err != nil {
		if isPermanent(err) {
			return fmt.Errorf("clickhouse send: %w: %w", consumer.ErrPermanent, err)
		}
		return fmt.Errorf("clickhouse send: %w", err)
	}
	return nil
}

// permanentCodes are server exceptions about the data itself: retrying the
// same rows can never succeed, so they are bisected out to the DLQ. Anything
// else (disk full, memory, Keeper, replicas, timeouts, unknown codes) is
// retried: sending healthy rows to the DLQ during an outage is worse than
// stalling, which the lag/freshness alerts already page on.
var permanentCodes = map[int32]bool{
	6:   true, // CANNOT_PARSE_TEXT
	27:  true, // CANNOT_PARSE_INPUT_ASSERTION_FAILED
	41:  true, // CANNOT_PARSE_DATETIME
	53:  true, // TYPE_MISMATCH
	69:  true, // ARGUMENT_OUT_OF_BOUND
	70:  true, // CANNOT_CONVERT_TYPE
	72:  true, // CANNOT_PARSE_NUMBER
	117: true, // INCORRECT_DATA
	130: true, // CANNOT_READ_ARRAY_FROM_TEXT
	131: true, // TOO_LARGE_STRING_SIZE
	321: true, // VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE
	349: true, // CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN
}

// isPermanent reports whether err is a server exception about the data
// itself (allow-list). Everything else is treated as transient.
func isPermanent(err error) bool {
	var ex *clickhouse.Exception
	if !errors.As(err, &ex) {
		return false
	}
	return permanentCodes[ex.Code]
}

// OpenRetry calls Open until it succeeds, attempts run out or ctx ends: in
// compose/Kubernetes ClickHouse may come up after the service.
func OpenRetry(ctx context.Context, cfg Config, attempts int, wait time.Duration, onRetry func(int, error)) (*Store, error) {
	for attempt := 1; ; attempt++ {
		octx, cancel := context.WithTimeout(ctx, 10*time.Second)
		s, err := Open(octx, cfg)
		cancel()
		if err == nil {
			return s, nil
		}
		if attempt >= attempts || ctx.Err() != nil {
			return nil, err
		}
		if onRetry != nil {
			onRetry(attempt, err)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(wait):
		}
	}
}

func poolSize(n int) int {
	if n <= 0 {
		return 4
	}
	return n
}
