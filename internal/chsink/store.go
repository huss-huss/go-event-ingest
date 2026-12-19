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
		MaxOpenConns:    4,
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

// transientCodes are server exceptions worth retrying (load, not data).
var transientCodes = map[int32]bool{
	159: true, // TIMEOUT_EXCEEDED
	164: true, // READONLY
	202: true, // TOO_MANY_SIMULTANEOUS_QUERIES
	209: true, // SOCKET_TIMEOUT
	210: true, // NETWORK_ERROR
	241: true, // MEMORY_LIMIT_EXCEEDED
	242: true, // TABLE_IS_READ_ONLY
	252: true, // TOO_MANY_PARTS
	319: true, // UNKNOWN_STATUS_OF_INSERT
	425: true, // SYSTEM_ERROR
}

// isPermanent reports whether err is a server exception about the data
// itself. Connection errors and load-related exceptions are transient.
func isPermanent(err error) bool {
	var ex *clickhouse.Exception
	if !errors.As(err, &ex) {
		return false
	}
	return !transientCodes[ex.Code]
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
