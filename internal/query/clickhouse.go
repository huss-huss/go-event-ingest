package query

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

// limitCtx applies server-side guard rails to every analytics query so a
// heavy query cannot starve the sink's inserts on the same server.
func limitCtx(ctx context.Context) context.Context {
	return clickhouse.Context(ctx, clickhouse.WithSettings(clickhouse.Settings{
		"max_execution_time": 10,
		"max_memory_usage":   500 << 20,
	}))
}

// ClickHouse implements Querier on the events_per_minute rollup.
type ClickHouse struct {
	Conn driver.Conn
}

// bucketExpr maps an allow-listed bucket name to SQL. The value is never
// taken from user input directly.
var bucketExpr = map[string]string{
	"minute": "minute",
	"hour":   "toStartOfHour(minute)",
	"day":    "toStartOfDay(minute)",
}

// Timeseries returns event and user counts per bucket and type.
// Both counts are uniq sketches: exact at small volume, ~1% error at scale,
// duplicate-proof, and they merge correctly across minutes (an hourly bucket
// counts a user once, not once per minute).
func (c *ClickHouse) Timeseries(ctx context.Context, tid string, from, to time.Time, bucket, typ string) ([]Row, error) {
	expr, ok := bucketExpr[bucket]
	if !ok {
		return nil, fmt.Errorf("bad bucket %q", bucket)
	}
	q := `SELECT ` + expr + ` AS bucket, type, uniqMerge(events) AS events, uniqIfMerge(users) AS users
FROM events_per_minute
WHERE tenant_id = ? AND minute >= ? AND minute < ? AND (? = '' OR type = ?)
GROUP BY bucket, type
ORDER BY bucket, type
LIMIT ` + strconv.Itoa(MaxRows+1)
	rows, err := c.Conn.Query(limitCtx(ctx), q, tid, from, to, typ, typ)
	if err != nil {
		return nil, fmt.Errorf("timeseries: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []Row
	for rows.Next() {
		var r Row
		if err := rows.Scan(&r.Bucket, &r.Type, &r.Events, &r.Users); err != nil {
			return nil, fmt.Errorf("timeseries scan: %w", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(out) > MaxRows {
		return nil, ErrTooManyRows
	}
	return out, nil
}

// TopTypes returns the most frequent event types in the window.
func (c *ClickHouse) TopTypes(ctx context.Context, tid string, from, to time.Time, limit int) ([]TypeCount, error) {
	rows, err := c.Conn.Query(limitCtx(ctx), `SELECT type, uniqMerge(events) AS events
FROM events_per_minute
WHERE tenant_id = ? AND minute >= ? AND minute < ?
GROUP BY type ORDER BY events DESC, type LIMIT ?`, tid, from, to, limit)
	if err != nil {
		return nil, fmt.Errorf("top types: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []TypeCount
	for rows.Next() {
		var t TypeCount
		if err := rows.Scan(&t.Type, &t.Events); err != nil {
			return nil, fmt.Errorf("top types scan: %w", err)
		}
		out = append(out, t)
	}
	return out, rows.Err()
}
