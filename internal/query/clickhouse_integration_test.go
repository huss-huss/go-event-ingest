//go:build integration

package query

import (
	"context"
	"testing"
	"time"

	tcch "github.com/testcontainers/testcontainers-go/modules/clickhouse"

	"github.com/huss-huss/go-event-ingest/internal/chsink"
	"github.com/huss-huss/go-event-ingest/internal/record"
)

// Duplicates inserted before any merge must not inflate rollup counts, and
// tenants must not see each other's data.
func TestRollups(t *testing.T) {
	ctx := context.Background()
	ch, err := tcch.Run(ctx, "clickhouse/clickhouse-server:26.8.69.10-alpine",
		tcch.WithUsername("test"), tcch.WithPassword("test"), tcch.WithDatabase("events"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ch.Terminate(context.Background()) })
	addr, err := ch.ConnectionHost(ctx)
	if err != nil {
		t.Fatal(err)
	}
	st, err := chsink.Open(ctx, chsink.Config{Addr: []string{addr}, Database: "events", Username: "test", Password: "test"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()
	if err := st.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	m := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)
	rec := func(tid, id, typ, user string, ts time.Time) record.Record {
		return record.Record{TenantID: tid, EventID: id, Type: typ, Timestamp: ts, ReceivedAt: ts, UserID: user}
	}
	batch := []record.Record{
		rec("acme", "e1", "page.view", "u1", m),
		rec("acme", "e2", "page.view", "u2", m.Add(10*time.Second)),
		rec("acme", "e3", "click", "u1", m.Add(70*time.Second)),
		rec("acme", "e4", "click", "", m.Add(75*time.Second)), // anonymous: not a user
		rec("globex", "g1", "page.view", "x", m),
	}
	if err := st.Insert(ctx, batch); err != nil {
		t.Fatal(err)
	}
	if err := st.Insert(ctx, batch[:2]); err != nil { // redelivery
		t.Fatal(err)
	}
	q := &ClickHouse{Conn: st.Conn()}
	rows, err := q.Timeseries(ctx, "acme", m, m.Add(time.Hour), "minute", "")
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 || rows[0].Events != 2 || rows[0].Users != 2 || rows[1].Type != "click" || rows[1].Events != 2 || rows[1].Users != 1 {
		t.Fatalf("minute rows %+v", rows)
	}
	rows, err = q.Timeseries(ctx, "acme", m, m.Add(time.Hour), "hour", "page.view")
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].Events != 2 {
		t.Fatalf("hour rows %+v", rows)
	}
	top, err := q.TopTypes(ctx, "acme", m, m.Add(time.Hour), 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(top) != 2 || top[0].Type != "click" || top[0].Events != 2 || top[1].Events != 2 {
		t.Fatalf("top %+v", top)
	}
	g, err := q.TopTypes(ctx, "globex", m, m.Add(time.Hour), 10)
	if err != nil || len(g) != 1 || g[0].Events != 1 {
		t.Fatalf("globex %+v %v", g, err)
	}
}
