//go:build integration

package consumer_test

import (
	"context"
	"encoding/json"
	"log/slog"
	"testing"
	"time"

	tcch "github.com/testcontainers/testcontainers-go/modules/clickhouse"
	"github.com/testcontainers/testcontainers-go/modules/redpanda"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/huss-huss/go-event-ingest/internal/chsink"
	"github.com/huss-huss/go-event-ingest/internal/consumer"
	"github.com/huss-huss/go-event-ingest/internal/record"
)

// End to end: valid, duplicate and poison records go through the sink.
func TestSinkEndToEnd(t *testing.T) {
	ctx := context.Background()
	rp, err := redpanda.Run(ctx, "redpandadata/redpanda:v26.3.2")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rp.Terminate(context.Background()) })
	ch, err := tcch.Run(ctx, "clickhouse/clickhouse-server:26.8.69.10-alpine",
		tcch.WithUsername("test"), tcch.WithPassword("test"), tcch.WithDatabase("events"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ch.Terminate(context.Background()) })
	broker, _ := rp.KafkaSeedBroker(ctx)
	chAddr, err := ch.ConnectionHost(ctx)
	if err != nil {
		t.Fatal(err)
	}

	store, err := chsink.Open(ctx, chsink.Config{Addr: []string{chAddr}, Database: "events", Username: "test", Password: "test"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()
	if err := store.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := store.Migrate(ctx); err != nil { // idempotent
		t.Fatalf("second migrate: %v", err)
	}

	cl, err := kgo.NewClient(kgo.SeedBrokers(broker))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if _, err := kadm.NewClient(cl).CreateTopics(ctx, 3, 1, nil, "events.v1", "events.dlq.v1"); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	mk := func(id string) []byte {
		b, _ := json.Marshal(record.Record{TenantID: "acme", EventID: id, Type: "page.view", Timestamp: now,
			ReceivedAt: now, UserID: "u1", Properties: json.RawMessage(`{"p":"/"}`)})
		return b
	}
	in := [][]byte{mk("evt_0000001"), mk("evt_0000002"), mk("evt_0000001"), []byte("not json")}
	for _, v := range in {
		if err := cl.ProduceSync(ctx, &kgo.Record{Topic: "events.v1", Value: v}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}

	var batches int
	c, err := consumer.New(consumer.Config{Brokers: []string{broker}, Topic: "events.v1", DLQTopic: "events.dlq.v1", Group: "sink-test",
		MaxBatch: 100, FetchMaxWait: 200 * time.Millisecond}, store, slog.New(slog.DiscardHandler),
		consumer.Hooks{Batch: func(int, time.Duration) { batches++ }})
	if err != nil {
		t.Fatal(err)
	}
	rctx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- c.Run(rctx) }()

	deadline := time.Now().Add(30 * time.Second)
	var n uint64
	for time.Now().Before(deadline) {
		if err := store.Conn().QueryRow(ctx, "SELECT count() FROM events FINAL").Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n == 2 {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if n != 2 {
		t.Fatalf("rows after FINAL = %d, want 2 (duplicate collapsed)", n)
	}

	// Poison record is in the DLQ with diagnostic headers.
	dl, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.ConsumeTopics("events.dlq.v1"),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer dl.Close()
	pctx, pcancel := context.WithTimeout(ctx, 15*time.Second)
	defer pcancel()
	var dlq []*kgo.Record
	for len(dlq) == 0 && pctx.Err() == nil {
		dlq = append(dlq, dl.PollFetches(pctx).Records()...)
	}
	if len(dlq) != 1 || string(dlq[0].Value) != "not json" {
		t.Fatalf("dlq = %v", dlq)
	}
	hdr := map[string]string{}
	for _, h := range dlq[0].Headers {
		hdr[h.Key] = string(h.Value)
	}
	if hdr["dlq.error"] == "" || hdr["dlq.source_topic"] != "events.v1" {
		t.Fatalf("dlq headers %v", hdr)
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run: %v", err)
	}

	// Offsets were committed: a new member of the group gets nothing to redo.
	adm := kadm.NewClient(cl)
	offs, err := adm.FetchOffsets(ctx, "sink-test")
	if err != nil {
		t.Fatal(err)
	}
	var committed int64
	offs.Each(func(o kadm.OffsetResponse) { committed += o.At })
	if committed != int64(len(in)) {
		t.Fatalf("committed offsets sum %d, want %d", committed, len(in))
	}
}
