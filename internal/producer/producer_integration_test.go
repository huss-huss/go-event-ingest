//go:build integration

package producer

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go/modules/redpanda"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/huss-huss/go-event-ingest/internal/api"
	"github.com/huss-huss/go-event-ingest/internal/event"
	"github.com/huss-huss/go-event-ingest/internal/record"
)

func TestProduceToRedpanda(t *testing.T) {
	ctx := context.Background()
	rp, err := redpanda.Run(ctx, "redpandadata/redpanda:v26.3.2")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rp.Terminate(context.Background()) })
	broker, err := rp.KafkaSeedBroker(ctx)
	if err != nil {
		t.Fatal(err)
	}

	admin, err := kgo.NewClient(kgo.SeedBrokers(broker))
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	if _, err := kadm.NewClient(admin).CreateTopic(ctx, 3, 1, nil, "events.v1"); err != nil {
		t.Fatal(err)
	}

	p, err := New(Config{Brokers: []string{broker}, Topic: "events.v1", Linger: 5 * time.Millisecond,
		PublishTimeout: 10 * time.Second, MaxBuffered: 10_000, MaxBufferedMB: 16, RetryAfter: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Ping(ctx); err != nil {
		t.Fatalf("ping: %v", err)
	}
	now := time.Now().UTC()
	evs := []event.Event{
		{EventID: "evt_0000001", Type: "page.view", Timestamp: now, UserID: "u1"},
		{EventID: "evt_0000002", Type: "click", Timestamp: now, UserID: "u2"},
	}
	if err := p.Publish(ctx, "acme", now, evs); err != nil {
		t.Fatalf("publish: %v", err)
	}
	if err := p.Close(ctx); err != nil {
		t.Fatal(err)
	}

	cons, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.ConsumeTopics("events.v1"),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer cons.Close()
	got := map[string]record.Record{}
	pctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	for len(got) < 2 {
		fs := cons.PollFetches(pctx)
		if pctx.Err() != nil {
			t.Fatalf("timed out, got %d records", len(got))
		}
		fs.EachRecord(func(r *kgo.Record) {
			rec, err := record.Decode(r.Value)
			if err != nil {
				t.Errorf("decode: %v", err)
				return
			}
			if string(r.Key) != string(rec.Key()) || len(r.Headers) != 2 {
				t.Errorf("bad key/headers: %q %v", r.Key, r.Headers)
			}
			got[rec.EventID] = rec
		})
	}
	if got["evt_0000001"].TenantID != "acme" {
		t.Fatalf("tenant not set: %+v", got)
	}
}

// With no reachable broker, Publish must give up within PublishTimeout and
// report overload (-> 503 + Retry-After), never hang the request.
func TestPublishBrokerDown(t *testing.T) {
	p, err := New(Config{Brokers: []string{"127.0.0.1:1"}, Topic: "events.v1",
		PublishTimeout: time.Second, MaxBuffered: 100, MaxBufferedMB: 16, RetryAfter: 3 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Close(context.Background()) }()
	start := time.Now()
	err = p.Publish(context.Background(), "acme", time.Now(),
		[]event.Event{{EventID: "evt_0000001", Type: "a", Timestamp: time.Now()}})
	var oe *api.OverloadError
	if !errors.As(err, &oe) || oe.Status != 503 || oe.RetryAfter != 3*time.Second {
		t.Fatalf("want 503 overload, got %v", err)
	}
	if d := time.Since(start); d > 4*time.Second {
		t.Fatalf("took %v, should give up near the 1s timeout", d)
	}
}

// A broker that was reachable and then stops: requests must still give up
// within PublishTimeout (regression: ProduceSync hung here).
func TestPublishBrokerStops(t *testing.T) {
	ctx := context.Background()
	rp, err := redpanda.Run(ctx, "redpandadata/redpanda:v26.3.2")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rp.Terminate(context.Background()) })
	broker, err := rp.KafkaSeedBroker(ctx)
	if err != nil {
		t.Fatal(err)
	}
	admin, err := kgo.NewClient(kgo.SeedBrokers(broker))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := kadm.NewClient(admin).CreateTopic(ctx, 1, 1, nil, "events.v1"); err != nil {
		t.Fatal(err)
	}
	admin.Close()
	p, err := New(Config{Brokers: []string{broker}, Topic: "events.v1", PublishTimeout: time.Second,
		MaxBuffered: 1000, MaxBufferedMB: 16, RetryAfter: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer p.cl.Close()
	ev := []event.Event{{EventID: "evt_0000001", Type: "a", Timestamp: time.Now()}}
	if err := p.Publish(ctx, "acme", time.Now(), ev); err != nil {
		t.Fatalf("warm-up publish: %v", err)
	}
	stop := 5 * time.Second
	if err := rp.Stop(ctx, &stop); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	err = p.Publish(ctx, "acme", time.Now(), ev)
	var oe *api.OverloadError
	if !errors.As(err, &oe) || oe.Status != 503 {
		t.Fatalf("want 503 overload, got %v", err)
	}
	if d := time.Since(start); d > 3*time.Second {
		t.Fatalf("took %v with broker stopped", d)
	}
}

// A full client buffer must fail fast (503), not block the request.
func TestPublishBufferFullFailsFast(t *testing.T) {
	p, err := New(Config{Brokers: []string{"127.0.0.1:1"}, Topic: "events.v1", PublishTimeout: 30 * time.Second,
		MaxBuffered: 1, MaxBufferedMB: 16, RetryAfter: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer p.cl.Close()
	ev := []event.Event{{EventID: "evt_0000001", Type: "a", Timestamp: time.Now()}, {EventID: "evt_0000002", Type: "a", Timestamp: time.Now()}}
	start := time.Now()
	err = p.Publish(context.Background(), "acme", time.Now(), ev)
	var oe *api.OverloadError
	if !errors.As(err, &oe) || oe.Status != 503 {
		t.Fatalf("want 503 overload, got %v", err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("took %v; a full buffer must fail fast", d)
	}
}
