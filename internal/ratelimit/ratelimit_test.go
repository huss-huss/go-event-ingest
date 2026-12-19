package ratelimit

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/huss-huss/go-event-ingest/internal/api"
	"github.com/huss-huss/go-event-ingest/internal/auth"
	"github.com/huss-huss/go-event-ingest/internal/event"
)

type okPub struct{ n int }

func (o *okPub) Publish(_ context.Context, _ string, _ time.Time, evs []event.Event) error {
	o.n += len(evs)
	return nil
}

func TestPublish(t *testing.T) {
	next := &okPub{}
	p := New(next, []auth.Tenant{{ID: "a", RPS: 1, Burst: 10}, {ID: "b", RPS: 1, Burst: 10}}, nil)
	ctx := context.Background()
	evs := make([]event.Event, 6)

	if err := p.Publish(ctx, "a", time.Now(), evs); err != nil {
		t.Fatalf("first batch: %v", err)
	}
	err := p.Publish(ctx, "a", time.Now(), evs) // 6 > 4 remaining tokens
	var oe *api.OverloadError
	if !errors.As(err, &oe) || oe.Status != 429 || oe.RetryAfter <= 0 {
		t.Fatalf("want 429 with Retry-After, got %v", err)
	}
	// Refused tokens are returned: 4 still available.
	if err := p.Publish(ctx, "a", time.Now(), evs[:4]); err != nil {
		t.Fatalf("tokens not returned after refusal: %v", err)
	}
	// Tenants are isolated.
	if err := p.Publish(ctx, "b", time.Now(), evs); err != nil {
		t.Fatalf("tenant b affected by a: %v", err)
	}
	if err := p.Publish(ctx, "a", time.Now(), make([]event.Event, 11)); !errors.As(err, &oe) {
		t.Fatalf("batch over burst should be refused, got %v", err)
	}
	if err := p.Publish(ctx, "zzz", time.Now(), evs); err == nil {
		t.Fatal("unknown tenant should error")
	}
	if next.n != 16 {
		t.Fatalf("forwarded %d events, want 16", next.n)
	}
}

type failPub struct{}

func (failPub) Publish(context.Context, string, time.Time, []event.Event) error {
	return &api.OverloadError{Status: 503, Msg: "busy"}
}

func TestRefundWhenDownstreamRefuses(t *testing.T) {
	p := New(failPub{}, []auth.Tenant{{ID: "a", RPS: 0.001, Burst: 10}}, nil)
	for range 5 { // 5 x 10 tokens would be impossible without refunds
		err := p.Publish(context.Background(), "a", time.Now(), make([]event.Event, 10))
		var oe *api.OverloadError
		if !errors.As(err, &oe) || oe.Status != 503 {
			t.Fatalf("want downstream 503, got %v", err)
		}
	}
}
