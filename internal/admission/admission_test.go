package admission

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/huss-huss/go-event-ingest/internal/api"
	"github.com/huss-huss/go-event-ingest/internal/event"
)

type blockPub struct{ release chan struct{} }

func (b *blockPub) Publish(ctx context.Context, _ string, _ time.Time, _ []event.Event) error {
	select {
	case <-b.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestBackpressure(t *testing.T) {
	next := &blockPub{release: make(chan struct{})}
	p := New(next, 10, 20*time.Millisecond, 2*time.Second, nil)
	ctx := context.Background()

	done := make(chan error, 1)
	go func() { done <- p.Publish(ctx, "t", time.Now(), make([]event.Event, 8)) }()
	deadline := time.Now().Add(time.Second)
	for p.InFlight() != 8 {
		if time.Now().After(deadline) {
			t.Fatal("first batch never admitted")
		}
		time.Sleep(time.Millisecond)
	}

	// 8 + 5 > 10: must be refused with 503 after MaxWait, not block.
	err := p.Publish(ctx, "t", time.Now(), make([]event.Event, 5))
	var oe *api.OverloadError
	if !errors.As(err, &oe) || oe.Status != 503 || oe.RetryAfter != 2*time.Second {
		t.Fatalf("want 503 overload, got %v", err)
	}

	close(next.release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if p.InFlight() != 0 {
		t.Fatalf("in flight %d after completion", p.InFlight())
	}
	if err := p.Publish(ctx, "t", time.Now(), make([]event.Event, 10)); err != nil {
		t.Fatalf("capacity not released: %v", err)
	}
	if err := p.Publish(ctx, "t", time.Now(), make([]event.Event, 11)); err == nil {
		t.Fatal("batch larger than capacity must error")
	}
}

func TestClientCancelIsNotOverload(t *testing.T) {
	next := &blockPub{release: make(chan struct{})}
	p := New(next, 1, time.Second, time.Second, nil)
	go func() { _ = p.Publish(context.Background(), "t", time.Now(), make([]event.Event, 1)) }()
	for p.InFlight() != 1 {
		time.Sleep(time.Millisecond)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := p.Publish(ctx, "t", time.Now(), make([]event.Event, 1))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("want context.Canceled, got %v", err)
	}
	close(next.release)
}
