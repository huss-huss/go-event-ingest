// Package admission bounds the work in flight in the service as a whole.
//
// Every accepted event holds a slot until the stream acknowledges it. When
// all slots are taken (the broker is slow or down), new requests wait at most
// MaxWait and then get 503 + Retry-After. Memory stays bounded and clients
// back off, instead of the process buffering until it is OOM-killed.
package admission

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"golang.org/x/sync/semaphore"

	"github.com/huss-huss/go-event-ingest/internal/api"
	"github.com/huss-huss/go-event-ingest/internal/event"
)

// Publisher is an api.Publisher decorator that limits events in flight.
type Publisher struct {
	next       api.Publisher
	sem        *semaphore.Weighted
	capacity   int64
	maxWait    time.Duration
	retryAfter time.Duration
	inFlight   atomic.Int64
	onReject   func()
}

// New allows at most capacity events in flight; onReject may be nil.
func New(next api.Publisher, capacity int64, maxWait, retryAfter time.Duration, onReject func()) *Publisher {
	if onReject == nil {
		onReject = func() {}
	}
	return &Publisher{next: next, sem: semaphore.NewWeighted(capacity), capacity: capacity,
		maxWait: maxWait, retryAfter: retryAfter, onReject: onReject}
}

// InFlight returns the number of events currently admitted (queue depth).
func (p *Publisher) InFlight() int64 { return p.inFlight.Load() }

// Capacity returns the configured maximum.
func (p *Publisher) Capacity() int64 { return p.capacity }

// Publish admits the batch, forwards it and releases its slots when done.
func (p *Publisher) Publish(ctx context.Context, tid string, at time.Time, events []event.Event) error {
	n := int64(len(events))
	if n > p.capacity {
		return fmt.Errorf("admission: batch %d larger than capacity %d", n, p.capacity)
	}
	wctx, cancel := context.WithTimeout(ctx, p.maxWait)
	err := p.sem.Acquire(wctx, n)
	cancel()
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err() // the client went away; not overload
		}
		if errors.Is(err, context.DeadlineExceeded) {
			p.onReject()
			return &api.OverloadError{Status: 503, RetryAfter: p.retryAfter, Msg: "service overloaded, retry later"}
		}
		return err
	}
	p.inFlight.Add(n)
	defer func() {
		p.inFlight.Add(-n)
		p.sem.Release(n)
	}()
	return p.next.Publish(ctx, tid, at, events)
}
