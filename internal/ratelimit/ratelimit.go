// Package ratelimit enforces per-tenant event rate limits with token buckets.
//
// Limits count events, not requests: one 500-event batch costs 500 tokens, so
// a tenant cannot dodge its limit by batching harder. Over-limit requests are
// refused at once with 429 and an exact Retry-After (never queued), which
// keeps one noisy tenant from consuming capacity shared with everyone else.
package ratelimit

import (
	"context"
	"fmt"
	"time"

	"golang.org/x/time/rate"

	"github.com/huss-huss/go-event-ingest/internal/api"
	"github.com/huss-huss/go-event-ingest/internal/auth"
	"github.com/huss-huss/go-event-ingest/internal/event"
)

// Publisher is an api.Publisher decorator that applies per-tenant limits.
type Publisher struct {
	next     api.Publisher
	limiters map[string]*rate.Limiter // fixed at startup: no locking, no unbounded growth
	onReject func(tenantID string)
}

// New builds limiters for every tenant. onReject may be nil.
func New(next api.Publisher, ts []auth.Tenant, onReject func(string)) *Publisher {
	m := make(map[string]*rate.Limiter, len(ts))
	for _, t := range ts {
		m[t.ID] = rate.NewLimiter(rate.Limit(t.RPS), t.Burst)
	}
	if onReject == nil {
		onReject = func(string) {}
	}
	return &Publisher{next: next, limiters: m, onReject: onReject}
}

// Publish takes len(events) tokens or refuses with a 429 OverloadError.
func (p *Publisher) Publish(ctx context.Context, tid string, at time.Time, events []event.Event) error {
	lim, ok := p.limiters[tid]
	if !ok {
		return fmt.Errorf("ratelimit: unknown tenant %q", tid)
	}
	now := time.Now()
	r := lim.ReserveN(now, len(events))
	if !r.OK() {
		p.onReject(tid)
		return &api.OverloadError{Status: 429, RetryAfter: time.Minute,
			Msg: fmt.Sprintf("batch of %d events exceeds tenant burst %d", len(events), lim.Burst())}
	}
	if d := r.DelayFrom(now); d > 0 {
		r.CancelAt(now) // give the tokens back: we refuse rather than wait
		p.onReject(tid)
		return &api.OverloadError{Status: 429, RetryAfter: d, Msg: "tenant rate limit exceeded"}
	}
	err := p.next.Publish(ctx, tid, at, events)
	if err != nil {
		// The service, not the tenant, refused (overload, cancel, failure):
		// don't charge the tenant for events that were never accepted.
		// CancelAt(now), not time.Now(): x/time/rate ignores cancels issued
		// after a reservation's act time, and this one acted at now.
		r.CancelAt(now)
	}
	return err
}
