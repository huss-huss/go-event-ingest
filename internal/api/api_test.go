package api

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/huss-huss/go-event-ingest/internal/event"
	"github.com/huss-huss/go-event-ingest/internal/tenant"
)

var now = time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)

type fakePub struct {
	err    error
	tenant string
	n      int
}

func (f *fakePub) Publish(_ context.Context, tid string, _ time.Time, evs []event.Event) error {
	if f.err != nil {
		return f.err
	}
	f.tenant, f.n = tid, len(evs)
	return nil
}

const okBody = `{"events":[{"event_id":"evt_0000001","type":"page.view","ts":"2026-12-19T11:59:00Z"},` +
	`{"event_id":"evt_0000002","type":"BAD","ts":"2026-12-19T11:59:00Z"}]}`

func gz(s string) []byte {
	var b bytes.Buffer
	w := gzip.NewWriter(&b)
	_, _ = w.Write([]byte(s))
	_ = w.Close()
	return b.Bytes()
}

// padTo right-pads a JSON body with spaces to exactly n bytes.
func padTo(s string, n int) string { return s + strings.Repeat(" ", n-len(s)) }

func TestHandler(t *testing.T) {
	small := event.DefaultLimits
	small.MaxBodyBytes = 256
	tests := []struct {
		name       string
		tenant     string
		ctype      string
		encoding   string
		body       []byte
		limits     *event.Limits
		pubErr     error
		want       int
		retryAfter string
		published  int
	}{
		{name: "accepts valid, reports invalid", tenant: "t1", body: []byte(okBody), want: 202, published: 1},
		{name: "gzip", tenant: "t1", encoding: "gzip", body: gz(okBody), want: 202, published: 1},
		{name: "no tenant", body: []byte(okBody), want: 401},
		{name: "wrong content type", tenant: "t1", ctype: "text/plain", body: []byte(okBody), want: 415},
		{name: "content type with charset", tenant: "t1", ctype: "application/json; charset=utf-8", body: []byte(okBody), want: 202, published: 1},
		{name: "unknown encoding", tenant: "t1", encoding: "br", body: []byte(okBody), want: 415},
		{name: "bad gzip", tenant: "t1", encoding: "gzip", body: []byte("nope"), want: 400},
		{name: "malformed", tenant: "t1", body: []byte(`{`), want: 400},
		{name: "all invalid", tenant: "t1", body: []byte(`{"events":[{"event_id":"x"}]}`), want: 422},
		{name: "too large", tenant: "t1", limits: &small, body: []byte(okBody + strings.Repeat(" ", 300)), want: 413},
		{name: "body exactly at limit", tenant: "t1", limits: &small, body: []byte(padTo(okBody, 256)), want: 202, published: 1},
		{name: "gzip decompressing exactly to limit", tenant: "t1", limits: &small, encoding: "gzip",
			body: gz(padTo(okBody, 256)), want: 202, published: 1},
		{name: "gzip bomb", tenant: "t1", limits: &small, encoding: "gzip",
			body: gz(`{"events":[` + strings.Repeat(" ", 10000) + `]}`), want: 413},
		{name: "tenant over limit", tenant: "t1", body: []byte(okBody),
			pubErr: &OverloadError{Status: 429, RetryAfter: 1500 * time.Millisecond, Msg: "rate limited"}, want: 429, retryAfter: "2"},
		{name: "service saturated", tenant: "t1", body: []byte(okBody),
			pubErr: &OverloadError{Status: 503, Msg: "busy"}, want: 503, retryAfter: "1"},
		{name: "publisher failure", tenant: "t1", body: []byte(okBody), pubErr: errors.New("boom"), want: 500},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pub := &fakePub{err: tt.pubErr}
			l := event.DefaultLimits
			if tt.limits != nil {
				l = *tt.limits
			}
			outcomes := map[string]int{}
			h := &Handler{Log: slog.New(slog.DiscardHandler), Pub: pub, Limits: l, Now: func() time.Time { return now },
				Observe: func(_, o string, n int) { outcomes[o] += n }}
			req := httptest.NewRequest(http.MethodPost, "/v1/events", bytes.NewReader(tt.body))
			ct := tt.ctype
			if ct == "" {
				ct = "application/json"
			}
			req.Header.Set("Content-Type", ct)
			if tt.encoding != "" {
				req.Header.Set("Content-Encoding", tt.encoding)
			}
			if tt.tenant != "" {
				req = req.WithContext(tenant.With(req.Context(), tt.tenant))
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != tt.want {
				t.Fatalf("status %d, want %d; body %s", rec.Code, tt.want, rec.Body)
			}
			if got := rec.Header().Get("Retry-After"); got != tt.retryAfter {
				t.Fatalf("Retry-After %q, want %q", got, tt.retryAfter)
			}
			if pub.n != tt.published {
				t.Fatalf("published %d, want %d", pub.n, tt.published)
			}
			if outcomes["accepted"] != tt.published {
				t.Fatalf("observed accepted %d, want %d (%v)", outcomes["accepted"], tt.published, outcomes)
			}
			if tt.want == 429 && outcomes["rate_limited"] != 1 || tt.want == 503 && outcomes["overloaded"] != 1 {
				t.Fatalf("outcomes %v", outcomes)
			}
		})
	}
}

// A client that hangs up gets 499 (not a 5xx, so it cannot burn the
// availability SLO); a server-side publish timeout stays 503 + Retry-After.
func TestPublishCancellation(t *testing.T) {
	tests := []struct {
		name         string
		clientGone   bool
		pubErr       error
		want         int
		wantRetryHdr string
	}{
		{"client closed", true, context.Canceled, StatusClientClosedRequest, ""},
		{"publish timeout", false, context.DeadlineExceeded, http.StatusServiceUnavailable, "1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := &Handler{Log: slog.New(slog.DiscardHandler), Pub: &fakePub{err: tt.pubErr}, Limits: event.DefaultLimits,
				Now: func() time.Time { return now }}
			ctx, cancel := context.WithCancel(tenant.With(context.Background(), "t1"))
			if tt.clientGone {
				cancel()
			} else {
				defer cancel()
			}
			req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/events", bytes.NewReader([]byte(okBody)))
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != tt.want || rec.Header().Get("Retry-After") != tt.wantRetryHdr {
				t.Fatalf("got %d Retry-After %q", rec.Code, rec.Header().Get("Retry-After"))
			}
		})
	}
}
