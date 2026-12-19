package query

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/huss-huss/go-event-ingest/internal/tenant"
)

func TestGuard(t *testing.T) {
	block := make(chan struct{})
	started := make(chan struct{}, 1)
	h := Guard(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		started <- struct{}{}
		<-block
	}), []string{"a", "b"}, 0.001, 2, 1)
	req := func(tid string) *http.Request {
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		return r.WithContext(tenant.With(r.Context(), tid))
	}

	first := make(chan struct{})
	go func() { h.ServeHTTP(httptest.NewRecorder(), req("a")); close(first) }() // takes the only slot
	<-started
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req("b"))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("concurrency cap: got %d", rec.Code)
	}
	close(block)
	<-first // slot released

	// Tenant a has burst 2; one used above.
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req("a"))
	if rec.Code != http.StatusOK {
		t.Fatalf("second query: %d", rec.Code)
	}
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req("a"))
	if rec.Code != http.StatusTooManyRequests || rec.Header().Get("Retry-After") == "" {
		t.Fatalf("rate limit: %d", rec.Code)
	}
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req("zzz"))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unknown tenant: %d", rec.Code)
	}
}
