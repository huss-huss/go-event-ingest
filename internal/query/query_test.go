package query

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/huss-huss/go-event-ingest/internal/tenant"
)

type fakeQ struct {
	tenant, bucket, typ string
	from, to            time.Time
	err                 error
}

func (f *fakeQ) Timeseries(_ context.Context, tid string, from, to time.Time, bucket, typ string) ([]Row, error) {
	f.tenant, f.from, f.to, f.bucket, f.typ = tid, from, to, bucket, typ
	return nil, f.err
}

func (f *fakeQ) TopTypes(_ context.Context, tid string, from, to time.Time, _ int) ([]TypeCount, error) {
	f.tenant, f.from, f.to = tid, from, to
	return []TypeCount{{Type: "a", Events: 1}}, f.err
}

func TestHandler(t *testing.T) {
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	tests := []struct {
		name, url string
		err       error
		want      int
	}{
		{"default window", "/v1/stats/timeseries", nil, 200},
		{"hour bucket", "/v1/stats/timeseries?bucket=hour&from=2026-12-01T00:00:00Z&to=2026-12-19T00:00:00Z", nil, 200},
		{"bad bucket", "/v1/stats/timeseries?bucket=week", nil, 400},
		{"minute range too big", "/v1/stats/timeseries?from=2026-12-01T00:00:00Z", nil, 400},
		{"range too big", "/v1/stats/timeseries?bucket=day&from=2026-01-01T00:00:00Z", nil, 400},
		{"from after to", "/v1/stats/timeseries?from=2026-12-19T13:00:00Z", nil, 400},
		{"bad from", "/v1/stats/timeseries?from=yesterday", nil, 400},
		{"bad type", "/v1/stats/timeseries?type=DROP%20TABLE", nil, 400},
		{"store down", "/v1/stats/timeseries", errors.New("down"), 503},
		{"too many rows", "/v1/stats/timeseries", ErrTooManyRows, 400},
		{"top types", "/v1/stats/top-types?limit=5", nil, 200},
		{"top types bad limit", "/v1/stats/top-types?limit=1000", nil, 400},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			q := &fakeQ{err: tt.err}
			h := &Handler{Q: q, Log: slog.New(slog.DiscardHandler), Now: func() time.Time { return now }}
			mux := http.NewServeMux()
			h.Register(mux, func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					next.ServeHTTP(w, r.WithContext(tenant.With(r.Context(), "acme")))
				})
			})
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, tt.url, nil))
			if rec.Code != tt.want {
				t.Fatalf("status %d, want %d: %s", rec.Code, tt.want, rec.Body)
			}
			if tt.want == 200 && q.tenant != "acme" {
				t.Fatalf("query not scoped to tenant: %q", q.tenant)
			}
		})
	}
}
