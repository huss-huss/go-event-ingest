package query

import (
	"net/http"
	"strconv"
	"time"

	"golang.org/x/time/rate"

	"github.com/huss-huss/go-event-ingest/internal/tenant"
)

// Guard protects the shared ClickHouse from analytics load: each tenant
// gets a query token bucket (429), and the whole service a cap on queries
// running at once (503). Must run after authentication.
func Guard(next http.Handler, tenantIDs []string, rps float64, burst, maxConcurrent int) http.Handler {
	lims := make(map[string]*rate.Limiter, len(tenantIDs))
	for _, id := range tenantIDs {
		lims[id] = rate.NewLimiter(rate.Limit(rps), burst)
	}
	slots := make(chan struct{}, maxConcurrent)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lim, ok := lims[tenant.From(r.Context())]
		if !ok {
			writeErr(w, http.StatusUnauthorized, "unknown tenant")
			return
		}
		now := time.Now()
		res := lim.ReserveN(now, 1)
		if d := res.DelayFrom(now); !res.OK() || d > 0 {
			res.CancelAt(now)
			w.Header().Set("Retry-After", strconv.Itoa(int(d/time.Second)+1))
			writeErr(w, http.StatusTooManyRequests, "query rate limit exceeded")
			return
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			w.Header().Set("Retry-After", "1")
			writeErr(w, http.StatusServiceUnavailable, "too many concurrent queries")
			return
		}
		next.ServeHTTP(w, r)
	})
}
