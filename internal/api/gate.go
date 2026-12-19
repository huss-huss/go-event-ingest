package api

import (
	"net/http"
	"strconv"
	"time"
)

// Gate bounds how many requests may be reading and decoding at once. The
// admission semaphore counts events only after a body is decoded; without
// this gate any number of 1 MiB bodies (several decoded copies each) could
// be in memory together and the pod would be OOM-killed instead of shedding
// load. Worst case memory is about n x 4 MiB.
func Gate(next http.Handler, n int, wait, retryAfter time.Duration) http.Handler {
	slots := make(chan struct{}, n)
	ra := strconv.Itoa(max(1, int(retryAfter.Round(time.Second)/time.Second)))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t := time.NewTimer(wait)
		defer t.Stop()
		select {
		case slots <- struct{}{}:
		case <-t.C:
			w.Header().Set("Retry-After", ra)
			writeError(w, http.StatusServiceUnavailable, "server busy, retry later")
			return
		case <-r.Context().Done():
			writeError(w, StatusClientClosedRequest, "client closed request")
			return
		}
		defer func() { <-slots }()
		next.ServeHTTP(w, r)
	})
}
