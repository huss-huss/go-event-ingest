// Package health serves liveness and readiness probes.
//
// Liveness (/healthz) answers "is the process alive?" and never touches
// dependencies, so a slow broker cannot make Kubernetes restart healthy pods.
// Readiness (/readyz) runs every registered Check and fails while any check
// fails or while the process is draining for shutdown.
package health

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// Check reports whether one dependency is usable.
type Check func(ctx context.Context) error

// Handler holds readiness checks and the draining flag.
type Handler struct {
	mu       sync.RWMutex
	checks   map[string]Check
	draining atomic.Bool
	timeout  time.Duration
}

// New returns a Handler whose checks each get the given timeout.
func New(timeout time.Duration) *Handler {
	return &Handler{checks: map[string]Check{}, timeout: timeout}
}

// Add registers a named readiness check.
func (h *Handler) Add(name string, c Check) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.checks[name] = c
}

// SetDraining marks the process as shutting down; readiness then fails so
// load balancers stop sending new traffic before the server closes.
func (h *Handler) SetDraining() { h.draining.Store(true) }

// Live is the liveness handler.
func (h *Handler) Live(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// Ready is the readiness handler.
func (h *Handler) Ready(w http.ResponseWriter, r *http.Request) {
	if h.draining.Load() {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "draining"})
		return
	}
	h.mu.RLock()
	checks := make(map[string]Check, len(h.checks))
	for k, v := range h.checks {
		checks[k] = v
	}
	h.mu.RUnlock()

	ctx, cancel := context.WithTimeout(r.Context(), h.timeout)
	defer cancel()

	type result struct {
		name string
		err  error
	}
	results := make(chan result, len(checks))
	for name, c := range checks {
		go func() { results <- result{name, c(ctx)} }()
	}
	// Collect until every check answers or the deadline passes; a check that
	// ignores ctx cannot hang the probe (its goroutine writes to a buffered chan).
	failed := map[string]string{}
	pending := make(map[string]struct{}, len(checks))
	for name := range checks {
		pending[name] = struct{}{}
	}
collect:
	for len(pending) > 0 {
		select {
		case res := <-results:
			delete(pending, res.name)
			if res.err != nil {
				failed[res.name] = res.err.Error()
			}
		case <-ctx.Done():
			for name := range pending {
				failed[name] = ctx.Err().Error()
			}
			break collect
		}
	}
	if len(failed) > 0 {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"status": "not ready", "failed": failed})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

// UntilFirstSuccess wraps a check so it gates readiness only until it passes
// once. Use it for shared dependencies (the broker): a broker outage should
// produce fast 503 + Retry-After from every pod, not pull every pod out of
// the load balancer at once (which turns into connection errors for clients).
func UntilFirstSuccess(c Check) Check {
	var ok atomic.Bool
	return func(ctx context.Context) error {
		if ok.Load() {
			return nil
		}
		if err := c(ctx); err != nil {
			return err
		}
		ok.Store(true)
		return nil
	}
}
