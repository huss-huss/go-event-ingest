// Package query serves tenant-scoped analytics from the ClickHouse rollups.
//
// Every query is parameterised (no string-built SQL) and filtered by the
// authenticated tenant, so one tenant can never read another's data.
package query

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"regexp"
	"strconv"
	"time"

	"github.com/huss-huss/go-event-ingest/internal/tenant"
)

// Row is one bucket of the time series.
type Row struct {
	Bucket time.Time `json:"bucket"`
	Type   string    `json:"type"`
	Events uint64    `json:"events"`
	Users  uint64    `json:"users"`
}

// TypeCount is one entry of the top-types list.
type TypeCount struct {
	Type   string `json:"type"`
	Events uint64 `json:"events"`
}

// Querier runs the analytics queries.
type Querier interface {
	Timeseries(ctx context.Context, tenantID string, from, to time.Time, bucket, typ string) ([]Row, error)
	TopTypes(ctx context.Context, tenantID string, from, to time.Time, limit int) ([]TypeCount, error)
}

// MaxRows caps a time series response; larger results are refused (400)
// rather than silently truncated.
const MaxRows = 10_000

// ErrTooManyRows means the result would exceed MaxRows.
var ErrTooManyRows = errors.New("result too large")

// MaxRange bounds how much data one request may scan.
const MaxRange = 31 * 24 * time.Hour

var typeRE = regexp.MustCompile(`^[a-z][a-z0-9_.]{0,63}$`)

// Handler exposes the query endpoints.
type Handler struct {
	Q   Querier
	Log *slog.Logger
	Now func() time.Time
}

// Register mounts the endpoints on mux; wrap must authenticate.
func (h *Handler) Register(mux *http.ServeMux, wrap func(http.Handler) http.Handler) {
	mux.Handle("GET /v1/stats/timeseries", wrap(http.HandlerFunc(h.timeseries)))
	mux.Handle("GET /v1/stats/top-types", wrap(http.HandlerFunc(h.topTypes)))
}

func (h *Handler) timeseries(w http.ResponseWriter, r *http.Request) {
	from, to, ok := h.window(w, r)
	if !ok {
		return
	}
	bucket := r.URL.Query().Get("bucket")
	switch bucket {
	case "":
		bucket = "minute"
	case "minute", "hour", "day":
	default:
		writeErr(w, http.StatusBadRequest, "bucket must be minute, hour or day")
		return
	}
	if bucket == "minute" && to.Sub(from) > 48*time.Hour {
		writeErr(w, http.StatusBadRequest, "minute buckets allow at most 48h")
		return
	}
	typ := r.URL.Query().Get("type")
	if typ != "" && !typeRE.MatchString(typ) {
		writeErr(w, http.StatusBadRequest, "invalid type")
		return
	}
	rows, err := h.Q.Timeseries(r.Context(), tenant.From(r.Context()), from, to, bucket, typ)
	if err != nil {
		h.fail(w, err)
		return
	}
	writeJSON(w, map[string]any{"from": from, "to": to, "bucket": bucket, "rows": nonNil(rows)})
}

func (h *Handler) topTypes(w http.ResponseWriter, r *http.Request) {
	from, to, ok := h.window(w, r)
	if !ok {
		return
	}
	limit := 10
	if v := r.URL.Query().Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 100 {
			writeErr(w, http.StatusBadRequest, "limit must be 1-100")
			return
		}
		limit = n
	}
	rows, err := h.Q.TopTypes(r.Context(), tenant.From(r.Context()), from, to, limit)
	if err != nil {
		h.fail(w, err)
		return
	}
	writeJSON(w, map[string]any{"from": from, "to": to, "types": nonNil(rows)})
}

// window parses from/to (RFC 3339); default is the last hour.
func (h *Handler) window(w http.ResponseWriter, r *http.Request) (time.Time, time.Time, bool) {
	now := h.Now().UTC()
	from, to := now.Add(-time.Hour), now
	var err error
	if v := r.URL.Query().Get("from"); v != "" {
		if from, err = time.Parse(time.RFC3339, v); err != nil {
			writeErr(w, http.StatusBadRequest, "from must be RFC 3339")
			return from, to, false
		}
	}
	if v := r.URL.Query().Get("to"); v != "" {
		if to, err = time.Parse(time.RFC3339, v); err != nil {
			writeErr(w, http.StatusBadRequest, "to must be RFC 3339")
			return from, to, false
		}
	}
	if !from.Before(to) || to.Sub(from) > MaxRange {
		writeErr(w, http.StatusBadRequest, "need from < to and a range of at most 31 days")
		return from, to, false
	}
	return from.UTC(), to.UTC(), true
}

func (h *Handler) fail(w http.ResponseWriter, err error) {
	if errors.Is(err, ErrTooManyRows) {
		writeErr(w, http.StatusBadRequest, "result exceeds 10000 rows: use a larger bucket, a type filter or a shorter range")
		return
	}
	h.Log.Error("query failed", "err", err)
	writeErr(w, http.StatusServiceUnavailable, "analytics store unavailable")
}

func nonNil[T any](s []T) []T {
	if s == nil {
		return []T{}
	}
	return s
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}
