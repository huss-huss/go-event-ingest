// Package api implements the HTTP ingest endpoint.
package api

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"strconv"
	"time"

	"github.com/huss-huss/go-event-ingest/internal/event"
	"github.com/huss-huss/go-event-ingest/internal/tenant"
)

// Publisher hands validated events to the stream. Implementations must be
// safe for concurrent use and return quickly: they may refuse with
// ErrOverloaded instead of blocking the request.
type Publisher interface {
	Publish(ctx context.Context, tenantID string, receivedAt time.Time, events []event.Event) error
}

// Response is the body of a successful POST /v1/events.
type Response struct {
	Accepted int               `json:"accepted"`
	Rejected []event.Rejection `json:"rejected,omitempty"`
}

// Handler serves POST /v1/events.
type Handler struct {
	Log    *slog.Logger
	Pub    Publisher
	Limits event.Limits
	Now    func() time.Time
	// Observe, if set, is called once per outcome with the number of events:
	// outcome is accepted, rejected (invalid), rate_limited, overloaded or failed.
	Observe func(tenantID, outcome string, n int)
}

func (h *Handler) observe(tid, outcome string, n int) {
	if h.Observe != nil && n > 0 {
		h.Observe(tid, outcome, n)
	}
}

// ServeHTTP decodes, validates and publishes one batch.
//
// Status codes: 202 some or all events accepted (rejections listed); 400 malformed
// body; 401 no tenant; 413 body too large; 415 wrong content type; 422 every
// event invalid; 429/503 from the publisher's backpressure (with Retry-After).
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	tid := tenant.From(r.Context())
	if tid == "" {
		writeError(w, http.StatusUnauthorized, "missing or invalid API key")
		return
	}
	if mt, _, err := mime.ParseMediaType(r.Header.Get("Content-Type")); err != nil || mt != "application/json" {
		writeError(w, http.StatusUnsupportedMediaType, "Content-Type must be application/json")
		return
	}

	// MaxBytesReader bounds the wire bytes; the second limit bounds the
	// decompressed bytes so a small gzip bomb cannot expand without limit.
	var body io.Reader = http.MaxBytesReader(w, r.Body, h.Limits.MaxBodyBytes)
	switch r.Header.Get("Content-Encoding") {
	case "", "identity":
	case "gzip":
		zr, err := gzip.NewReader(body)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid gzip body")
			return
		}
		defer func() { _ = zr.Close() }()
		body = zr
	default:
		writeError(w, http.StatusUnsupportedMediaType, "Content-Encoding must be gzip or identity")
		return
	}
	lr := &limitedReader{r: body, n: h.Limits.MaxBodyBytes}

	batch, err := event.Decode(lr, h.Limits)
	if err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) || lr.exceeded {
			writeError(w, http.StatusRequestEntityTooLarge, "request body too large")
			return
		}
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	now := h.Now()
	valid, rejected := event.Split(batch, h.Limits, now)
	h.observe(tid, "rejected", len(rejected))
	if len(valid) == 0 {
		writeJSON(w, http.StatusUnprocessableEntity, Response{Rejected: rejected})
		return
	}
	if err := h.Pub.Publish(r.Context(), tid, now, valid); err != nil {
		h.observe(tid, outcomeOf(err), len(valid))
		writePublishError(w, r, h.Log, err)
		return
	}
	h.observe(tid, "accepted", len(valid))
	writeJSON(w, http.StatusAccepted, Response{Accepted: len(valid), Rejected: rejected})
}

// limitedReader allows up to n bytes and fails (instead of silently
// truncating like io.LimitReader) only if a byte beyond n actually exists.
type limitedReader struct {
	r        io.Reader
	n        int64
	exceeded bool
}

func (l *limitedReader) Read(p []byte) (int, error) {
	if l.exceeded {
		return 0, errBodyTooLarge
	}
	if l.n <= 0 {
		var probe [1]byte
		n, err := l.r.Read(probe[:])
		if n > 0 {
			l.exceeded = true
			return 0, errBodyTooLarge
		}
		return 0, err
	}
	if int64(len(p)) > l.n {
		p = p[:l.n]
	}
	n, err := l.r.Read(p)
	l.n -= int64(n)
	return n, err
}

var errBodyTooLarge = errors.New("body too large")

func outcomeOf(err error) string {
	var oe *OverloadError
	switch {
	case errors.As(err, &oe) && oe.Status == http.StatusTooManyRequests:
		return "rate_limited"
	case errors.As(err, &oe):
		return "overloaded"
	case errors.Is(err, context.Canceled):
		return "cancelled"
	default:
		return "failed"
	}
}

// StatusClientClosedRequest (nginx convention) marks requests the client
// abandoned: not a server failure, so it must not burn the availability SLO.
const StatusClientClosedRequest = 499

func writePublishError(w http.ResponseWriter, r *http.Request, log *slog.Logger, err error) {
	var oe *OverloadError
	if errors.As(err, &oe) {
		w.Header().Set("Retry-After", oe.retryAfterSeconds())
		writeError(w, oe.Status, oe.Msg)
		return
	}
	if r.Context().Err() != nil {
		writeError(w, StatusClientClosedRequest, "client closed request")
		return
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusServiceUnavailable, "event stream timeout, retry later")
		return
	}
	log.Error("publish failed", "err", err)
	writeError(w, http.StatusInternalServerError, "internal error")
}

// OverloadError tells the client to back off and retry later.
type OverloadError struct {
	Status     int // 429 (this tenant is over its limit) or 503 (the service is saturated)
	RetryAfter time.Duration
	Msg        string
}

func (e *OverloadError) Error() string { return e.Msg }

func (e *OverloadError) retryAfterSeconds() string {
	s := int64((e.RetryAfter + time.Second - 1) / time.Second)
	if s < 1 {
		s = 1
	}
	return itoa(s)
}

func itoa(n int64) string { return strconv.FormatInt(n, 10) }

type errorBody struct {
	Error string `json:"error"`
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, errorBody{Error: msg})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
