// Package event defines the wire format of client events and validates it.
//
// The ingest API is the trust boundary: everything downstream (the stream,
// the sink, ClickHouse) assumes events passed these rules.
package event

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"time"
)

// Limits are the per-request and per-event bounds the API enforces.
type Limits struct {
	MaxBodyBytes  int64         // whole request body
	MaxBatch      int           // events per request
	MaxEventBytes int           // encoded properties per event
	MaxProperties int           // keys in properties
	MaxPast       time.Duration // oldest accepted client timestamp
	MaxFuture     time.Duration // clock skew tolerance
}

// DefaultLimits are sized for clickstream traffic.
var DefaultLimits = Limits{
	MaxBodyBytes:  1 << 20,
	MaxBatch:      500,
	MaxEventBytes: 16 << 10,
	MaxProperties: 64,
	MaxPast:       7 * 24 * time.Hour,
	MaxFuture:     time.Hour,
}

// Event is one client event as received over HTTP.
//
// EventID is the client-generated idempotency key: retries of the same event
// carry the same ID, and the sink deduplicates on (tenant, event_id).
type Event struct {
	EventID    string          `json:"event_id"`
	Type       string          `json:"type"`
	Timestamp  time.Time       `json:"ts"`
	UserID     string          `json:"user_id,omitempty"`
	SessionID  string          `json:"session_id,omitempty"`
	Properties json.RawMessage `json:"properties,omitempty"`
}

// Batch is the request body of POST /v1/events. Events stay raw until Split
// so one malformed event is rejected on its own instead of failing the batch.
type Batch struct {
	Events []json.RawMessage `json:"events"`
}

// Rejection explains why one event in a batch was refused.
type Rejection struct {
	Index   int    `json:"index"`
	EventID string `json:"event_id,omitempty"`
	Reason  string `json:"reason"`
}

// ErrBadRequest marks errors that make the whole request unusable.
var ErrBadRequest = errors.New("bad request")

var (
	idRE   = regexp.MustCompile(`^[A-Za-z0-9_-]{8,64}$`)
	typeRE = regexp.MustCompile(`^[a-z][a-z0-9_.]{0,63}$`)
	refRE  = regexp.MustCompile(`^[\x21-\x7e]{1,128}$`) // printable ASCII, no spaces
)

// Decode parses the batch envelope from r. Structural problems (bad JSON,
// unknown top-level fields, trailing data, empty or oversized batch) fail the
// whole request with an error wrapping ErrBadRequest and the read error.
// Per-event problems are left to Split. Callers must bound r.
func Decode(r io.Reader, l Limits) (*Batch, error) {
	dec := json.NewDecoder(r)
	dec.DisallowUnknownFields()
	var b Batch
	if err := dec.Decode(&b); err != nil {
		return nil, fmt.Errorf("%w: invalid JSON: %w", ErrBadRequest, err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		if err == nil {
			return nil, fmt.Errorf("%w: trailing data after JSON body", ErrBadRequest)
		}
		return nil, fmt.Errorf("%w: trailing data after JSON body: %w", ErrBadRequest, err)
	}
	switch {
	case len(b.Events) == 0:
		return nil, fmt.Errorf("%w: events must not be empty", ErrBadRequest)
	case len(b.Events) > l.MaxBatch:
		return nil, fmt.Errorf("%w: batch has %d events, max %d", ErrBadRequest, len(b.Events), l.MaxBatch)
	}
	return &b, nil
}

// Validate checks one event against l, using now for timestamp bounds.
// It returns "" if the event is valid, otherwise a short reason.
func Validate(e *Event, l Limits, now time.Time) string {
	switch {
	case !idRE.MatchString(e.EventID):
		return "event_id must be 8-64 chars of [A-Za-z0-9_-]"
	case !typeRE.MatchString(e.Type):
		return "type must match ^[a-z][a-z0-9_.]{0,63}$"
	case e.Timestamp.IsZero():
		return "ts is required (RFC 3339)"
	case e.Timestamp.Before(now.Add(-l.MaxPast)):
		return "ts is too old"
	case e.Timestamp.After(now.Add(l.MaxFuture)):
		return "ts is in the future"
	case e.UserID != "" && !refRE.MatchString(e.UserID):
		return "user_id must be 1-128 printable ASCII chars"
	case e.SessionID != "" && !refRE.MatchString(e.SessionID):
		return "session_id must be 1-128 printable ASCII chars"
	}
	if len(e.Properties) > 0 {
		if len(e.Properties) > l.MaxEventBytes {
			return fmt.Sprintf("properties exceed %d bytes", l.MaxEventBytes)
		}
		var props map[string]json.RawMessage
		if err := json.Unmarshal(e.Properties, &props); err != nil {
			return "properties must be a JSON object"
		}
		if len(props) > l.MaxProperties {
			return fmt.Sprintf("properties has more than %d keys", l.MaxProperties)
		}
	}
	return ""
}

// Split strictly decodes and validates every event and returns the valid ones
// plus a rejection for each invalid one. Unknown event fields are rejected
// (the schema is explicit; silently dropping data hides client bugs).
// Duplicate event_ids within one batch are rejected (the first wins).
func Split(b *Batch, l Limits, now time.Time) (valid []Event, rejected []Rejection) {
	valid = make([]Event, 0, len(b.Events))
	seen := make(map[string]struct{}, len(b.Events))
	for i, raw := range b.Events {
		var e Event
		reason := decodeOne(raw, &e)
		if reason == "" {
			reason = Validate(&e, l, now)
		}
		if reason == "" {
			if _, dup := seen[e.EventID]; dup {
				reason = "duplicate event_id in batch"
			}
		}
		if reason != "" {
			rejected = append(rejected, Rejection{Index: i, EventID: truncate(e.EventID, 64), Reason: reason})
			continue
		}
		seen[e.EventID] = struct{}{}
		valid = append(valid, e)
	}
	return valid, rejected
}

func decodeOne(raw json.RawMessage, e *Event) string {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(e); err != nil {
		return truncate("invalid event: "+err.Error(), 200)
	}
	return ""
}

func truncate(s string, n int) string {
	if len(s) > n {
		return s[:n]
	}
	return s
}
