// Package record defines the stream message format shared by the ingest API
// (producer) and the sink (consumer).
//
// Messages are JSON with a schema header. JSON keeps the demo inspectable
// with rpk; the header lets a later version switch to Protobuf/Avro with a
// schema registry without breaking old consumers (see docs/adr).
package record

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/huss-huss/go-event-ingest/internal/event"
)

// Schema is the value of the "schema" header for this format.
const Schema = "event.v1"

// Record is one event as stored in the stream.
type Record struct {
	TenantID   string          `json:"tenant_id"`
	EventID    string          `json:"event_id"`
	Type       string          `json:"type"`
	Timestamp  time.Time       `json:"ts"`
	ReceivedAt time.Time       `json:"received_at"`
	UserID     string          `json:"user_id,omitempty"`
	SessionID  string          `json:"session_id,omitempty"`
	Properties json.RawMessage `json:"properties,omitempty"`
}

// FromEvent builds a Record from a validated event.
func FromEvent(tenantID string, receivedAt time.Time, e *event.Event) Record {
	return Record{TenantID: tenantID, EventID: e.EventID, Type: e.Type, Timestamp: e.Timestamp.UTC(),
		ReceivedAt: receivedAt.UTC(), UserID: e.UserID, SessionID: e.SessionID, Properties: e.Properties}
}

// Key is the partition key: tenant + user (or session, or event).
//
// Keying by tenant alone would preserve per-tenant order but put a large
// tenant on one hot partition. Tenant+user spreads load while keeping each
// user's events in order, which is what funnels and sessions need.
func (r *Record) Key() []byte {
	sub := r.UserID
	if sub == "" {
		sub = r.SessionID
	}
	if sub == "" {
		sub = r.EventID
	}
	return []byte(r.TenantID + "/" + sub)
}

var (
	minTime = time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
	maxTime = time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC)
)

// ErrInvalid marks a message that can never be processed (poison).
var ErrInvalid = errors.New("invalid record")

// Decode parses and sanity-checks a stream message.
func Decode(b []byte) (Record, error) {
	var r Record
	if err := json.Unmarshal(b, &r); err != nil {
		return r, fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	if r.TenantID == "" || r.EventID == "" || r.Type == "" || r.Timestamp.IsZero() || r.ReceivedAt.IsZero() {
		return r, fmt.Errorf("%w: missing required field", ErrInvalid)
	}
	// Defence in depth for messages not written by our API: the stream is
	// shared, and ClickHouse DateTime64 cannot store arbitrary years.
	if r.Timestamp.Before(minTime) || r.Timestamp.After(maxTime) || r.ReceivedAt.Before(minTime) || r.ReceivedAt.After(maxTime) {
		return r, fmt.Errorf("%w: timestamp out of range", ErrInvalid)
	}
	if len(r.TenantID) > 64 || len(r.EventID) > 64 || len(r.Type) > 64 || len(r.UserID) > 128 || len(r.SessionID) > 128 {
		return r, fmt.Errorf("%w: field too long", ErrInvalid)
	}
	return r, nil
}
