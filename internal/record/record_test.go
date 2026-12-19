package record

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/huss-huss/go-event-ingest/internal/event"
)

func TestRoundTripAndKey(t *testing.T) {
	ts := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	e := event.Event{EventID: "evt_0000001", Type: "page.view", Timestamp: ts, UserID: "u1",
		Properties: json.RawMessage(`{"a":1}`)}
	r := FromEvent("acme", ts, &e)
	b, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	got, err := Decode(b)
	if err != nil {
		t.Fatal(err)
	}
	if got.EventID != r.EventID || got.TenantID != "acme" || string(got.Properties) != `{"a":1}` {
		t.Fatalf("round trip mismatch: %+v", got)
	}
	tests := []struct {
		user, session, want string
	}{
		{"u1", "s1", "acme/u1"},
		{"", "s1", "acme/s1"},
		{"", "", "acme/evt_0000001"},
	}
	for _, tt := range tests {
		r.UserID, r.SessionID = tt.user, tt.session
		if k := string(r.Key()); k != tt.want {
			t.Errorf("Key = %q, want %q", k, tt.want)
		}
	}
}

func TestDecodeInvalid(t *testing.T) {
	for _, in := range []string{`nope`, `{}`, `{"tenant_id":"a","event_id":"e","type":"t"}`,
		`{"tenant_id":"a","event_id":"e","type":"t","ts":"2400-01-01T00:00:00Z","received_at":"2026-01-01T00:00:00Z"}`} {
		if _, err := Decode([]byte(in)); !errors.Is(err, ErrInvalid) {
			t.Errorf("Decode(%s) = %v, want ErrInvalid", in, err)
		}
	}
}
