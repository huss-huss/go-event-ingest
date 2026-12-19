package event

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

var now = time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)

func good() Event {
	return Event{EventID: "evt_0000001", Type: "page.view", Timestamp: now.Add(-time.Minute),
		UserID: "u1", Properties: json.RawMessage(`{"path":"/"}`)}
}

func TestValidate(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*Event)
		want   string // substring of reason; "" = valid
	}{
		{"valid", func(*Event) {}, ""},
		{"no properties ok", func(e *Event) { e.Properties = nil }, ""},
		{"short id", func(e *Event) { e.EventID = "abc" }, "event_id"},
		{"id bad chars", func(e *Event) { e.EventID = "evt 000001" }, "event_id"},
		{"type uppercase", func(e *Event) { e.Type = "Page" }, "type"},
		{"type empty", func(e *Event) { e.Type = "" }, "type"},
		{"ts missing", func(e *Event) { e.Timestamp = time.Time{} }, "required"},
		{"ts too old", func(e *Event) { e.Timestamp = now.Add(-8 * 24 * time.Hour) }, "too old"},
		{"ts future", func(e *Event) { e.Timestamp = now.Add(2 * time.Hour) }, "future"},
		{"user id space", func(e *Event) { e.UserID = "a b" }, "user_id"},
		{"session too long", func(e *Event) { e.SessionID = strings.Repeat("s", 129) }, "session_id"},
		{"props array", func(e *Event) { e.Properties = json.RawMessage(`[1]`) }, "object"},
		{"props too big", func(e *Event) {
			e.Properties = json.RawMessage(`{"a":"` + strings.Repeat("x", 17<<10) + `"}`)
		}, "bytes"},
		{"too many props", func(e *Event) {
			var b strings.Builder
			b.WriteString("{")
			for i := range 65 {
				if i > 0 {
					b.WriteString(",")
				}
				fmt.Fprintf(&b, `"k%d":1`, i)
			}
			b.WriteString("}")
			e.Properties = json.RawMessage(b.String())
		}, "keys"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := good()
			tt.mutate(&e)
			got := Validate(&e, DefaultLimits, now)
			if (tt.want == "") != (got == "") || !strings.Contains(got, tt.want) {
				t.Fatalf("Validate = %q, want reason containing %q", got, tt.want)
			}
		})
	}
}

func TestDecode(t *testing.T) {
	ev := `{"event_id":"evt_0000001","type":"page.view","ts":"2026-12-19T11:59:00Z"}`
	tests := []struct {
		name    string
		body    string
		wantErr bool
	}{
		{"ok", `{"events":[` + ev + `]}`, false},
		{"empty", `{"events":[]}`, true},
		{"missing events", `{}`, true},
		{"unknown field", `{"events":[` + ev + `],"x":1}`, true},
		{"trailing", `{"events":[` + ev + `]} {}`, true},
		{"not json", `nope`, true},
		{"bad ts is per-event, not structural", `{"events":[{"event_id":"evt_0000001","type":"a","ts":"yesterday"}]}`, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Decode(strings.NewReader(tt.body), DefaultLimits)
			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tt.wantErr)
			}
			if err != nil && !errors.Is(err, ErrBadRequest) {
				t.Fatalf("error should wrap ErrBadRequest: %v", err)
			}
		})
	}
}

func TestDecodeBatchLimit(t *testing.T) {
	l := DefaultLimits
	l.MaxBatch = 2
	_, err := Decode(strings.NewReader(`{"events":[{},{},{}]}`), l)
	if !errors.Is(err, ErrBadRequest) {
		t.Fatalf("want ErrBadRequest, got %v", err)
	}
}

func raw(t *testing.T, e Event) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestSplit(t *testing.T) {
	a := raw(t, good())
	bad := good()
	bad.Type = "BAD"
	evs := []json.RawMessage{a, raw(t, bad), a,
		json.RawMessage(`{"event_id":"evt_0000009","type":"a","ts":"yesterday"}`),
		json.RawMessage(`{"event_id":"evt_0000010","type":"a","ts":"2026-12-19T11:59:00Z","app_version":"2"}`),
		json.RawMessage(`{"event_id":"evt_0000011","type":"a","ts":"2026-12-19T11:59:00Z"}`)}
	valid, rej := Split(&Batch{Events: evs}, DefaultLimits, now)
	if len(valid) != 2 || len(rej) != 4 {
		t.Fatalf("valid=%d rejected=%d, want 2 and 4: %+v", len(valid), len(rej), rej)
	}
	if rej[0].Index != 1 || rej[1].Index != 2 || rej[1].Reason != "duplicate event_id in batch" {
		t.Fatalf("unexpected rejections %+v", rej)
	}
	if !strings.Contains(rej[3].Reason, "app_version") {
		t.Fatalf("unknown field reason should name it: %q", rej[3].Reason)
	}
}

// FuzzDecode checks the decoder never panics and that its outputs are
// consistent: every event is either valid or rejected exactly once.
func FuzzDecode(f *testing.F) {
	f.Add([]byte(`{"events":[{"event_id":"evt_0000001","type":"page.view","ts":"2026-12-19T11:59:00Z","properties":{"a":1}}]}`))
	f.Add([]byte(`{"events":[{"event_id":"x","type":"","ts":"2026-12-19T11:59:00Z","properties":[]}]}`))
	f.Add([]byte(`{"events":null}`))
	f.Add([]byte(`[]`))
	f.Fuzz(func(t *testing.T, data []byte) {
		b, err := Decode(bytes.NewReader(data), DefaultLimits)
		if err != nil {
			if !errors.Is(err, ErrBadRequest) {
				t.Fatalf("non-ErrBadRequest error: %v", err)
			}
			return
		}
		valid, rej := Split(b, DefaultLimits, now)
		if len(valid)+len(rej) != len(b.Events) {
			t.Fatalf("valid %d + rejected %d != %d", len(valid), len(rej), len(b.Events))
		}
		for i := range valid {
			if r := Validate(&valid[i], DefaultLimits, now); r != "" {
				t.Fatalf("valid event fails Validate: %s", r)
			}
		}
	})
}

func benchBody(n int) []byte {
	var b bytes.Buffer
	b.WriteString(`{"events":[`)
	for i := range n {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, `{"event_id":"evt_%08d","type":"page.view","ts":"2026-12-19T11:59:00Z","user_id":"u%d","session_id":"s1","properties":{"path":"/p/%d","ref":"google","w":1280}}`, i, i%50, i)
	}
	b.WriteString(`]}`)
	return b.Bytes()
}

func BenchmarkDecodeSplit100(b *testing.B) {
	body := benchBody(100)
	b.SetBytes(int64(len(body)))
	b.ReportAllocs()
	for b.Loop() {
		batch, err := Decode(bytes.NewReader(body), DefaultLimits)
		if err != nil {
			b.Fatal(err)
		}
		if v, _ := Split(batch, DefaultLimits, now); len(v) != 100 {
			b.Fatal("want 100 valid")
		}
	}
}
