package health

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestReady(t *testing.T) {
	tests := []struct {
		name     string
		checks   map[string]Check
		draining bool
		want     int
	}{
		{"no checks", nil, false, http.StatusOK},
		{"passing", map[string]Check{"a": func(context.Context) error { return nil }}, false, http.StatusOK},
		{"failing", map[string]Check{"a": func(context.Context) error { return errors.New("down") }}, false, http.StatusServiceUnavailable},
		{"draining", nil, true, http.StatusServiceUnavailable},
		{"slow check times out", map[string]Check{"slow": func(ctx context.Context) error {
			<-ctx.Done()
			return ctx.Err()
		}}, false, http.StatusServiceUnavailable},
		{"check ignoring ctx cannot hang probe", map[string]Check{"stuck": func(context.Context) error {
			time.Sleep(time.Second)
			return nil
		}}, false, http.StatusServiceUnavailable},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := New(50 * time.Millisecond)
			for n, c := range tt.checks {
				h.Add(n, c)
			}
			if tt.draining {
				h.SetDraining()
			}
			rec := httptest.NewRecorder()
			h.Ready(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
			if rec.Code != tt.want {
				t.Fatalf("got %d, want %d (body %s)", rec.Code, tt.want, rec.Body)
			}
		})
	}
}

func TestLive(t *testing.T) {
	h := New(time.Second)
	h.SetDraining() // liveness must not depend on draining
	rec := httptest.NewRecorder()
	h.Live(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("got %d", rec.Code)
	}
}

func TestUntilFirstSuccess(t *testing.T) {
	calls, fail := 0, true
	c := UntilFirstSuccess(func(context.Context) error {
		calls++
		if fail {
			return errors.New("down")
		}
		return nil
	})
	ctx := context.Background()
	if c(ctx) == nil {
		t.Fatal("should fail before first success")
	}
	fail = false
	if c(ctx) != nil {
		t.Fatal("should pass")
	}
	fail = true
	if c(ctx) != nil || calls != 2 {
		t.Fatalf("should stay passing without calling again; calls=%d", calls)
	}
}
