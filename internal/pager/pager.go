// Package pager is a minimal stand-in for PagerDuty: it receives
// Alertmanager webhooks, logs them and keeps the most recent notifications
// in memory for the demo (GET /v1/notifications).
package pager

import (
	"crypto/subtle"
	"encoding/json"
	"log/slog"
	"net/http"
	"sync"
	"time"
)

// Alert is the subset of the Alertmanager webhook alert we keep.
type Alert struct {
	Status      string            `json:"status"`
	Labels      map[string]string `json:"labels"`
	Annotations map[string]string `json:"annotations"`
	StartsAt    time.Time         `json:"startsAt"`
	EndsAt      time.Time         `json:"endsAt"`
}

// Notification is one webhook call (one alert group).
type Notification struct {
	Channel    string    `json:"channel"` // page or ticket
	ReceivedAt time.Time `json:"received_at"`
	Status     string    `json:"status"` // firing or resolved
	GroupKey   string    `json:"groupKey"`
	Alerts     []Alert   `json:"alerts"`
}

// Server stores the last Max notifications.
type Server struct {
	Log   *slog.Logger
	Token string
	Max   int

	mu    sync.Mutex
	items []Notification
}

// Handler returns the HTTP routes.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/{channel}", s.receive)
	mux.HandleFunc("GET /v1/notifications", s.list)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	return mux
}

func (s *Server) authorized(r *http.Request) bool {
	want := "Bearer " + s.Token
	return subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte(want)) == 1
}

func (s *Server) receive(w http.ResponseWriter, r *http.Request) {
	ch := r.PathValue("channel")
	if ch != "page" && ch != "ticket" {
		http.NotFound(w, r)
		return
	}
	if !s.authorized(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	var n Notification
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&n); err != nil {
		http.Error(w, "bad payload", http.StatusBadRequest)
		return
	}
	n.Channel, n.ReceivedAt = ch, time.Now().UTC()
	for _, a := range n.Alerts {
		lvl := slog.LevelWarn
		if ch == "page" && a.Status == "firing" {
			lvl = slog.LevelError
		}
		// JSON handler escapes values; ch is allow-listed above.
		//nolint:gosec // structured, escaped logging
		s.Log.Log(r.Context(), lvl, "alert received", "channel", ch, "status", a.Status, "alert", a.Labels["alertname"],
			"summary", a.Annotations["summary"], "runbook", a.Annotations["runbook_url"])
	}
	s.mu.Lock()
	s.items = append(s.items, n)
	if len(s.items) > s.Max {
		s.items = s.items[len(s.items)-s.Max:]
	}
	s.mu.Unlock()
	w.WriteHeader(http.StatusOK)
}

func (s *Server) list(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	s.mu.Lock()
	out := make([]Notification, len(s.items))
	copy(out, s.items)
	s.mu.Unlock()
	for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 { // newest first
		out[i], out[j] = out[j], out[i]
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}
