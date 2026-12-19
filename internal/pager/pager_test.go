package pager

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestReceiveAndList(t *testing.T) {
	s := &Server{Log: slog.New(slog.DiscardHandler), Token: "tok", Max: 2}
	h := s.Handler()
	post := func(path, auth, body string) int {
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec.Code
	}
	body := `{"status":"firing","groupKey":"g","alerts":[{"status":"firing","labels":{"alertname":"X"}}]}`
	tests := []struct {
		path, auth, body string
		want             int
	}{
		{"/v1/page", "Bearer tok", body, 200},
		{"/v1/page", "Bearer nope", body, 401},
		{"/v1/page", "", body, 401},
		{"/v1/other", "Bearer tok", body, 404},
		{"/v1/ticket", "Bearer tok", "{", 400},
		{"/v1/ticket", "Bearer tok", body, 200},
		{"/v1/page", "Bearer tok", body, 200},
	}
	for _, tt := range tests {
		if got := post(tt.path, tt.auth, tt.body); got != tt.want {
			t.Fatalf("POST %s auth=%q: %d, want %d", tt.path, tt.auth, got, tt.want)
		}
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/notifications", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("list without token: %d", rec.Code)
	}
	rec = httptest.NewRecorder()
	get := httptest.NewRequest(http.MethodGet, "/v1/notifications", nil)
	get.Header.Set("Authorization", "Bearer tok")
	h.ServeHTTP(rec, get)
	var got []Notification
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Channel != "page" || got[1].Channel != "ticket" {
		t.Fatalf("want newest-first [page ticket] capped at 2, got %+v", got)
	}
}
