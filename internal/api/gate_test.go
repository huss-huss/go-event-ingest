package api

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestGateShedsWhenFull(t *testing.T) {
	release := make(chan struct{})
	entered := make(chan struct{})
	slow := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		entered <- struct{}{}
		<-release
		w.WriteHeader(http.StatusAccepted)
	})
	g := Gate(slow, 1, 20*time.Millisecond, 2*time.Second)
	done := make(chan int)
	go func() {
		rec := httptest.NewRecorder()
		g.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/", nil))
		done <- rec.Code
	}()
	<-entered
	rec := httptest.NewRecorder()
	g.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/", nil))
	if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("Retry-After") != "2" {
		t.Fatalf("second request: %d Retry-After %q", rec.Code, rec.Header().Get("Retry-After"))
	}
	close(release)
	if c := <-done; c != http.StatusAccepted {
		t.Fatalf("first request: %d", c)
	}
	// slot freed: next request passes
	go func() { <-entered }()
	rec = httptest.NewRecorder()
	g.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/", nil))
	if rec.Code != http.StatusAccepted {
		t.Fatalf("after release: %d", rec.Code)
	}
}
