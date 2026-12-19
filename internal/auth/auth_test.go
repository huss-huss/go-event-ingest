package auth

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/huss-huss/go-event-ingest/internal/tenant"
)

func TestParseTenants(t *testing.T) {
	h := HashKey("k1")
	tests := []struct {
		name, in string
		wantErr  bool
	}{
		{"ok", fmt.Sprintf(`[{"id":"acme","key_sha256":%q,"events_per_sec":10,"burst":20}]`, h), false},
		{"empty", `[]`, true},
		{"bad json", `{`, true},
		{"bad id", fmt.Sprintf(`[{"id":"Acme!","key_sha256":%q,"events_per_sec":10,"burst":20}]`, h), true},
		{"bad hash", `[{"id":"acme","key_sha256":"abc","events_per_sec":10,"burst":20}]`, true},
		{"zero rps", fmt.Sprintf(`[{"id":"acme","key_sha256":%q,"events_per_sec":0,"burst":20}]`, h), true},
		{"dup key", fmt.Sprintf(`[{"id":"a","key_sha256":%q,"events_per_sec":1,"burst":1},{"id":"b","key_sha256":%q,"events_per_sec":1,"burst":1}]`, h, h), true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ParseTenants(tt.in)
			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestMiddleware(t *testing.T) {
	a := New([]Tenant{{ID: "acme", KeyHash: HashKey("secret-key")}})
	h := a.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(tenant.From(r.Context())))
	}))
	tests := []struct {
		name, header, value string
		want                int
	}{
		{"bearer", "Authorization", "Bearer secret-key", 200},
		{"bearer lowercase", "Authorization", "bearer secret-key", 200},
		{"x-api-key", "X-API-Key", "secret-key", 200},
		{"wrong key", "X-API-Key", "nope", 401},
		{"missing", "", "", 401},
		{"basic scheme", "Authorization", "Basic c2VjcmV0", 401},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/", nil)
			if tt.header != "" {
				req.Header.Set(tt.header, tt.value)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != tt.want {
				t.Fatalf("status %d, want %d", rec.Code, tt.want)
			}
			if tt.want == 200 && rec.Body.String() != "acme" {
				t.Fatalf("tenant %q", rec.Body)
			}
		})
	}
}
