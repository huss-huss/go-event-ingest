// Package auth authenticates requests by API key and maps them to a tenant.
//
// Only SHA-256 hashes of keys are configured, never the keys themselves, so a
// leaked config or memory dump does not leak usable credentials. Keys are
// high-entropy random strings, so an unsalted fast hash is appropriate
// (bcrypt-style slow hashing protects low-entropy passwords, not API keys).
package auth

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"strings"

	"github.com/huss-huss/go-event-ingest/internal/tenant"
)

// Tenant is one configured tenant and its limits.
type Tenant struct {
	ID      string  `json:"id"`
	KeyHash string  `json:"key_sha256"` // hex SHA-256 of the API key
	RPS     float64 `json:"events_per_sec"`
	Burst   int     `json:"burst"`
}

var tenantIDRE = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,62}$`)

// ParseTenants parses a JSON array of tenants (env TENANTS_JSON) and validates it.
func ParseTenants(s string) ([]Tenant, error) {
	var ts []Tenant
	if err := json.Unmarshal([]byte(s), &ts); err != nil {
		return nil, fmt.Errorf("tenants: %w", err)
	}
	seenID, seenKey := map[string]bool{}, map[string]bool{}
	for i, t := range ts {
		h, err := hex.DecodeString(t.KeyHash)
		switch {
		case !tenantIDRE.MatchString(t.ID):
			return nil, fmt.Errorf("tenants[%d]: invalid id %q", i, t.ID)
		case err != nil || len(h) != sha256.Size:
			return nil, fmt.Errorf("tenants[%d]: key_sha256 must be 64 hex chars", i)
		case t.RPS <= 0 || t.Burst <= 0:
			return nil, fmt.Errorf("tenants[%d]: events_per_sec and burst must be > 0", i)
		case seenID[t.ID] || seenKey[strings.ToLower(t.KeyHash)]:
			return nil, fmt.Errorf("tenants[%d]: duplicate id or key", i)
		}
		seenID[t.ID], seenKey[strings.ToLower(t.KeyHash)] = true, true
		ts[i].KeyHash = strings.ToLower(t.KeyHash)
	}
	if len(ts) == 0 {
		return nil, fmt.Errorf("tenants: at least one tenant is required")
	}
	return ts, nil
}

// HashKey returns the hex SHA-256 of an API key.
func HashKey(key string) string {
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:])
}

// Authenticator maps API keys to tenant IDs.
type Authenticator struct {
	byHash map[string]string
}

// New builds an Authenticator from tenants.
func New(ts []Tenant) *Authenticator {
	m := make(map[string]string, len(ts))
	for _, t := range ts {
		m[t.KeyHash] = t.ID
	}
	return &Authenticator{byHash: m}
}

// Middleware puts the tenant into the request context. Requests without a
// valid key get 401 before any body is read. The key comes from
// "Authorization: Bearer <key>" or "X-API-Key: <key>".
func (a *Authenticator) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get("X-API-Key")
		if v := r.Header.Get("Authorization"); key == "" && len(v) > 7 && strings.EqualFold(v[:7], "bearer ") {
			key = strings.TrimSpace(v[7:])
		}
		// Lookup is by hash, so timing reveals nothing about valid keys.
		id, ok := a.byHash[HashKey(key)]
		if key == "" || !ok {
			w.Header().Set("WWW-Authenticate", `Bearer realm="ingest"`)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"missing or invalid API key"}` + "\n"))
			return
		}
		next.ServeHTTP(w, r.WithContext(tenant.With(r.Context(), id)))
	})
}
