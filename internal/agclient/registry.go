package agclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/crypto"
)

// Endpoint holds Antigravity Language Server connection metadata strictly in RAM.
// CSRFToken is never serialized to JSON, logs, or SQLite.
type Endpoint struct {
	Address       string `json:"address"`
	CSRFToken     string `json:"-"`
	ProjectID     string `json:"project_id,omitempty"`
	EnvironmentID string `json:"environment_id,omitempty"`
}

// String redacts CSRFToken so accidental %v/%s formatting never leaks secrets.
func (e Endpoint) String() string {
	tokenState := "empty"
	if e.CSRFToken != "" {
		tokenState = "[REDACTED]"
	}
	return fmt.Sprintf("Endpoint{addr=%q, csrf=%s, project=%q, env=%q}",
		e.Address, tokenState, e.ProjectID, e.EnvironmentID)
}

// MarshalJSON explicitly redacts CSRFToken.
func (e Endpoint) MarshalJSON() ([]byte, error) {
	type redactedEndpoint struct {
		Address       string `json:"address"`
		CSRFToken     string `json:"csrf_token,omitempty"`
		ProjectID     string `json:"project_id,omitempty"`
		EnvironmentID string `json:"environment_id,omitempty"`
	}
	tok := ""
	if e.CSRFToken != "" {
		tok = "[REDACTED]"
	}
	return json.Marshal(redactedEndpoint{
		Address:       e.Address,
		CSRFToken:     tok,
		ProjectID:     e.ProjectID,
		EnvironmentID: e.EnvironmentID,
	})
}

// BaseURL normalizes Address into an HTTP(S) base URL without a trailing slash.
func (e Endpoint) BaseURL() string {
	addr := strings.TrimSpace(e.Address)
	if addr == "" {
		return ""
	}
	if !strings.HasPrefix(addr, "http://") && !strings.HasPrefix(addr, "https://") {
		addr = "http://" + addr
	}
	return strings.TrimRight(addr, "/")
}

// Valid reports whether Address and CSRFToken are both populated.
func (e Endpoint) Valid() bool {
	return strings.TrimSpace(e.Address) != "" && strings.TrimSpace(e.CSRFToken) != ""
}

// DiscoverFunc rediscovers a fresh LS endpoint when rotated or marked stale.
type DiscoverFunc func(ctx context.Context) (Endpoint, error)

// ErrEndpointUnavailable indicates no valid in-memory LS endpoint could be resolved.
var ErrEndpointUnavailable = errors.New("agclient: ls endpoint unavailable")

// LSEndpointRegistry stores (address, csrf_token, project_id, environment_id) strictly in RAM.
// It never writes endpoints or CSRF tokens to disk or SQLite.
type LSEndpointRegistry struct {
	mu       sync.RWMutex
	endpoint Endpoint
	stale    bool
	updated  time.Time
	discover DiscoverFunc
}

// NewLSEndpointRegistry creates an in-memory registry with optional rotation discovery callback.
func NewLSEndpointRegistry(initial Endpoint, discover DiscoverFunc) *LSEndpointRegistry {
	reg := &LSEndpointRegistry{
		endpoint: normalizeEndpoint(initial),
		discover: discover,
	}
	if reg.endpoint.Valid() {
		reg.updated = time.Now().UTC()
	} else {
		reg.stale = true
	}
	return reg
}

func normalizeEndpoint(ep Endpoint) Endpoint {
	ep.Address = strings.TrimSpace(ep.Address)
	ep.CSRFToken = strings.TrimSpace(ep.CSRFToken)
	ep.ProjectID = strings.TrimSpace(ep.ProjectID)
	ep.EnvironmentID = strings.TrimSpace(ep.EnvironmentID)
	return ep
}

// Get returns the current cached endpoint and whether it is valid and non-stale.
func (r *LSEndpointRegistry) Get() (Endpoint, bool) {
	if r == nil {
		return Endpoint{}, false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if !r.endpoint.Valid() || r.stale {
		return r.endpoint, false
	}
	return r.endpoint, true
}

// Update replaces the cached in-memory endpoint and clears the stale marker.
func (r *LSEndpointRegistry) Update(ep Endpoint) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.endpoint = normalizeEndpoint(ep)
	r.stale = !r.endpoint.Valid()
	r.updated = time.Now().UTC()
}

// MarkStale marks the current endpoint stale so the next Resolve/HealthCheck rediscovers it.
func (r *LSEndpointRegistry) MarkStale() {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stale = true
}

// IsStale reports whether the endpoint is missing or marked stale.
func (r *LSEndpointRegistry) IsStale() bool {
	if r == nil {
		return true
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.stale || !r.endpoint.Valid()
}

// UpdatedAt returns the timestamp of the last successful endpoint update.
func (r *LSEndpointRegistry) UpdatedAt() time.Time {
	if r == nil {
		return time.Time{}
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.updated
}

// Resolve returns a healthy in-memory endpoint, invoking discover if stale or empty.
func (r *LSEndpointRegistry) Resolve(ctx context.Context) (Endpoint, error) {
	if r == nil {
		return Endpoint{}, ErrEndpointUnavailable
	}
	r.mu.RLock()
	ep := r.endpoint
	stale := r.stale
	discover := r.discover
	r.mu.RUnlock()

	if ep.Valid() && !stale {
		return ep, nil
	}
	if discover == nil {
		if ep.Valid() && !stale {
			return ep, nil
		}
		return Endpoint{}, ErrEndpointUnavailable
	}

	fresh, err := discover(ctx)
	if err != nil {
		return Endpoint{}, fmt.Errorf("discover ls endpoint: %s", crypto.RedactString(err.Error()))
	}
	fresh = normalizeEndpoint(fresh)
	if !fresh.Valid() {
		return Endpoint{}, ErrEndpointUnavailable
	}
	r.Update(fresh)
	return fresh, nil
}

// HealthCheck probes the cached endpoint via ListConversations; on stale/failure it attempts rotation once.
func (r *LSEndpointRegistry) HealthCheck(ctx context.Context, httpClient *http.Client) error {
	if r == nil {
		return ErrEndpointUnavailable
	}
	ep, err := r.Resolve(ctx)
	if err != nil {
		return err
	}
	client := NewClient(NewLSEndpointRegistry(ep, nil), httpClient)
	_, err = client.ListConversations(ctx, ListConversationsRequest{PageSize: 1})
	if err == nil {
		return nil
	}

	// Mark stale and retry once via discovery if configured.
	r.MarkStale()
	r.mu.RLock()
	hasDiscover := r.discover != nil
	r.mu.RUnlock()
	if !hasDiscover {
		return err
	}
	fresh, rErr := r.Resolve(ctx)
	if rErr != nil {
		return fmt.Errorf("ls healthcheck failed (%v) and rotation failed: %w", err, rErr)
	}
	retryClient := NewClient(NewLSEndpointRegistry(fresh, nil), httpClient)
	_, retryErr := retryClient.ListConversations(ctx, ListConversationsRequest{PageSize: 1})
	if retryErr != nil {
		r.MarkStale()
		return fmt.Errorf("ls healthcheck retry failed: %w", retryErr)
	}
	return nil
}
