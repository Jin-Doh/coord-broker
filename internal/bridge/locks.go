package bridge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	minLockTTL = time.Second
	maxLockTTL = time.Hour
)

// LockRequest configures a single remote global lock operation via /v1/mem-gw/locks/{key}/{action}.
type LockRequest struct {
	MasterURL    string
	AuthToken    string
	Action       string
	Key          string
	Owner        string
	TTL          time.Duration
	FencingToken int64
	Metadata     string
	HTTPClient   *http.Client
}

type lockAcquireBody struct {
	OwnerID    string          `json:"owner_id"`
	TTLSeconds int64           `json:"ttl_seconds"`
	Metadata   json.RawMessage `json:"metadata,omitempty"`
}

type lockRenewBody struct {
	OwnerID      string `json:"owner_id"`
	FencingToken int64  `json:"fencing_token"`
	TTLSeconds   int64  `json:"ttl_seconds"`
}

type lockReleaseBody struct {
	OwnerID      string `json:"owner_id"`
	FencingToken int64  `json:"fencing_token"`
}

// RunLockAction executes POST <MasterURL>/v1/mem-gw/locks/<url.PathEscape(Key)>/<Action>
// with Bearer auth and returns the redacted JSON response body.
func RunLockAction(ctx context.Context, req LockRequest) (json.RawMessage, error) {
	masterURL := strings.TrimRight(strings.TrimSpace(req.MasterURL), "/")
	if masterURL == "" {
		return nil, errors.New("--master-url (or COORD_BRIDGE_URL) is required")
	}
	action := strings.ToLower(strings.TrimSpace(req.Action))
	key := strings.TrimSpace(req.Key)
	if key == "" {
		return nil, errors.New("--key is required")
	}
	owner := strings.TrimSpace(req.Owner)
	if owner == "" {
		return nil, errors.New("--owner is required")
	}

	var payload any
	switch action {
	case "acquire":
		if err := validateLockTTL(req.TTL); err != nil {
			return nil, err
		}
		var meta json.RawMessage
		if raw := strings.TrimSpace(req.Metadata); raw != "" {
			if !json.Valid([]byte(raw)) {
				return nil, errors.New("--metadata must be valid JSON")
			}
			meta = json.RawMessage(raw)
		}
		payload = lockAcquireBody{
			OwnerID:    owner,
			TTLSeconds: int64(req.TTL / time.Second),
			Metadata:   meta,
		}
	case "renew":
		if err := validateLockTTL(req.TTL); err != nil {
			return nil, err
		}
		if req.FencingToken <= 0 {
			return nil, errors.New("--fencing-token must be > 0 for renew")
		}
		payload = lockRenewBody{
			OwnerID:      owner,
			FencingToken: req.FencingToken,
			TTLSeconds:   int64(req.TTL / time.Second),
		}
	case "release":
		if req.FencingToken <= 0 {
			return nil, errors.New("--fencing-token must be > 0 for release")
		}
		payload = lockReleaseBody{
			OwnerID:      owner,
			FencingToken: req.FencingToken,
		}
	default:
		return nil, fmt.Errorf("unknown lock action %q (expected acquire|renew|release)", req.Action)
	}

	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("marshal lock %s request: %w", action, err)
	}

	endpoint := fmt.Sprintf("%s/v1/mem-gw/locks/%s/%s", masterURL, url.PathEscape(key), action)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(bodyBytes))
	if err != nil {
		return nil, fmt.Errorf("build lock %s request: %s", action, redactToken(err.Error(), req.AuthToken))
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "application/json")
	if tok := strings.TrimSpace(req.AuthToken); tok != "" {
		httpReq.Header.Set("Authorization", "Bearer "+tok)
	}

	client := req.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	resp, err := client.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("lock %s request failed: %s", action, redactToken(err.Error(), req.AuthToken))
	}
	defer func() { _ = resp.Body.Close() }()

	respBody, err := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes))
	if err != nil {
		return nil, fmt.Errorf("read lock %s response: %s", action, redactToken(err.Error(), req.AuthToken))
	}
	redacted := strings.TrimSpace(redactToken(string(respBody), req.AuthToken))

	if resp.StatusCode == http.StatusConflict {
		if redacted != "" {
			return nil, fmt.Errorf("lock conflict (409): %s", redacted)
		}
		return nil, errors.New("lock conflict (409)")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		if redacted != "" {
			return nil, fmt.Errorf("lock %s HTTP %d: %s", action, resp.StatusCode, redacted)
		}
		return nil, fmt.Errorf("lock %s HTTP %d", action, resp.StatusCode)
	}

	if redacted == "" {
		return json.RawMessage(`{"ok":true}`), nil
	}
	if json.Valid([]byte(redacted)) {
		return json.RawMessage(redacted), nil
	}
	wrapped, merr := json.Marshal(struct {
		Output string `json:"output"`
	}{Output: redacted})
	if merr != nil {
		return nil, merr
	}
	return json.RawMessage(wrapped), nil
}

func validateLockTTL(ttl time.Duration) error {
	if ttl < minLockTTL || ttl > maxLockTTL {
		return fmt.Errorf("--ttl must be between %s and %s (got %s)", minLockTTL, maxLockTTL, ttl)
	}
	return nil
}

func redactToken(s, token string) string {
	if tok := strings.TrimSpace(token); tok != "" {
		return strings.ReplaceAll(s, tok, "[REDACTED:AUTH_TOKEN]")
	}
	return s
}
