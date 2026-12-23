package bridge

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestRunLockActionAcquireRenewReleaseAndURLEscape(t *testing.T) {
	const (
		secret  = "lock-secret-token-xyz"
		lockKey = "repo/app:deploy/prod"
	)

	var (
		gotEscapedPath string
		gotAuth        string
		gotAction      string
		gotBody        []byte
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotEscapedPath = r.RequestURI
		gotAuth = r.Header.Get("Authorization")
		gotBody, _ = io.ReadAll(r.Body)
		parts := strings.Split(r.RequestURI, "/")
		gotAction = parts[len(parts)-1]
		w.Header().Set("Content-Type", "application/json")
		switch gotAction {
		case "acquire":
			_, _ = w.Write([]byte(`{"lock":{"resource_key":"repo/app:deploy/prod","owner_id":"session-1","fencing_token":1}}`))
		case "renew":
			_, _ = w.Write([]byte(`{"lock":{"resource_key":"repo/app:deploy/prod","owner_id":"session-1","fencing_token":1}}`))
		case "release":
			_, _ = w.Write([]byte(`{"ok":true}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	// Acquire
	res, err := RunLockAction(context.Background(), LockRequest{
		MasterURL: srv.URL,
		AuthToken: secret,
		Action:    "acquire",
		Key:       lockKey,
		Owner:     "session-1",
		TTL:       5 * time.Minute,
		Metadata:  `{"purpose":"merge"}`,
	})
	if err != nil {
		t.Fatalf("acquire failed: %v", err)
	}
	wantAcquirePath := "/v1/mem-gw/locks/repo%2Fapp:deploy%2Fprod/acquire"
	if gotEscapedPath != wantAcquirePath {
		t.Fatalf("escaped path = %q, want %q", gotEscapedPath, wantAcquirePath)
	}
	if gotAuth != "Bearer "+secret {
		t.Fatalf("auth header = %q", gotAuth)
	}
	var acqBody lockAcquireBody
	if err := json.Unmarshal(gotBody, &acqBody); err != nil {
		t.Fatalf("decode acquire body: %v", err)
	}
	if acqBody.OwnerID != "session-1" || acqBody.TTLSeconds != 300 || string(acqBody.Metadata) != `{"purpose":"merge"}` {
		t.Fatalf("unexpected acquire body: %+v raw=%s", acqBody, string(gotBody))
	}
	if !strings.Contains(string(res), `"fencing_token":1`) {
		t.Fatalf("unexpected acquire response: %s", string(res))
	}

	// Renew
	if _, err := RunLockAction(context.Background(), LockRequest{
		MasterURL:    srv.URL,
		AuthToken:    secret,
		Action:       "renew",
		Key:          lockKey,
		Owner:        "session-1",
		TTL:          2 * time.Minute,
		FencingToken: 1,
	}); err != nil {
		t.Fatalf("renew failed: %v", err)
	}
	wantRenewPath := "/v1/mem-gw/locks/repo%2Fapp:deploy%2Fprod/renew"
	if gotEscapedPath != wantRenewPath {
		t.Fatalf("renew escaped path = %q, want %q", gotEscapedPath, wantRenewPath)
	}
	var renBody lockRenewBody
	if err := json.Unmarshal(gotBody, &renBody); err != nil {
		t.Fatalf("decode renew body: %v", err)
	}
	if renBody.OwnerID != "session-1" || renBody.FencingToken != 1 || renBody.TTLSeconds != 120 {
		t.Fatalf("unexpected renew body: %+v", renBody)
	}

	// Release
	res, err = RunLockAction(context.Background(), LockRequest{
		MasterURL:    srv.URL,
		AuthToken:    secret,
		Action:       "release",
		Key:          lockKey,
		Owner:        "session-1",
		FencingToken: 1,
	})
	if err != nil {
		t.Fatalf("release failed: %v", err)
	}
	wantReleasePath := "/v1/mem-gw/locks/repo%2Fapp:deploy%2Fprod/release"
	if gotEscapedPath != wantReleasePath {
		t.Fatalf("release escaped path = %q, want %q", gotEscapedPath, wantReleasePath)
	}
	if string(res) != `{"ok":true}` {
		t.Fatalf("unexpected release response: %s", string(res))
	}
}

func TestRunLockActionConflict409AndUnauthorizedRedactsSecret(t *testing.T) {
	const secret = "super-sensitive-lock-bearer-42"

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/acquire"):
			http.Error(w, "held by other owner token="+secret, http.StatusConflict)
		case strings.HasSuffix(r.URL.Path, "/renew"):
			http.Error(w, "invalid bearer "+secret, http.StatusUnauthorized)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	_, err := RunLockAction(context.Background(), LockRequest{
		MasterURL: srv.URL,
		AuthToken: secret,
		Action:    "acquire",
		Key:       "k1",
		Owner:     "o1",
		TTL:       time.Minute,
	})
	if err == nil {
		t.Fatal("expected error on 409")
	}
	if !strings.Contains(err.Error(), "lock conflict (409)") {
		t.Fatalf("expected 'lock conflict (409)' in error, got %q", err.Error())
	}
	if strings.Contains(err.Error(), secret) || !strings.Contains(err.Error(), "[REDACTED:AUTH_TOKEN]") {
		t.Fatalf("409 error must redact secret: %q", err.Error())
	}

	_, err = RunLockAction(context.Background(), LockRequest{
		MasterURL:    srv.URL,
		AuthToken:    secret,
		Action:       "renew",
		Key:          "k1",
		Owner:        "o1",
		TTL:          time.Minute,
		FencingToken: 7,
	})
	if err == nil {
		t.Fatal("expected error on 401")
	}
	if !strings.Contains(err.Error(), "HTTP 401") {
		t.Fatalf("expected HTTP 401 in error, got %q", err.Error())
	}
	if strings.Contains(err.Error(), secret) || !strings.Contains(err.Error(), "[REDACTED:AUTH_TOKEN]") {
		t.Fatalf("401 error must redact secret: %q", err.Error())
	}
}

func TestRunLockActionValidationErrors(t *testing.T) {
	cases := []struct {
		name string
		req  LockRequest
		want string
	}{
		{
			name: "missing master url",
			req:  LockRequest{Action: "acquire", Key: "k", Owner: "o", TTL: time.Minute},
			want: "--master-url",
		},
		{
			name: "missing key",
			req:  LockRequest{MasterURL: "http://127.0.0.1:1", Action: "acquire", Owner: "o", TTL: time.Minute},
			want: "--key",
		},
		{
			name: "missing owner",
			req:  LockRequest{MasterURL: "http://127.0.0.1:1", Action: "acquire", Key: "k", TTL: time.Minute},
			want: "--owner",
		},
		{
			name: "ttl too short",
			req:  LockRequest{MasterURL: "http://127.0.0.1:1", Action: "acquire", Key: "k", Owner: "o", TTL: 500 * time.Millisecond},
			want: "--ttl",
		},
		{
			name: "ttl too long",
			req:  LockRequest{MasterURL: "http://127.0.0.1:1", Action: "acquire", Key: "k", Owner: "o", TTL: 2 * time.Hour},
			want: "--ttl",
		},
		{
			name: "renew missing fencing token",
			req:  LockRequest{MasterURL: "http://127.0.0.1:1", Action: "renew", Key: "k", Owner: "o", TTL: time.Minute},
			want: "--fencing-token",
		},
		{
			name: "release missing fencing token",
			req:  LockRequest{MasterURL: "http://127.0.0.1:1", Action: "release", Key: "k", Owner: "o"},
			want: "--fencing-token",
		},
		{
			name: "invalid metadata json",
			req:  LockRequest{MasterURL: "http://127.0.0.1:1", Action: "acquire", Key: "k", Owner: "o", TTL: time.Minute, Metadata: "{bad"},
			want: "--metadata",
		},
		{
			name: "unknown action",
			req:  LockRequest{MasterURL: "http://127.0.0.1:1", Action: "steal", Key: "k", Owner: "o", TTL: time.Minute},
			want: "unknown lock action",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := RunLockAction(context.Background(), tc.req)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got err=%v, want substring %q", err, tc.want)
			}
		})
	}
}
