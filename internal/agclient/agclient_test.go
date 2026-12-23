package agclient

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestFiveOfficialRPCsAndPromptArray(t *testing.T) {
	var (
		mu       sync.Mutex
		seenPath []string
		convs    = map[string]Conversation{}
	)

	const secretCSRF = "super-secret-csrf-token-12345"

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Errorf("expected POST, got %s", r.Method)
		}
		if r.Header.Get("Connect-Protocol-Version") != "1" {
			t.Errorf("missing Connect-Protocol-Version: 1")
		}
		if r.Header.Get("x-antigravity-csrf-token") != secretCSRF {
			w.WriteHeader(http.StatusUnauthorized)
			_ = json.NewEncoder(w).Encode(map[string]string{"code": "unauthenticated", "message": "bad csrf"})
			return
		}

		mu.Lock()
		defer mu.Unlock()
		seenPath = append(seenPath, r.URL.Path)

		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case ServicePrefix + "CreateConversation":
			var raw map[string]any
			if err := json.NewDecoder(r.Body).Decode(&raw); err != nil {
				t.Fatalf("decode create body: %v", err)
			}
			// Verify official prompt: [{"text": "..."}] array format.
			promptArr, ok := raw["prompt"].([]any)
			if !ok || len(promptArr) == 0 {
				t.Fatalf("expected prompt array, got %#v", raw["prompt"])
			}
			part, ok := promptArr[0].(map[string]any)
			if !ok || part["text"] == "" {
				t.Fatalf("expected prompt[0].text, got %#v", promptArr[0])
			}
			var req CreateConversationRequest
			b, _ := json.Marshal(raw)
			_ = json.Unmarshal(b, &req)
			conv := Conversation{
				ID: "conv-1",
				Metadata: ConversationMetadata{
					Tags:          req.Tags,
					ProjectID:     req.ProjectID,
					EnvironmentID: req.EnvironmentID,
				},
				Annotations: ConversationAnnotations{Title: req.Title, Tags: req.Tags},
				State:       ConversationState{RunState: "RUN_STATE_RUNNING", UpdateTime: time.Now().UTC().Format(time.RFC3339Nano)},
			}
			convs[conv.ID] = conv
			_ = json.NewEncoder(w).Encode(conv)
		case ServicePrefix + "ListConversations":
			var req ListConversationsRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			out := make([]Conversation, 0, len(convs))
			for _, c := range convs {
				if req.TagFilter != "" && !conversationHasTag(c, req.TagFilter) {
					continue
				}
				out = append(out, c)
			}
			_ = json.NewEncoder(w).Encode(ListConversationsResponse{Conversations: out})
		case ServicePrefix + "GetConversation":
			var req GetConversationRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			c, ok := convs[req.ConversationID]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(c)
		case ServicePrefix + "UpdateConversation":
			var req UpdateConversationRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			c, ok := convs[req.ConversationID]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			if req.Title != nil {
				c.Annotations.Title = *req.Title
			}
			if req.Archived != nil {
				c.Annotations.Archived = *req.Archived
			}
			convs[req.ConversationID] = c
			_ = json.NewEncoder(w).Encode(c)
		case ServicePrefix + "DeleteConversation":
			var req DeleteConversationRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			delete(convs, req.ConversationID)
			_ = json.NewEncoder(w).Encode(map[string]any{})
		default:
			t.Errorf("unexpected RPC path: %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	reg := NewLSEndpointRegistry(Endpoint{
		Address:       srv.URL,
		CSRFToken:     secretCSRF,
		ProjectID:     "proj-1",
		EnvironmentID: "env-1",
	}, nil)

	// Ensure CSRF token is never leaked by String() or MarshalJSON().
	if strings.Contains(reg.endpoint.String(), secretCSRF) {
		t.Fatalf("Endpoint.String leaked CSRF token")
	}
	jb, err := json.Marshal(reg.endpoint)
	if err != nil {
		t.Fatalf("marshal endpoint: %v", err)
	}
	if strings.Contains(string(jb), secretCSRF) {
		t.Fatalf("Endpoint.MarshalJSON leaked CSRF token: %s", string(jb))
	}

	client := NewClient(reg, srv.Client())
	ctx := context.Background()

	// Reject empty prompt.
	if _, err := client.CreateConversation(ctx, CreateConversationRequest{}); err == nil {
		t.Fatalf("expected error on empty prompt")
	}

	created, err := client.CreateConversation(ctx, CreateConversationRequest{
		Prompt: []PromptPart{{Text: "Resume task"}},
		Title:  "Resumed",
		Tags:   []string{IdempotencyTag("ticket-abc")},
	})
	if err != nil {
		t.Fatalf("CreateConversation: %v", err)
	}
	if created.Metadata.ProjectID != "proj-1" || created.Metadata.EnvironmentID != "env-1" {
		t.Fatalf("expected default project/env injected, got %+v", created.Metadata)
	}

	found, ok, err := client.IdempotencyLookup(ctx, "ticket-abc")
	if err != nil || !ok || found == nil || found.ID != created.ID {
		t.Fatalf("IdempotencyLookup failed: found=%+v ok=%v err=%v", found, ok, err)
	}

	if _, miss, err := client.IdempotencyLookup(ctx, "non-existent"); err != nil || miss {
		t.Fatalf("expected miss, got miss=%v err=%v", miss, err)
	}

	got, err := client.GetConversation(ctx, created.ID)
	if err != nil || got.Annotations.Title != "Resumed" {
		t.Fatalf("GetConversation failed: %+v err=%v", got, err)
	}

	newTitle := "Updated Title"
	archived := true
	upd, err := client.UpdateConversation(ctx, UpdateConversationRequest{
		ConversationID: created.ID,
		Title:          &newTitle,
		Archived:       &archived,
	})
	if err != nil || upd.Annotations.Title != newTitle || !upd.Annotations.Archived {
		t.Fatalf("UpdateConversation failed: %+v err=%v", upd, err)
	}

	if err := client.DeleteConversation(ctx, created.ID); err != nil {
		t.Fatalf("DeleteConversation: %v", err)
	}

	if _, err := client.GetConversation(ctx, created.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound after delete, got %v", err)
	}

	if len(seenPath) == 0 {
		t.Fatalf("no RPCs observed")
	}
}

func TestIdempotencyLookupPaginationClientFilter(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req ListConversationsRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		if req.PageToken == "" {
			_ = json.NewEncoder(w).Encode(ListConversationsResponse{
				Conversations: []Conversation{{ID: "other", Metadata: ConversationMetadata{Tags: []string{"other"}}}},
				NextPageToken: "page-2",
			})
			return
		}
		_ = json.NewEncoder(w).Encode(ListConversationsResponse{
			Conversations: []Conversation{{ID: "match", Annotations: ConversationAnnotations{Tags: []string{IdempotencyTag("k2")}}}},
		})
	}))
	defer srv.Close()

	reg := NewLSEndpointRegistry(Endpoint{Address: srv.URL, CSRFToken: "tok"}, nil)
	client := NewClient(reg, srv.Client())
	conv, ok, err := client.IdempotencyLookup(context.Background(), "k2")
	if err != nil || !ok || conv == nil || conv.ID != "match" {
		t.Fatalf("expected match on page 2, got conv=%+v ok=%v err=%v", conv, ok, err)
	}
}

func TestEndpointRegistryRotationRecovery(t *testing.T) {
	var validToken atomic.Value
	validToken.Store("new-csrf-token")
	var discoveries atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("x-antigravity-csrf-token") != validToken.Load().(string) {
			w.WriteHeader(http.StatusUnauthorized)
			_ = json.NewEncoder(w).Encode(map[string]string{"code": "unauthenticated", "message": "csrf rotated"})
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(ListConversationsResponse{Conversations: []Conversation{}})
	}))
	defer srv.Close()

	reg := NewLSEndpointRegistry(Endpoint{Address: srv.URL, CSRFToken: "stale-csrf-token"}, func(ctx context.Context) (Endpoint, error) {
		discoveries.Add(1)
		return Endpoint{Address: srv.URL, CSRFToken: "new-csrf-token"}, nil
	})
	client := NewClient(reg, srv.Client())

	if _, err := client.ListConversations(context.Background(), ListConversationsRequest{}); err != nil {
		t.Fatalf("expected automatic rotation recovery, got %v", err)
	}
	if discoveries.Load() != 1 {
		t.Fatalf("expected 1 discovery call, got %d", discoveries.Load())
	}

	// MarkStale + HealthCheck should rediscover and succeed.
	reg.MarkStale()
	if !reg.IsStale() {
		t.Fatalf("expected IsStale=true after MarkStale")
	}
	if err := reg.HealthCheck(context.Background(), srv.Client()); err != nil {
		t.Fatalf("HealthCheck failed: %v", err)
	}
	if discoveries.Load() != 2 {
		t.Fatalf("expected 2 discovery calls, got %d", discoveries.Load())
	}
}

func TestNotFoundTrackerV8Guards(t *testing.T) {
	tr := NewNotFoundTracker()
	base := time.Now().UTC()

	// Remote host mismatch -> never prune.
	if tr.ShouldPruneNotFound("c1", "remote-host", "local-host", 10*time.Minute, 0, false, base) {
		t.Fatalf("must not prune mismatched host")
	}
	// Fresh heartbeat <= 120s -> never prune.
	if tr.ShouldPruneNotFound("c1", "local-host", "local-host", 120*time.Second, 0, false, base) {
		t.Fatalf("must not prune fresh heartbeat")
	}
	// Active tickets > 0 -> never prune.
	if tr.ShouldPruneNotFound("c1", "local-host", "local-host", 5*time.Minute, 1, false, base) {
		t.Fatalf("must not prune with active tickets")
	}
	// Live wait PID -> never prune.
	if tr.ShouldPruneNotFound("c1", "local-host", "local-host", 5*time.Minute, 0, true, base) {
		t.Fatalf("must not prune with live wait PID")
	}
	if tr.StrikeCount("c1") != 0 {
		t.Fatalf("guarded checks should not record strikes, got %d", tr.StrikeCount("c1"))
	}

	// 1st and 2nd strike -> false.
	if tr.ShouldPruneNotFound("c1", "local-host", "local-host", 121*time.Second, 0, false, base) {
		t.Fatalf("must not prune on 1st strike")
	}
	if tr.ShouldPruneNotFound("c1", "local-host", "local-host", 121*time.Second, 0, false, base.Add(30*time.Second)) {
		t.Fatalf("must not prune on 2nd strike")
	}
	// 3rd strike but < 90s elapsed -> false.
	if tr.ShouldPruneNotFound("c1", "local-host", "local-host", 121*time.Second, 0, false, base.Add(89*time.Second)) {
		t.Fatalf("must not prune before 90s elapsed")
	}
	// 4th strike at >= 90s elapsed -> true!
	if !tr.ShouldPruneNotFound("c1", "local-host", "local-host", 121*time.Second, 0, false, base.Add(90*time.Second)) {
		t.Fatalf("expected prune after >=3 strikes and >=90s")
	}

	tr.Clear("c1")
	if tr.StrikeCount("c1") != 0 {
		t.Fatalf("expected strikes cleared")
	}
}
