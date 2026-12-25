package agclient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/crypto"
)

const (
	// ServicePrefix is the official Connect RPC prefix for Antigravity ConversationService.
	ServicePrefix = "/product.v1.ConversationService/"

	// IdempotencyTagPrefix tags conversations for duplicate-free respawn lookups.
	IdempotencyTagPrefix = "coord:idem:"

	defaultRPCTimeout = 10 * time.Second
	maxResponseBytes  = 4 << 20 // 4 MiB
	maxIdemLookupPages = 5
)

// ErrNotFound is returned when ConversationService reports HTTP 404 or Connect code "not_found".
var ErrNotFound = errors.New("agclient: conversation not found")

// RPCError captures a non-2xx Connect RPC status without leaking CSRF tokens.
type RPCError struct {
	Method     string
	StatusCode int
	Code       string
	Message    string
}

func (e *RPCError) Error() string {
	if e.Code != "" {
		return fmt.Sprintf("agclient %s HTTP %d (%s): %s", e.Method, e.StatusCode, e.Code, e.Message)
	}
	if e.Message != "" {
		return fmt.Sprintf("agclient %s HTTP %d: %s", e.Method, e.StatusCode, e.Message)
	}
	return fmt.Sprintf("agclient %s HTTP %d", e.Method, e.StatusCode)
}

// PromptPart is one official text element inside the prompt: [{"text": "..."}] array.
type PromptPart struct {
	Text string `json:"text"`
}

// ConversationMetadata contains immutable routing and parent linkage metadata.
type ConversationMetadata struct {
	ParentConversationID string   `json:"parentConversationId,omitempty"`
	RootConversationID   string   `json:"rootConversationId,omitempty"`
	Tags                 []string `json:"tags,omitempty"`
	ProjectID            string   `json:"projectId,omitempty"`
	EnvironmentID        string   `json:"environmentId,omitempty"`
}

// ConversationAnnotations stores mutable UI annotations on a conversation.
type ConversationAnnotations struct {
	Title    string   `json:"title,omitempty"`
	Archived bool     `json:"archived,omitempty"`
	Tags     []string `json:"tags,omitempty"`
}

// ConversationState reflects Antigravity's execution state.
type ConversationState struct {
	Summary    string `json:"summary,omitempty"`
	RunState   string `json:"runState,omitempty"`
	UpdateTime string `json:"updateTime,omitempty"`
}

// Conversation is the official ConversationService resource model.
type Conversation struct {
	ID          string                  `json:"id"`
	Metadata    ConversationMetadata    `json:"metadata,omitempty"`
	Annotations ConversationAnnotations `json:"annotations,omitempty"`
	State       ConversationState       `json:"state,omitempty"`
}

// CreateConversationRequest invokes CreateConversation using the official prompt: [{"text":"..."}] array.
type CreateConversationRequest struct {
	Prompt        []PromptPart          `json:"prompt"`
	Title         string                `json:"title,omitempty"`
	Tags          []string              `json:"tags,omitempty"`
	ProjectID     string                `json:"projectId,omitempty"`
	EnvironmentID string                `json:"environmentId,omitempty"`
	Metadata      *ConversationMetadata `json:"metadata,omitempty"`
}

// ListConversationsRequest invokes ListConversations.
type ListConversationsRequest struct {
	PageSize  int    `json:"pageSize,omitempty"`
	PageToken string `json:"pageToken,omitempty"`
	TagFilter string `json:"tagFilter,omitempty"`
}

// ListConversationsResponse is returned by ListConversations.
type ListConversationsResponse struct {
	Conversations []Conversation `json:"conversations"`
	NextPageToken string         `json:"nextPageToken,omitempty"`
}

// GetConversationRequest invokes GetConversation.
type GetConversationRequest struct {
	ConversationID string `json:"conversationId"`
}

// UpdateConversationRequest invokes UpdateConversation.
type UpdateConversationRequest struct {
	ConversationID string       `json:"conversationId"`
	Title          *string      `json:"title,omitempty"`
	Archived       *bool        `json:"archived,omitempty"`
	Tags           []string     `json:"tags,omitempty"`
	Prompt         []PromptPart `json:"prompt,omitempty"`
}

// DeleteConversationRequest invokes DeleteConversation.
type DeleteConversationRequest struct {
	ConversationID string `json:"conversationId"`
}

// Client speaks exclusively the 5 official Antigravity ConversationService Connect RPCs.
type Client struct {
	Registry   *LSEndpointRegistry
	HTTPClient *http.Client
}

// NewClient constructs a Client bound to an in-memory LSEndpointRegistry.
func NewClient(registry *LSEndpointRegistry, httpClient *http.Client) *Client {
	if httpClient == nil {
		httpClient = &http.Client{Timeout: defaultRPCTimeout}
	}
	return &Client{
		Registry:   registry,
		HTTPClient: httpClient,
	}
}

func (c *Client) httpClient() *http.Client {
	if c != nil && c.HTTPClient != nil {
		return c.HTTPClient
	}
	return &http.Client{Timeout: defaultRPCTimeout}
}

func redactWithToken(msg, token string) string {
	out := msg
	if token != "" {
		out = strings.ReplaceAll(out, token, "[REDACTED]")
	}
	return crypto.RedactString(out)
}

func (c *Client) doOnce(ctx context.Context, ep Endpoint, method string, reqBody []byte, out any) (retryable bool, err error) {
	baseURL := ep.BaseURL()
	if baseURL == "" || ep.CSRFToken == "" {
		return true, ErrEndpointUnavailable
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+ServicePrefix+method, bytes.NewReader(reqBody))
	if err != nil {
		return false, fmt.Errorf("build %s request: %w", method, err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Connect-Protocol-Version", "1")
	req.Header.Set("x-antigravity-csrf-token", ep.CSRFToken)

	resp, err := c.httpClient().Do(req)
	if err != nil {
		return true, fmt.Errorf("call %s: %s", method, redactWithToken(err.Error(), ep.CSRFToken))
	}
	defer func() { _ = resp.Body.Close() }()

	body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if readErr != nil {
		return true, fmt.Errorf("read %s response: %w", method, readErr)
	}

	if resp.StatusCode == http.StatusNotFound {
		return false, ErrNotFound
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var errEnv struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		}
		_ = json.Unmarshal(body, &errEnv)
		if errEnv.Code == "not_found" {
			return false, ErrNotFound
		}
		msg := redactWithToken(strings.TrimSpace(errEnv.Message), ep.CSRFToken)
		if msg == "" {
			snippet := redactWithToken(strings.TrimSpace(string(body)), ep.CSRFToken)
			if len(snippet) > 300 {
				snippet = snippet[:300]
			}
			msg = snippet
		}
		retry := resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden
		return retry, &RPCError{
			Method:     method,
			StatusCode: resp.StatusCode,
			Code:       errEnv.Code,
			Message:    msg,
		}
	}

	if out != nil && len(bytes.TrimSpace(body)) > 0 {
		if err := json.Unmarshal(body, out); err != nil {
			return false, fmt.Errorf("decode %s response: %w", method, err)
		}
	}
	return false, nil
}

func (c *Client) callRPC(ctx context.Context, method string, req any, out any) error {
	if c == nil || c.Registry == nil {
		return ErrEndpointUnavailable
	}
	payload, err := json.Marshal(req)
	if err != nil {
		return fmt.Errorf("marshal %s request: %w", method, err)
	}

	ep, err := c.Registry.Resolve(ctx)
	if err != nil {
		return err
	}

	retryable, err := c.doOnce(ctx, ep, method, payload, out)
	if err == nil {
		return nil
	}
	if !retryable || ctx.Err() != nil {
		return err
	}

	// Endpoint or CSRF token likely rotated: mark stale and attempt one fresh discovery retry.
	c.Registry.MarkStale()
	fresh, rErr := c.Registry.Resolve(ctx)
	if rErr != nil {
		return err
	}
	_, retryErr := c.doOnce(ctx, fresh, method, payload, out)
	return retryErr
}

// CreateConversation invokes the official CreateConversation RPC.
// Prompt must contain at least one non-empty PromptPart encoded as prompt: [{"text": "..."}].
func (c *Client) CreateConversation(ctx context.Context, req CreateConversationRequest) (Conversation, error) {
	if len(req.Prompt) == 0 {
		return Conversation{}, errors.New("agclient: prompt array must contain at least one {\"text\": ...} entry")
	}
	hasText := false
	for _, p := range req.Prompt {
		if strings.TrimSpace(p.Text) != "" {
			hasText = true
			break
		}
	}
	if !hasText {
		return Conversation{}, errors.New("agclient: prompt array must contain non-empty text")
	}

	// Fill default project/environment from active registry entry if omitted.
	if ep, ok := c.Registry.Get(); ok {
		if req.ProjectID == "" {
			req.ProjectID = ep.ProjectID
		}
		if req.EnvironmentID == "" {
			req.EnvironmentID = ep.EnvironmentID
		}
	}

	var conv Conversation
	if err := c.callRPC(ctx, "CreateConversation", req, &conv); err != nil {
		return Conversation{}, err
	}
	return conv, nil
}

// ListConversations invokes the official ListConversations RPC.
func (c *Client) ListConversations(ctx context.Context, req ListConversationsRequest) (ListConversationsResponse, error) {
	var resp ListConversationsResponse
	if err := c.callRPC(ctx, "ListConversations", req, &resp); err != nil {
		return ListConversationsResponse{}, err
	}
	if resp.Conversations == nil {
		resp.Conversations = []Conversation{}
	}
	return resp, nil
}

// GetConversation invokes the official GetConversation RPC.
func (c *Client) GetConversation(ctx context.Context, convID string) (Conversation, error) {
	convID = strings.TrimSpace(convID)
	if convID == "" {
		return Conversation{}, errors.New("agclient: conversation_id is required")
	}
	var conv Conversation
	if err := c.callRPC(ctx, "GetConversation", GetConversationRequest{ConversationID: convID}, &conv); err != nil {
		return Conversation{}, err
	}
	return conv, nil
}

// UpdateConversation invokes the official UpdateConversation RPC.
func (c *Client) UpdateConversation(ctx context.Context, req UpdateConversationRequest) (Conversation, error) {
	req.ConversationID = strings.TrimSpace(req.ConversationID)
	if req.ConversationID == "" {
		return Conversation{}, errors.New("agclient: conversation_id is required")
	}
	var conv Conversation
	if err := c.callRPC(ctx, "UpdateConversation", req, &conv); err != nil {
		return Conversation{}, err
	}
	return conv, nil
}

// DeleteConversation invokes the official DeleteConversation RPC.
func (c *Client) DeleteConversation(ctx context.Context, convID string) error {
	convID = strings.TrimSpace(convID)
	if convID == "" {
		return errors.New("agclient: conversation_id is required")
	}
	return c.callRPC(ctx, "DeleteConversation", DeleteConversationRequest{ConversationID: convID}, nil)
}

// IdempotencyTag formats the canonical tag used for respawn deduplication.
func IdempotencyTag(idemKey string) string {
	return IdempotencyTagPrefix + strings.TrimSpace(idemKey)
}

func conversationHasTag(conv Conversation, tag string) bool {
	for _, t := range conv.Metadata.Tags {
		if t == tag {
			return true
		}
	}
	for _, t := range conv.Annotations.Tags {
		if t == tag {
			return true
		}
	}
	return false
}

// IdempotencyLookup checks whether a conversation tagged with coord:idem:<idemKey> already exists
// using the official ListConversations RPC.
func (c *Client) IdempotencyLookup(ctx context.Context, idemKey string) (*Conversation, bool, error) {
	idemKey = strings.TrimSpace(idemKey)
	if idemKey == "" {
		return nil, false, errors.New("agclient: idempotency key is required")
	}
	tag := IdempotencyTag(idemKey)
	pageToken := ""
	for page := 0; page < maxIdemLookupPages; page++ {
		resp, err := c.ListConversations(ctx, ListConversationsRequest{
			PageSize:  100,
			PageToken: pageToken,
			TagFilter: tag,
		})
		if err != nil {
			return nil, false, err
		}
		for i := range resp.Conversations {
			if conversationHasTag(resp.Conversations[i], tag) {
				conv := resp.Conversations[i]
				return &conv, true, nil
			}
		}
		if strings.TrimSpace(resp.NextPageToken) == "" || resp.NextPageToken == pageToken {
			break
		}
		pageToken = resp.NextPageToken
	}
	return nil, false, nil
}
