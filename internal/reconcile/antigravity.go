package reconcile

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

const (
	agTotalTimeout = 1500 * time.Millisecond
	agCallTimeout  = 400 * time.Millisecond
)

type agGetConvRequest struct {
	ConversationID string `json:"conversationId"`
}

type agConvMetadata struct {
	ParentConversationID string `json:"parentConversationId"`
}

type agConvAnnotations struct {
	Title    string `json:"title"`
	Archived bool   `json:"archived"`
}

type agConvState struct {
	Summary    string `json:"summary"`
	RunState   string `json:"runState"`
	UpdateTime string `json:"updateTime"`
}

type agGetConvResponse struct {
	ID          string            `json:"id"`
	Metadata    agConvMetadata    `json:"metadata"`
	Annotations agConvAnnotations `json:"annotations"`
	State       agConvState       `json:"state"`
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if t := strings.TrimSpace(v); t != "" {
			return t
		}
	}
	return ""
}

func fetchConversation(ctx context.Context, client *http.Client, baseURL, csrfToken, convID string) (*agGetConvResponse, bool, error) {
	body, err := json.Marshal(agGetConvRequest{ConversationID: convID})
	if err != nil {
		return nil, false, err
	}
	reqCtx, cancel := context.WithTimeout(ctx, agCallTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, baseURL+"/product.v1.ConversationService/GetConversation", bytes.NewReader(body))
	if err != nil {
		return nil, false, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Connect-Protocol-Version", "1")
	req.Header.Set("x-antigravity-csrf-token", csrfToken)

	resp, err := client.Do(req)
	if err != nil {
		return nil, false, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusNotFound {
		return nil, true, nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var errBody struct {
			Code string `json:"code"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&errBody)
		if errBody.Code == "not_found" {
			return nil, true, nil
		}
		return nil, false, fmt.Errorf("ConversationService HTTP %d", resp.StatusCode)
	}

	var parsed agGetConvResponse
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		return nil, false, err
	}
	return &parsed, false, nil
}

// ReconcileAntigravitySessions syncs active broker sessions with Antigravity's ConversationService:
// it marks finished child subagents, archived/deleted conversations, and stale idle sessions as done,
// and enriches active sessions with their real conversation titles.
func ReconcileAntigravitySessions(ctx context.Context, st *store.Store, lsAddr, csrfToken string, staleIdleAfter time.Duration) (pruned int, enriched int) {
	if st == nil {
		return 0, 0
	}
	addr := strings.TrimSpace(lsAddr)
	token := strings.TrimSpace(csrfToken)

	if addr != "" && token != "" {
		baseURL := addr
		if !strings.HasPrefix(baseURL, "http://") && !strings.HasPrefix(baseURL, "https://") {
			baseURL = "http://" + baseURL
		}
		baseURL = strings.TrimRight(baseURL, "/")

		rctx, cancel := context.WithTimeout(ctx, agTotalTimeout)
		defer cancel()

		active, err := st.ListActiveSessions("", false)
		if err == nil {
			locks, _ := st.ListResourceLocks("")
			lockedOwners := make(map[string]struct{}, len(locks))
			for _, lk := range locks {
				lockedOwners[lk.OwnerSession] = struct{}{}
			}

			client := &http.Client{Timeout: agCallTimeout}
			now := time.Now().UTC()

			for _, sess := range active {
				if rctx.Err() != nil {
					break
				}
				conv, notFound, fetchErr := fetchConversation(rctx, client, baseURL, token, sess.SessionID)
				if fetchErr != nil {
					continue
				}
				if notFound {
					if _, doneErr := st.MarkSessionDone(sess.SessionID); doneErr == nil {
						pruned++
					}
					continue
				}
				if conv.Annotations.Archived {
					if _, doneErr := st.MarkSessionDone(sess.SessionID); doneErr == nil {
						pruned++
					}
					continue
				}
				if strings.TrimSpace(conv.Metadata.ParentConversationID) != "" && conv.State.RunState != "RUN_STATE_RUNNING" {
					if _, doneErr := st.MarkSessionDone(sess.SessionID); doneErr == nil {
						pruned++
					}
					continue
				}

				_, holdsLock := lockedOwners[sess.SessionID]
				if staleIdleAfter > 0 &&
					conv.State.RunState == "RUN_STATE_IDLE" &&
					sess.Status == model.StatusAnalyzing &&
					len(sess.ClaimedPaths) == 0 &&
					len(sess.ClaimedResources) == 0 &&
					sess.PendingExternal == nil &&
					!holdsLock {
					lastActive := sess.HeartbeatAt
					if t, pErr := time.Parse(time.RFC3339Nano, conv.State.UpdateTime); pErr == nil && t.After(lastActive) {
						lastActive = t.UTC()
					}
					if now.Sub(lastActive) >= staleIdleAfter {
						if _, doneErr := st.MarkSessionDone(sess.SessionID); doneErr == nil {
							pruned++
						}
						continue
					}
				}

				title := firstNonEmpty(conv.Annotations.Title, conv.State.Summary)
				if title != "" && title != sess.Title {
					if err := st.SetSessionTitle(sess.SessionID, title); err == nil {
						enriched++
					}
				}
			}
		}
	}

	if staleIdleAfter > 0 {
		if n, err := st.PruneStaleSessions(staleIdleAfter); err == nil {
			pruned += n
		}
	}
	return pruned, enriched
}
