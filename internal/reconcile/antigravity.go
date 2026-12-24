package reconcile

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

const (
	agTotalTimeout        = 1500 * time.Millisecond
	agCallTimeout         = 400 * time.Millisecond
	agNotFoundStrikeLimit = 3
	agNotFoundMinSpacing  = 30 * time.Second
	agFetchConcurrency    = 4

	defaultZombieReapThreshold = 2 * time.Hour
	minZombieReapThreshold     = 30 * time.Minute
)

// ZombieReapThreshold returns the idle duration after which non-running, non-done
// sessions are automatically reaped to done (releasing claimed_paths and resources).
// Defaults to 2h; overrideable via COORD_ZOMBIE_MINUTES (minimum 30m).
func ZombieReapThreshold() time.Duration {
	raw := strings.TrimSpace(os.Getenv("COORD_ZOMBIE_MINUTES"))
	if raw == "" {
		return defaultZombieReapThreshold
	}
	mins, err := strconv.Atoi(raw)
	if err != nil || mins <= 0 {
		return defaultZombieReapThreshold
	}
	d := time.Duration(mins) * time.Minute
	if d < minZombieReapThreshold {
		return minZombieReapThreshold
	}
	return d
}

func sessionLastActive(sess model.SessionRecord) time.Time {
	last := sess.HeartbeatAt
	if sess.LastActiveAt != nil && sess.LastActiveAt.After(last) {
		last = *sess.LastActiveAt
	}
	if sess.UpdatedAt.After(last) {
		last = sess.UpdatedAt
	}
	return last
}

type agFetchResult struct {
	conv     *agGetConvResponse
	notFound bool
	err      error
}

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
		if err == nil && len(active) > 0 {
			locks, _ := st.ListResourceLocks("")
			lockedOwners := make(map[string]struct{}, len(locks))
			for _, lk := range locks {
				lockedOwners[lk.OwnerSession] = struct{}{}
			}
			threads, _ := st.ListRecentThreadsReadOnly("", 100)
			openThreadParticipants := make(map[string]struct{})
			for _, thr := range threads {
				if thr.Status == model.ThreadOpen {
					openThreadParticipants[thr.InitiatorSession] = struct{}{}
					openThreadParticipants[thr.TargetSession] = struct{}{}
				}
			}

			client := &http.Client{Timeout: agCallTimeout}
			results := make([]agFetchResult, len(active))

			workers := agFetchConcurrency
			if len(active) < workers {
				workers = len(active)
			}
			jobs := make(chan int, len(active))
			for i := range active {
				jobs <- i
			}
			close(jobs)

			var wg sync.WaitGroup
			for w := 0; w < workers; w++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for idx := range jobs {
						if rctx.Err() != nil {
							return
						}
						conv, notFound, fetchErr := fetchConversation(rctx, client, baseURL, token, active[idx].SessionID)
						results[idx] = agFetchResult{conv: conv, notFound: notFound, err: fetchErr}
					}
				}()
			}
			wg.Wait()

			now := time.Now().UTC()
			localHost, _ := os.Hostname()

			for i, sess := range active {
				res := results[i]
				if res.err != nil || (!res.notFound && res.conv == nil) {
					continue
				}
				if res.notFound {
					// V8 fix: never prune on a single 404 (LS restart or remote host session); persist strikes in SQLite.
					if sess.HostID != "" && localHost != "" && sess.HostID != localHost {
						continue
					}
					if now.Sub(sess.HeartbeatAt) <= 120*time.Second {
						continue
					}
					shouldPrune, _, strikeErr := st.RecordNotFoundStrike(sess.SessionID, now, agNotFoundStrikeLimit, agNotFoundMinSpacing)
					if strikeErr != nil || !shouldPrune {
						continue
					}
					if _, doneErr := st.MarkSessionDone(sess.SessionID); doneErr == nil {
						pruned++
					}
					continue
				}

				_ = st.ClearNotFoundStrike(sess.SessionID)
				conv := res.conv

				parentID := strings.TrimSpace(conv.Metadata.ParentConversationID)
				if parentID != "" && parentID != sess.ParentConversationID {
					_ = st.SetSessionParent(sess.SessionID, parentID)
				}

				if conv.Annotations.Archived {
					if _, doneErr := st.MarkSessionDone(sess.SessionID); doneErr == nil {
						pruned++
					}
					continue
				}
				if parentID != "" && conv.State.RunState != "RUN_STATE_RUNNING" {
					if _, doneErr := st.MarkSessionDone(sess.SessionID); doneErr == nil {
						pruned++
					}
					continue
				}

				_, holdsLock := lockedOwners[sess.SessionID]
				_, inOpenThread := openThreadParticipants[sess.SessionID]
				lastActive := sess.HeartbeatAt
				if t, pErr := time.Parse(time.RFC3339Nano, conv.State.UpdateTime); pErr == nil && t.After(lastActive) {
					lastActive = t.UTC()
				}
				hasPending := sess.PendingExternal != nil
				if hasPending && staleIdleAfter > 0 {
					pStart := sess.PendingExternal.StartedAt
					if pStart.IsZero() {
						pStart = sess.HeartbeatAt
					}
					if now.Sub(pStart) >= store.AncientPendingExternalTTL && now.Sub(lastActive) >= staleIdleAfter {
						hasPending = false
					}
				}
				if staleIdleAfter > 0 &&
					conv.State.RunState == "RUN_STATE_IDLE" &&
					!hasPending &&
					!holdsLock &&
					!inOpenThread {
					isIdleAnalyzing := sess.Status == model.StatusAnalyzing &&
						len(sess.ClaimedResources) == 0 &&
						len(sess.ClaimedPaths) == 0 &&
						len(sess.TouchedPaths) == 0 &&
						now.Sub(lastActive) >= staleIdleAfter
					// Also auto-prune idle implementing sessions whose worktree is clean and already merged into origin/main (or deleted).
					isMergedIdleImpl := sess.Status == model.StatusImplementing &&
						len(sess.ClaimedResources) == 0 &&
						now.Sub(lastActive) >= 2*staleIdleAfter &&
						isWorktreeCleanAndMerged(rctx, sess.WorktreePath)
					isLongIdleBlocked := sess.Status == model.StatusBlocked &&
						now.Sub(lastActive) >= 2*staleIdleAfter
					if isIdleAnalyzing || isMergedIdleImpl || isLongIdleBlocked {
						if _, doneErr := st.MarkSessionDone(sess.SessionID); doneErr == nil {
							pruned++
						}
						continue
					}
				}

				title := firstNonEmpty(conv.Annotations.Title, conv.State.Summary)
				titleChanged := title != "" && title != sess.Title
				updateTitle := ""
				if titleChanged {
					updateTitle = title
				}
				if err := st.UpdateSessionRuntimeState(sess.SessionID, updateTitle, conv.State.RunState, lastActive); err == nil && titleChanged {
					enriched++
				}
			}
		}
	}

	if staleIdleAfter > 0 {
		if n, err := st.PruneStaleSessions(staleIdleAfter); err == nil {
			pruned += n
		}
		// Also prune idle implementing sessions whose local worktree is clean and already merged into origin/main.
		if active, err := st.ListActiveSessions("", false); err == nil {
			now := time.Now().UTC()
			locks, _ := st.ListResourceLocks("")
			lockedOwners := make(map[string]struct{}, len(locks))
			for _, lk := range locks {
				lockedOwners[lk.OwnerSession] = struct{}{}
			}
			for _, sess := range active {
				if sess.Status != model.StatusImplementing || sess.PendingExternal != nil || len(sess.ClaimedResources) > 0 {
					continue
				}
				if _, holds := lockedOwners[sess.SessionID]; holds {
					continue
				}
				lastAct := sess.HeartbeatAt
				if sess.LastActiveAt != nil && sess.LastActiveAt.After(lastAct) {
					lastAct = *sess.LastActiveAt
				}
				if now.Sub(lastAct) < 2*staleIdleAfter {
					continue
				}
				pctx, pcancel := context.WithTimeout(ctx, 500*time.Millisecond)
				cleanMerged := isWorktreeCleanAndMerged(pctx, sess.WorktreePath)
				pcancel()
				if cleanMerged {
					if _, doneErr := st.MarkSessionDone(sess.SessionID); doneErr == nil {
						pruned++
					}
				}
			}
		}
	}

	// Auto-reap ancient zombie sessions (not RUN_STATE_RUNNING and idle >= ZombieReapThreshold)
	// even when LS env is unset or the session shared the main workspace with dirty files.
	zombieThreshold := ZombieReapThreshold()
	if zombieThreshold > 0 {
		if active, err := st.ListActiveSessions("", false); err == nil {
			now := time.Now().UTC()
			for _, sess := range active {
				if sess.Status == model.StatusDone {
					continue
				}
				if strings.TrimSpace(sess.RunState) == "RUN_STATE_RUNNING" {
					continue
				}
				lastActive := sessionLastActive(sess)
				if lastActive.IsZero() || now.Sub(lastActive) < zombieThreshold {
					continue
				}
				if sess.PendingExternal != nil {
					pendingStart := sess.PendingExternal.StartedAt
					if pendingStart.IsZero() {
						pendingStart = lastActive
					}
					if now.Sub(pendingStart) < store.AncientPendingExternalTTL {
						continue
					}
				}
				if _, doneErr := st.MarkSessionDone(sess.SessionID); doneErr == nil {
					pruned++
				}
			}
		}
	}
	return pruned, enriched
}

func isWorktreeCleanAndMerged(ctx context.Context, wtPath string) bool {
	wt := strings.TrimSpace(wtPath)
	if wt == "" {
		return false
	}
	fi, err := os.Stat(wt)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return true
		}
		return false
	}
	if !fi.IsDir() {
		return false
	}
	dirty, err := ListWorktreeDirtyFiles(ctx, wt)
	if err != nil || len(dirty) > 0 {
		return false
	}
	// Fail closed when origin/main is absent or git diff errors (never prune active unmerged sessions).
	diff, err := ListWorktreeBranchDiffFilesStrict(ctx, wt)
	if err != nil {
		return false
	}
	return len(diff) == 0
}
