package reconcile

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

const (
	agTotalTimeout                 = 1500 * time.Millisecond
	agCallTimeout                  = 400 * time.Millisecond
	agNotFoundStrikeLimit          = 3
	agNotFoundMinSpacing           = 30 * time.Second
	agFetchConcurrency             = 4
	defaultSyncSubagentMaxSessions = 16
	defaultParentNegativeCacheTTL  = 60 * time.Second
	maxConfirmedCacheEntries       = 512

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
	RootConversationID   string `json:"rootConversationId"`
}

func resolveParentOrRootID(sessID string, meta agConvMetadata) string {
	sid := strings.TrimSpace(sessID)
	if root := strings.TrimSpace(meta.RootConversationID); root != "" && root != sid {
		return root
	}
	if parent := strings.TrimSpace(meta.ParentConversationID); parent != "" && parent != sid {
		return parent
	}
	return ""
}

func normalizeLSBaseURL(lsAddr string) string {
	addr := strings.TrimSpace(lsAddr)
	if addr == "" {
		return ""
	}
	if !strings.HasPrefix(addr, "http://") && !strings.HasPrefix(addr, "https://") {
		addr = "http://" + addr
	}
	return strings.TrimRight(addr, "/")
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

// SubagentParentSyncer wraps SyncSubagentParents with an in-memory negative cache
// for confirmed top-level sessions so periodic sweeps never hammer LS repeatedly
// for sessions already confirmed to have no parent lineage.
type SubagentParentSyncer struct {
	mu          sync.Mutex
	negativeTTL time.Duration
	now         func() time.Time
	confirmed   map[string]time.Time // sessionID -> negative-cache expiry
}

// NewSubagentParentSyncer constructs a syncer with the given negative-cache TTL
// (defaults to 60s when <= 0).
func NewSubagentParentSyncer(negativeTTL time.Duration, now func() time.Time) *SubagentParentSyncer {
	if negativeTTL <= 0 {
		negativeTTL = defaultParentNegativeCacheTTL
	}
	if now == nil {
		now = func() time.Time { return time.Now().UTC() }
	}
	return &SubagentParentSyncer{
		negativeTTL: negativeTTL,
		now:         now,
		confirmed:   make(map[string]time.Time),
	}
}

// Sync runs a bounded subagent parent lookup sweep while skipping top-level sessions
// still fresh in the in-memory negative cache.
func (s *SubagentParentSyncer) Sync(ctx context.Context, st *store.Store, lsAddr, csrfToken string, maxSessions int) (updated int) {
	if s == nil {
		return SyncSubagentParents(ctx, st, lsAddr, csrfToken, maxSessions)
	}
	return syncSubagentParents(ctx, st, lsAddr, csrfToken, maxSessions, s)
}

func (s *SubagentParentSyncer) isConfirmedTopLevel(sessionID string, now time.Time) bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	exp, ok := s.confirmed[sessionID]
	if !ok {
		return false
	}
	if now.Before(exp) {
		return true
	}
	delete(s.confirmed, sessionID)
	return false
}

func (s *SubagentParentSyncer) recordTopLevel(sessionID string, now time.Time) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.confirmed[sessionID] = now.Add(s.negativeTTL)
	if len(s.confirmed) <= 256 {
		return
	}
	for k, exp := range s.confirmed {
		if !now.Before(exp) {
			delete(s.confirmed, k)
		}
	}
	if len(s.confirmed) <= maxConfirmedCacheEntries {
		return
	}
	// Hard cap: evict oldest-expiring entries (preserving the just-recorded sessionID)
	// so the negative cache map can never grow unboundedly.
	excess := len(s.confirmed) - maxConfirmedCacheEntries
	type cacheEntry struct {
		id  string
		exp time.Time
	}
	entries := make([]cacheEntry, 0, len(s.confirmed))
	for k, exp := range s.confirmed {
		if k == sessionID {
			continue
		}
		entries = append(entries, cacheEntry{id: k, exp: exp})
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].exp.Equal(entries[j].exp) {
			return entries[i].id < entries[j].id
		}
		return entries[i].exp.Before(entries[j].exp)
	})
	for i := 0; i < excess && i < len(entries); i++ {
		delete(s.confirmed, entries[i].id)
	}
}

func (s *SubagentParentSyncer) clearTopLevel(sessionID string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	delete(s.confirmed, sessionID)
	s.mu.Unlock()
}

// SyncSubagentParents queries Antigravity LS GetConversation only for active non-done sessions
// whose ParentConversationID is empty (up to maxSessions, bounded concurrency, 1.5s timeout),
// caches rootConversationId (falling back to parentConversationId) via st.SetSessionParent,
// and marks non-running subagents done. Transient LS errors are silently ignored.
func SyncSubagentParents(ctx context.Context, st *store.Store, lsAddr, csrfToken string, maxSessions int) (updated int) {
	return syncSubagentParents(ctx, st, lsAddr, csrfToken, maxSessions, nil)
}

func syncSubagentParents(ctx context.Context, st *store.Store, lsAddr, csrfToken string, maxSessions int, cache *SubagentParentSyncer) (updated int) {
	if st == nil {
		return 0
	}
	baseURL := normalizeLSBaseURL(lsAddr)
	token := strings.TrimSpace(csrfToken)
	if baseURL == "" || token == "" {
		return 0
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if maxSessions <= 0 {
		maxSessions = defaultSyncSubagentMaxSessions
	}

	active, err := st.ListActiveSessions("", false)
	if err != nil || len(active) == 0 {
		return 0
	}

	now := time.Now().UTC()
	if cache != nil && cache.now != nil {
		now = cache.now().UTC()
	}

	candidates := make([]model.SessionRecord, 0, min(len(active), maxSessions))
	for _, sess := range active {
		if strings.TrimSpace(sess.ParentConversationID) != "" {
			continue
		}
		if cache != nil && cache.isConfirmedTopLevel(sess.SessionID, now) {
			continue
		}
		candidates = append(candidates, sess)
		if len(candidates) >= maxSessions {
			break
		}
	}
	if len(candidates) == 0 {
		return 0
	}

	rctx, cancel := context.WithTimeout(ctx, agTotalTimeout)
	defer cancel()

	client := &http.Client{Timeout: agCallTimeout}
	results := make([]agFetchResult, len(candidates))

	workers := agFetchConcurrency
	if len(candidates) < workers {
		workers = len(candidates)
	}
	jobs := make(chan int, len(candidates))
	for i := range candidates {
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
				conv, notFound, fetchErr := fetchConversation(rctx, client, baseURL, token, candidates[idx].SessionID)
				results[idx] = agFetchResult{conv: conv, notFound: notFound, err: fetchErr}
			}
		}()
	}
	wg.Wait()

	for i, sess := range candidates {
		res := results[i]
		if res.err != nil || res.notFound || res.conv == nil {
			continue
		}
		parentID := resolveParentOrRootID(sess.SessionID, res.conv.Metadata)
		if parentID == "" {
			if cache != nil {
				cache.recordTopLevel(sess.SessionID, now)
			}
			continue
		}
		if cache != nil {
			cache.clearTopLevel(sess.SessionID)
		}
		if err := st.SetSessionParent(sess.SessionID, parentID); err == nil {
			updated++
		}
		if res.conv.State.RunState != "RUN_STATE_RUNNING" {
			_, _ = st.MarkSessionDone(sess.SessionID)
		}
	}
	return updated
}

// ReconcileAntigravitySessions syncs active broker sessions with Antigravity's ConversationService:
// it marks finished child subagents, archived/deleted conversations, and stale idle sessions as done,
// and enriches active sessions with their real conversation titles.
func ReconcileAntigravitySessions(ctx context.Context, st *store.Store, lsAddr, csrfToken string, staleIdleAfter time.Duration) (pruned int, enriched int) {
	if st == nil {
		return 0, 0
	}
	baseURL := normalizeLSBaseURL(lsAddr)
	token := strings.TrimSpace(csrfToken)

	if baseURL != "" && token != "" {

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

				parentID := resolveParentOrRootID(sess.SessionID, conv.Metadata)
				if parentID != "" && parentID != sess.ParentConversationID {
					_ = st.SetSessionParent(sess.SessionID, parentID)
				}
				effectiveParent := firstNonEmpty(parentID, sess.ParentConversationID)
				if effectiveParent == sess.SessionID {
					effectiveParent = ""
				}

				if conv.Annotations.Archived {
					if _, doneErr := st.MarkSessionDone(sess.SessionID); doneErr == nil {
						pruned++
					}
					continue
				}
				if effectiveParent != "" && conv.State.RunState != "RUN_STATE_RUNNING" {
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
