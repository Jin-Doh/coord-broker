package bridge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/model"
)

const (
	lsProgressNoteRunning = "Antigravity 세션 작업 중"
	lsGetConvTimeout      = 10 * time.Second
)

var errLSConversationNotFound = errors.New("ls conversation not found")

type lsGetConversationRequest struct {
	ConversationID string `json:"conversationId"`
}

type lsConversationState struct {
	Summary    string `json:"summary,omitempty"`
	RunState   string `json:"runState,omitempty"`
	UpdateTime string `json:"updateTime,omitempty"`
}

type lsGetConversationResponse struct {
	ID           string              `json:"id,omitempty"`
	State        lsConversationState `json:"state,omitempty"`
	Conversation *struct {
		ID    string              `json:"id,omitempty"`
		State lsConversationState `json:"state,omitempty"`
	} `json:"conversation,omitempty"`
}

type lsWatcherParams struct {
	masterURL      string
	job            model.HandoffJob
	localSessionID string
	fencingToken   int64
	idemKey        string
	leaseTTL       time.Duration
	startedAt      time.Time
}

func (b *Bridge) getLSConversationState(ctx context.Context, convID string) (lsConversationState, error) {
	lsAddr := normalizeLSAddress(b.cfg.LSAddress)
	if lsAddr == "" {
		return lsConversationState{}, errors.New("bridge: LSAddress is empty")
	}
	endpoint := lsAddr + "/product.v1.ConversationService/GetConversation"
	reqBytes, err := json.Marshal(lsGetConversationRequest{ConversationID: convID})
	if err != nil {
		return lsConversationState{}, fmt.Errorf("marshal get conversation request: %w", err)
	}

	reqCtx, cancel := context.WithTimeout(ctx, lsGetConvTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, endpoint, bytes.NewReader(reqBytes))
	if err != nil {
		return lsConversationState{}, fmt.Errorf("build get conversation request: %s", b.redact(err.Error()))
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Connect-Protocol-Version", "1")
	if csrf := strings.TrimSpace(b.cfg.CSRFToken); csrf != "" {
		req.Header.Set("x-antigravity-csrf-token", csrf)
	}

	resp, err := b.client.Do(req)
	if err != nil {
		return lsConversationState{}, fmt.Errorf("get conversation failed: %s", b.redact(err.Error()))
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes))
	if err != nil {
		return lsConversationState{}, fmt.Errorf("read get conversation response: %s", b.redact(err.Error()))
	}
	if resp.StatusCode == http.StatusNotFound {
		return lsConversationState{}, errLSConversationNotFound
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var errEnv struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		}
		if json.Unmarshal(body, &errEnv) == nil && strings.EqualFold(strings.TrimSpace(errEnv.Code), "not_found") {
			return lsConversationState{}, errLSConversationNotFound
		}
		return lsConversationState{}, fmt.Errorf("get conversation HTTP %d: %s", resp.StatusCode, b.redact(strings.TrimSpace(string(body))))
	}

	var parsed lsGetConversationResponse
	if len(bytes.TrimSpace(body)) > 0 {
		if err := json.Unmarshal(body, &parsed); err != nil {
			return lsConversationState{}, fmt.Errorf("decode get conversation response: %w", err)
		}
	}
	if parsed.Conversation != nil && parsed.State.RunState == "" && parsed.State.UpdateTime == "" {
		return parsed.Conversation.State, nil
	}
	return parsed.State, nil
}

// startLSWatcher spawns a detached background goroutine tracked by b.watchWG that
// polls Antigravity LS GetConversation and relays heartbeats or terminal failure reports.
// The caller MUST already hold 1 activeLSDispatches slot, which is transferred to the watcher
// and released when the watcher exits.
func (b *Bridge) startLSWatcher(params lsWatcherParams) {
	if params.startedAt.IsZero() {
		params.startedAt = b.nowFn()
	}
	if params.leaseTTL <= 0 {
		params.leaseTTL = defaultLeaseTTL
	}

	b.mu.Lock()
	if prevCancel, exists := b.watchers[params.job.ID]; exists {
		prevCancel()
	}
	wCtx, wCancel := context.WithCancel(b.watchBaseCtx)
	b.watcherSeq++
	mySeq := b.watcherSeq
	b.watchers[params.job.ID] = wCancel
	b.watcherIDs[params.job.ID] = mySeq
	b.watchWG.Add(1)
	b.mu.Unlock()

	go func() {
		defer b.watchWG.Done()
		defer wCancel()
		defer func() {
			b.mu.Lock()
			if b.watcherIDs[params.job.ID] == mySeq {
				delete(b.watchers, params.job.ID)
				delete(b.watcherIDs, params.job.ID)
			}
			if b.activeLSDispatches > 0 {
				b.activeLSDispatches--
			}
			b.mu.Unlock()
		}()

		b.runLSWatchLoop(wCtx, params)
	}()
}

func (b *Bridge) cancelLSWatcher(jobID string) {
	b.mu.Lock()
	cancel, ok := b.watchers[jobID]
	b.mu.Unlock()
	if ok && cancel != nil {
		cancel()
	}
}

func (b *Bridge) runLSWatchLoop(ctx context.Context, p lsWatcherParams) {
	ticker := time.NewTicker(b.heartbeatInterval)
	defer ticker.Stop()

	lastHeartbeatOK := b.nowFn()
	abortCutoff := leaseAbortCutoff(p.leaseTTL)
	var (
		lastUpdateTime string
		idleSince      time.Time
	)

	finishTerminal := func(localStatus string, failSummary string) {
		if failSummary != "" {
			failRes, _ := json.Marshal(errorResultPayload{
				Error:        b.redact(failSummary),
				FencingToken: p.fencingToken,
			})
			reportErr := b.completeHandoff(ctx, p.masterURL, p.job.ID, completeHandoffRequest{
				Summary:        b.redact(failSummary),
				Status:         "failed",
				FencingToken:   p.fencingToken,
				LocalSessionID: p.localSessionID,
			})
			if errors.Is(reportErr, errHandoffRevoked) {
				localStatus = revokedLocalStatus(reportErr)
			} else if reportErr != nil {
				fmt.Fprintf(os.Stderr, "coord-broker bridge ls_watcher complete_error handoff_id=%s session_id=%s err=%s\n",
					p.job.ID, p.localSessionID, b.redact(reportErr.Error()))
				localStatus = "report_failed"
			}
			p.job.Result = failRes
		} else {
			p.job.Result = attachResultMeta(p.job.Result, p.fencingToken, "")
		}
		p.job.Status = localStatus
		p.job.LocalSessionID = p.localSessionID
		p.job.UpdatedAt = b.nowFn()
		if b.store != nil {
			_ = b.store.UpsertHandoffJob(p.job)
		}
		b.clearActiveIdemKey(p.idemKey, p.job.ID)
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		now := b.nowFn()
		if now.Sub(p.startedAt) >= b.lsWatchMaxTTL {
			finishTerminal("failed", fmt.Sprintf("Antigravity LS session %s exceeded max watch TTL (%s)", p.localSessionID, b.lsWatchMaxTTL))
			return
		}

		state, err := b.getLSConversationState(ctx, p.localSessionID)
		if errors.Is(err, errLSConversationNotFound) {
			finishTerminal("failed", fmt.Sprintf("Antigravity LS conversation %s not found (404)", p.localSessionID))
			return
		}
		if err != nil {
			sinceOK := b.nowFn().Sub(lastHeartbeatOK)
			fmt.Fprintf(os.Stderr, "coord-broker bridge ls_watcher poll_error handoff_id=%s session_id=%s elapsed_since_ok=%s err=%s\n",
				p.job.ID, p.localSessionID, sinceOK.Round(time.Second), b.redact(err.Error()))
			if sinceOK >= abortCutoff {
				p.job.Result = mustMarshalJSON(errorResultPayload{
					Error:        "heartbeat_lost",
					FencingToken: p.fencingToken,
				})
				finishTerminal("revoked", "")
				return
			}
			continue
		}

		runState := strings.ToUpper(strings.TrimSpace(state.RunState))
		if runState == "RUN_STATE_RUNNING" || runState == "RUNNING" {
			idleSince = time.Time{}
			if state.UpdateTime != "" {
				lastUpdateTime = state.UpdateTime
			}
			hbErr := b.sendHeartbeatWithNote(ctx, p.masterURL, p.job.ID, p.fencingToken, lsProgressNoteRunning)
			if errors.Is(hbErr, errHandoffRevoked) {
				finishTerminal(revokedLocalStatus(hbErr), "")
				return
			}
			if hbErr != nil {
				sinceOK := b.nowFn().Sub(lastHeartbeatOK)
				fmt.Fprintf(os.Stderr, "coord-broker bridge ls_watcher heartbeat_error handoff_id=%s fencing_token=%d elapsed_since_ok=%s err=%s\n",
					p.job.ID, p.fencingToken, sinceOK.Round(time.Second), b.redact(hbErr.Error()))
				if sinceOK >= abortCutoff {
					p.job.Result = mustMarshalJSON(errorResultPayload{
						Error:        "heartbeat_lost",
						FencingToken: p.fencingToken,
					})
					finishTerminal("revoked", "")
					return
				}
				continue
			}
			lastHeartbeatOK = b.nowFn()
			continue
		}

		// RUN_STATE_IDLE (or unspecified idle state):
		// Enforce startup grace, then require updateTime unchanged for lsIdleTimeout before failing.
		if now.Sub(p.startedAt) < b.lsStartupGrace {
			idleSince = time.Time{}
			lastUpdateTime = state.UpdateTime
		} else {
			if idleSince.IsZero() || state.UpdateTime != lastUpdateTime {
				lastUpdateTime = state.UpdateTime
				idleSince = now
			} else if now.Sub(idleSince) >= b.lsIdleTimeout {
				finishTerminal("failed", fmt.Sprintf("Antigravity LS session %s stayed idle without progress for %s", p.localSessionID, b.lsIdleTimeout))
				return
			}
		}

		// Probe heartbeat while idle so a remote completion (HTTP 409) stops the watcher promptly
		// instead of waiting out the full idle timeout and sending a spurious failure.
		hbErr := b.sendHeartbeatWithNote(ctx, p.masterURL, p.job.ID, p.fencingToken, "")
		if errors.Is(hbErr, errHandoffRevoked) {
			finishTerminal(revokedLocalStatus(hbErr), "")
			return
		}
		if hbErr != nil {
			sinceOK := b.nowFn().Sub(lastHeartbeatOK)
			fmt.Fprintf(os.Stderr, "coord-broker bridge ls_watcher idle_heartbeat_error handoff_id=%s fencing_token=%d elapsed_since_ok=%s err=%s\n",
				p.job.ID, p.fencingToken, sinceOK.Round(time.Second), b.redact(hbErr.Error()))
			if sinceOK >= abortCutoff {
				p.job.Result = mustMarshalJSON(errorResultPayload{
					Error:        "heartbeat_lost",
					FencingToken: p.fencingToken,
				})
				finishTerminal("revoked", "")
				return
			}
			continue
		}
		lastHeartbeatOK = b.nowFn()
	}
}

// RehydrateDispatchedWatchers scans SQLite for status='dispatched' rows on daemon startup
// and resumes background LS conversation watchers for each dispatched session.
func (b *Bridge) RehydrateDispatchedWatchers(ctx context.Context) int {
	if ctx.Err() != nil || b.store == nil {
		return 0
	}
	masterURL := strings.TrimRight(strings.TrimSpace(b.cfg.MasterURL), "/")
	if masterURL == "" || strings.TrimSpace(b.cfg.LSAddress) == "" {
		return 0
	}

	b.loadActiveIdemKeys()

	jobs, err := b.store.ListHandoffJobsByStatuses([]string{"dispatched"})
	if err != nil {
		fmt.Fprintf(os.Stderr, "coord-broker bridge rehydrate query error: %v\n", err)
		return 0
	}

	rehydrated := 0
	for _, job := range jobs {
		if ctx.Err() != nil {
			break
		}
		var disp dispatchResultPayload
		_ = json.Unmarshal(job.Result, &disp)
		sessionID := firstNonEmpty(job.LocalSessionID, disp.LocalSessionID)
		if sessionID == "" {
			continue
		}
		var payload handoffPayload
		_ = json.Unmarshal(job.Payload, &payload)
		idemKey := firstNonEmpty(disp.IdempotencyKey, payload.IdempotencyKey)

		startedAt := job.UpdatedAt
		if disp.DispatchedAt != "" {
			if parsed, perr := time.Parse(time.RFC3339, disp.DispatchedAt); perr == nil {
				startedAt = parsed
			}
		}
		if startedAt.IsZero() {
			startedAt = b.nowFn()
		}
		leaseTTL := defaultLeaseTTL
		if disp.LeaseTTLSec > 0 {
			leaseTTL = time.Duration(disp.LeaseTTLSec) * time.Second
		}

		b.mu.Lock()
		if _, already := b.watchers[job.ID]; already {
			b.mu.Unlock()
			continue
		}
		b.activeLSDispatches++
		if idemKey != "" {
			b.activeIdemKeys[idemKey] = job.ID
		}
		b.mu.Unlock()

		b.startLSWatcher(lsWatcherParams{
			masterURL:      masterURL,
			job:            job,
			localSessionID: sessionID,
			fencingToken:   disp.FencingToken,
			idemKey:        idemKey,
			leaseTTL:       leaseTTL,
			startedAt:      startedAt,
		})
		rehydrated++
	}
	return rehydrated
}

func normalizeLSAddress(raw string) string {
	lsAddr := strings.TrimRight(strings.TrimSpace(raw), "/")
	if lsAddr == "" {
		return ""
	}
	if !strings.HasPrefix(lsAddr, "http://") && !strings.HasPrefix(lsAddr, "https://") {
		lsAddr = "http://" + lsAddr
	}
	return lsAddr
}
