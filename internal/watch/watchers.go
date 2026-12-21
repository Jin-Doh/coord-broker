package watch

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/model"
)

const (
	defaultHTTPPollInterval    = 5 * time.Second
	defaultSessionPollInterval = 1 * time.Second
	defaultProbeTimeout        = 15 * time.Second
)

// SessionReader provides read access to session records and resource locks for watchers.
type SessionReader interface {
	GetSession(sessionID string) (model.SessionRecord, error)
	GetResourceLock(repoRoot, resource string) (*model.ResourceLock, error)
}

type httpProbeDetails struct {
	URL        string `json:"url"`
	ExpectCode int    `json:"expect_code"`
	StatusCode int    `json:"status_code"`
}

type resourceProbeDetails struct {
	RepoRoot     string `json:"repo_root"`
	Resource     string `json:"resource"`
	Free         bool   `json:"free"`
	OwnerSession string `json:"owner_session,omitempty"`
}

// WatchHTTP polls url until it returns expectCode (default 200) or timeout expires.
func WatchHTTP(ctx context.Context, url string, expectCode int, interval, timeout time.Duration) (WatchResult, error) {
	target := strings.TrimSpace(url)
	if target == "" {
		return WatchResult{}, errors.New("watch http url is required")
	}
	if expectCode <= 0 {
		expectCode = http.StatusOK
	}
	interval, timeout = normalizeIntervalTimeout(interval, timeout, defaultHTTPPollInterval)

	client := &http.Client{Timeout: defaultProbeTimeout}
	start := time.Now()
	deadlineCtx, cancel := context.WithDeadline(ctx, start.Add(timeout))
	defer cancel()

	var lastCode int
	var lastErr string

	for {
		req, err := http.NewRequestWithContext(deadlineCtx, http.MethodGet, target, nil)
		if err != nil {
			return WatchResult{}, fmt.Errorf("build http request: %w", err)
		}
		resp, err := client.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return WatchResult{}, ctx.Err()
			}
			if deadlineCtx.Err() != nil {
				return httpTimeoutResult(target, expectCode, lastCode, lastErr, start), nil
			}
			lastErr = err.Error()
		} else {
			lastCode = resp.StatusCode
			lastErr = ""
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
			closeQuietly(resp.Body)

			if resp.StatusCode == expectCode {
				return WatchResult{
					Status:     ResultMatched,
					Kind:       "http",
					ElapsedSec: time.Since(start).Seconds(),
					Summary:    fmt.Sprintf("HTTP %d matched %s", resp.StatusCode, target),
					Details: marshalDetails(httpProbeDetails{
						URL:        target,
						ExpectCode: expectCode,
						StatusCode: resp.StatusCode,
					}),
				}, nil
			}
		}

		if timedOut, canceled := waitPollInterval(ctx, deadlineCtx, interval); canceled {
			return WatchResult{}, ctx.Err()
		} else if timedOut {
			return httpTimeoutResult(target, expectCode, lastCode, lastErr, start), nil
		}
	}
}

func httpTimeoutResult(target string, expectCode, lastCode int, lastErr string, start time.Time) WatchResult {
	summary := fmt.Sprintf("HTTP watch timed out waiting for %d on %s (last code: %d)", expectCode, target, lastCode)
	if lastErr != "" {
		summary += fmt.Sprintf("; last error: %s", lastErr)
	}
	return WatchResult{
		Status:     ResultTimeout,
		Kind:       "http",
		ElapsedSec: time.Since(start).Seconds(),
		Summary:    summary,
		Details: marshalDetails(httpProbeDetails{
			URL:        target,
			ExpectCode: expectCode,
			StatusCode: lastCode,
		}),
	}
}

// WatchSession polls reader.GetSession until session status matches any entry in untilStatuses
// (defaults to ["done", "blocked"]) or timeout expires.
func WatchSession(ctx context.Context, reader SessionReader, sessionID string, untilStatuses []string, interval, timeout time.Duration) (WatchResult, error) {
	if reader == nil {
		return WatchResult{}, errors.New("session reader is nil")
	}
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return WatchResult{}, errors.New("session_id is required")
	}
	if len(untilStatuses) == 0 {
		untilStatuses = []string{model.StatusDone, model.StatusBlocked}
	}
	targets := make(map[string]struct{}, len(untilStatuses))
	for _, s := range untilStatuses {
		norm := strings.ToLower(strings.TrimSpace(s))
		if norm != "" {
			targets[norm] = struct{}{}
		}
	}
	interval, timeout = normalizeIntervalTimeout(interval, timeout, defaultSessionPollInterval)

	start := time.Now()
	deadlineCtx, cancel := context.WithDeadline(ctx, start.Add(timeout))
	defer cancel()

	var lastStatus string
	var lastRec model.SessionRecord
	var lastErr string

	for {
		rec, err := reader.GetSession(sessionID)
		if err != nil {
			lastErr = err.Error()
		} else {
			lastErr = ""
			lastRec = rec
			lastStatus = rec.Status
			if _, ok := targets[strings.ToLower(strings.TrimSpace(rec.Status))]; ok {
				return WatchResult{
					Status:     ResultMatched,
					Kind:       "session",
					ElapsedSec: time.Since(start).Seconds(),
					Summary:    fmt.Sprintf("session %s reached status %s", sessionID, rec.Status),
					Details:    marshalDetails(rec),
				}, nil
			}
		}

		if timedOut, canceled := waitPollInterval(ctx, deadlineCtx, interval); canceled {
			return WatchResult{}, ctx.Err()
		} else if timedOut {
			summary := fmt.Sprintf("session %s timed out waiting for %s (last status: %s)", sessionID, strings.Join(untilStatuses, "|"), nonEmpty(lastStatus, "unknown"))
			if lastErr != "" {
				summary += fmt.Sprintf("; last error: %s", lastErr)
			}
			return WatchResult{
				Status:     ResultTimeout,
				Kind:       "session",
				ElapsedSec: time.Since(start).Seconds(),
				Summary:    summary,
				Details:    marshalDetails(lastRec),
			}, nil
		}
	}
}

// WatchResource polls reader.GetResourceLock until the resource lock is nil (free) or timeout expires.
func WatchResource(ctx context.Context, reader SessionReader, repoRoot, resource string, interval, timeout time.Duration) (WatchResult, error) {
	if reader == nil {
		return WatchResult{}, errors.New("session reader is nil")
	}
	resource = strings.TrimSpace(resource)
	if resource == "" {
		return WatchResult{}, errors.New("resource is required")
	}
	interval, timeout = normalizeIntervalTimeout(interval, timeout, defaultSessionPollInterval)

	start := time.Now()
	deadlineCtx, cancel := context.WithDeadline(ctx, start.Add(timeout))
	defer cancel()

	var lastOwner string
	var lastErr string

	for {
		lock, err := reader.GetResourceLock(repoRoot, resource)
		if err != nil {
			lastErr = err.Error()
		} else if lock == nil {
			return WatchResult{
				Status:     ResultMatched,
				Kind:       "resource",
				ElapsedSec: time.Since(start).Seconds(),
				Summary:    fmt.Sprintf("resource %s is free", resource),
				Details: marshalDetails(resourceProbeDetails{
					RepoRoot: repoRoot,
					Resource: resource,
					Free:     true,
				}),
			}, nil
		} else {
			lastErr = ""
			lastOwner = lock.OwnerSession
		}

		if timedOut, canceled := waitPollInterval(ctx, deadlineCtx, interval); canceled {
			return WatchResult{}, ctx.Err()
		} else if timedOut {
			summary := fmt.Sprintf("resource %s timed out waiting to become free", resource)
			if lastOwner != "" {
				summary += fmt.Sprintf(" (last owner: %s)", lastOwner)
			}
			if lastErr != "" {
				summary += fmt.Sprintf("; last error: %s", lastErr)
			}
			return WatchResult{
				Status:     ResultTimeout,
				Kind:       "resource",
				ElapsedSec: time.Since(start).Seconds(),
				Summary:    summary,
				Details: marshalDetails(resourceProbeDetails{
					RepoRoot:     repoRoot,
					Resource:     resource,
					Free:         false,
					OwnerSession: lastOwner,
				}),
			}, nil
		}
	}
}
