package watch

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/model"
)

const (
	testPollInterval = 20 * time.Millisecond
	testWatchTimeout = 200 * time.Millisecond
)

func writeJSON(t *testing.T, w http.ResponseWriter, status int, v any) {
	t.Helper()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		t.Errorf("encode json: %v", err)
	}
}

func TestTokenLoaderEnvAndKVFallback(t *testing.T) {
	t.Setenv("GITLAB_TOKEN", "env-secret-token-12345")
	tl := NewTokenLoader()
	tok, err := tl.GetGitLabToken(context.Background())
	if err != nil {
		t.Fatalf("GetGitLabToken env: %v", err)
	}
	if tok != "env-secret-token-12345" {
		t.Fatalf("unexpected token: %q", tok)
	}
	tl.RegisterSecret("extra-secret-999")
	redacted := tl.Redact("leak env-secret-token-12345 and extra-secret-999")
	if strings.Contains(redacted, "env-secret-token-12345") || strings.Contains(redacted, "extra-secret-999") {
		t.Fatalf("secret leaked in redacted text: %q", redacted)
	}
	if strings.Count(redacted, gitlabRedactedPlaceholder) != 2 {
		t.Fatalf("expected 2 placeholders, got: %q", redacted)
	}

	// Verify kv CLI fallback path when GITLAB_TOKEN is unset.
	dir := t.TempDir()
	kvScript := filepath.Join(dir, "mock-kv")
	script := "#!/bin/sh\necho 'kv-secret-abcde'\n"
	if err := os.WriteFile(kvScript, []byte(script), 0o700); err != nil {
		t.Fatalf("write mock kv: %v", err)
	}
	t.Setenv("GITLAB_TOKEN", "")
	t.Setenv("KV_BIN", kvScript)
	tl2 := NewTokenLoader()
	tok2, err := tl2.GetGitLabToken(context.Background())
	if err != nil {
		t.Fatalf("GetGitLabToken kv: %v", err)
	}
	if tok2 != "kv-secret-abcde" {
		t.Fatalf("unexpected kv token: %q", tok2)
	}
	if got := tl2.Redact("header=kv-secret-abcde"); got != "header="+gitlabRedactedPlaceholder {
		t.Fatalf("unexpected redaction: %q", got)
	}
}

func TestLastLines(t *testing.T) {
	t.Setenv("GITLAB_TOKEN", "super-secret-xyz")
	var lines []string
	for i := 1; i <= 100; i++ {
		if i == 95 {
			lines = append(lines, "line-95 token=super-secret-xyz")
		} else {
			lines = append(lines, fmt.Sprintf("line-%d", i))
		}
	}
	raw := strings.Join(lines, "\r\n") + "\r\n\r\n"
	tail := LastLines(raw, 30)
	if len(tail) != 30 {
		t.Fatalf("expected 30 lines, got %d", len(tail))
	}
	if tail[0] != "line-71" || tail[29] != "line-100" {
		t.Fatalf("unexpected bounds: first=%q last=%q", tail[0], tail[29])
	}
	if strings.Contains(tail[24], "super-secret-xyz") {
		t.Fatalf("expected secret redacted, got %q", tail[24])
	}
	if !strings.Contains(tail[24], gitlabRedactedPlaceholder) {
		t.Fatalf("expected placeholder, got %q", tail[24])
	}
}

func TestWatchPipelineParentAndChildSuccess(t *testing.T) {
	t.Setenv("GITLAB_TOKEN", "tok-parent-child")
	var polls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("PRIVATE-TOKEN") != "tok-parent-child" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		n := polls.Add(1)
		switch r.URL.EscapedPath() {
		case "/projects/example%2Fproject/pipelines/100":
			status := "running"
			if n >= 3 {
				status = "success"
			}
			writeJSON(t, w, http.StatusOK, glPipeline{ID: 100, Status: status, Ref: "main", SHA: "abc123", WebURL: "https://example/p/100"})
		case "/projects/example%2Fproject/pipelines/100/bridges":
			writeJSON(t, w, http.StatusOK, []glBridge{
				{ID: 1, Name: "child-bridge", Status: "running", DownstreamPipeline: &glPipeline{ID: 200}},
			})
		case "/projects/example%2Fproject/pipelines/200":
			status := "running"
			if n >= 3 {
				status = "success"
			}
			writeJSON(t, w, http.StatusOK, glPipeline{ID: 200, Status: status})
		case "/projects/example%2Fproject/pipelines/200/jobs":
			status := "running"
			if n >= 3 {
				status = "success"
			}
			writeJSON(t, w, http.StatusOK, []glJob{{ID: 201, Name: "unit-test", Stage: "test", Status: status}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	client := NewGitLabClient(srv.URL, NewTokenLoader())
	res, err := client.WatchPipeline(context.Background(), "example/project", 100, true, testPollInterval, testWatchTimeout)
	if err != nil {
		t.Fatalf("WatchPipeline: %v", err)
	}
	if res.Status != ResultSucceeded {
		t.Fatalf("expected succeeded, got %q (%s)", res.Status, res.Summary)
	}
	var sum PipelineSummary
	if err := json.Unmarshal(res.Details, &sum); err != nil {
		t.Fatalf("unmarshal details: %v", err)
	}
	if len(sum.ChildPipelines) != 1 || sum.ChildPipelines[0].ID != 200 || sum.ChildPipelines[0].Status != "success" {
		t.Fatalf("unexpected child summary: %+v", sum.ChildPipelines)
	}
}

func TestWatchPipelineChildManualOnlyImmediateCompletion(t *testing.T) {
	t.Setenv("GITLAB_TOKEN", "tok-manual")

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.EscapedPath() {
		case "/projects/example%2Fproject/pipelines/300":
			writeJSON(t, w, http.StatusOK, glPipeline{ID: 300, Status: "success", Ref: "main"})
		case "/projects/example%2Fproject/pipelines/300/bridges":
			writeJSON(t, w, http.StatusOK, []glBridge{
				{ID: 10, Name: "deploy-bridge", Status: "manual", DownstreamPipeline: &glPipeline{ID: 301}},
			})
		case "/projects/example%2Fproject/pipelines/301":
			// Simulate child pipeline still reporting "waiting_for_resource"/"running" even though
			// every non-manual job succeeded and only manual jobs remain unplayed.
			writeJSON(t, w, http.StatusOK, glPipeline{ID: 301, Status: "running"})
		case "/projects/example%2Fproject/pipelines/301/jobs":
			writeJSON(t, w, http.StatusOK, []glJob{
				{ID: 311, Name: "verify-manifest", Stage: "verify", Status: "success"},
				{ID: 312, Name: "build-and-sign-images", Stage: "release", Status: "manual"},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	client := NewGitLabClient(srv.URL, NewTokenLoader())
	res, err := client.WatchPipeline(context.Background(), "example/project", 300, true, testPollInterval, testWatchTimeout)
	if err != nil {
		t.Fatalf("WatchPipeline: %v", err)
	}
	if res.Status != ResultSucceeded {
		t.Fatalf("expected succeeded immediately on manual-only child, got %q (%s)", res.Status, res.Summary)
	}
	var sum PipelineSummary
	if err := json.Unmarshal(res.Details, &sum); err != nil {
		t.Fatalf("unmarshal details: %v", err)
	}
	if len(sum.ManualJobs) != 1 || sum.ManualJobs[0].Name != "build-and-sign-images" || sum.ManualJobs[0].ID != 312 {
		t.Fatalf("unexpected manual jobs: %+v", sum.ManualJobs)
	}
}

func TestWatchPipelineFailedJobTraceTruncatedAndRedacted(t *testing.T) {
	const secret = "glpat-TOPSECRET-987654"
	t.Setenv("GITLAB_TOKEN", secret)

	var traceLines []string
	for i := 1; i <= 100; i++ {
		if i == 88 {
			traceLines = append(traceLines, fmt.Sprintf("line-%d leaked=%s", i, secret))
		} else {
			traceLines = append(traceLines, fmt.Sprintf("line-%d", i))
		}
	}
	traceBody := strings.Join(traceLines, "\n") + "\n"

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.EscapedPath() {
		case "/projects/example%2Fproject/pipelines/400":
			writeJSON(t, w, http.StatusOK, glPipeline{ID: 400, Status: "failed"})
		case "/projects/example%2Fproject/pipelines/400/bridges":
			writeJSON(t, w, http.StatusOK, []glBridge{})
		case "/projects/example%2Fproject/pipelines/400/jobs":
			writeJSON(t, w, http.StatusOK, []glJob{
				{ID: 401, Name: "ok-job", Stage: "test", Status: "success"},
				{ID: 402, Name: "broken-job", Stage: "build", Status: "failed", WebURL: "https://example/j/402"},
			})
		case "/projects/example%2Fproject/jobs/402/trace":
			_, _ = w.Write([]byte(traceBody))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	client := NewGitLabClient(srv.URL, NewTokenLoader())
	res, err := client.WatchPipeline(context.Background(), "example/project", 400, true, testPollInterval, testWatchTimeout)
	if err != nil {
		t.Fatalf("WatchPipeline: %v", err)
	}
	if res.Status != ResultFailed {
		t.Fatalf("expected failed, got %q", res.Status)
	}
	if len(res.FailedJobs) != 1 || res.FailedJobs[0].JobID != 402 {
		t.Fatalf("unexpected failed jobs: %+v", res.FailedJobs)
	}
	tail := res.FailedJobs[0].TraceTail
	if len(tail) != 30 {
		t.Fatalf("expected 30 trace tail lines, got %d", len(tail))
	}
	if tail[0] != "line-71" || tail[29] != "line-100" {
		t.Fatalf("unexpected trace window: first=%q last=%q", tail[0], tail[29])
	}
	rawResult, err := json.Marshal(res)
	if err != nil {
		t.Fatalf("marshal result: %v", err)
	}
	if strings.Contains(string(rawResult), secret) {
		t.Fatalf("secret leaked in WatchResult: %s", rawResult)
	}
	if !strings.Contains(tail[17], gitlabRedactedPlaceholder) {
		t.Fatalf("expected redacted placeholder at index 17, got %q", tail[17])
	}
}

func TestWatchPipelineTransient503Recovery(t *testing.T) {
	t.Setenv("GITLAB_TOKEN", "tok-transient")
	var attempts atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.EscapedPath() {
		case "/projects/example%2Fproject/pipelines/500":
			if attempts.Add(1) <= 2 {
				http.Error(w, "bad gateway", http.StatusBadGateway)
				return
			}
			writeJSON(t, w, http.StatusOK, glPipeline{ID: 500, Status: "success"})
		case "/projects/example%2Fproject/pipelines/500/bridges":
			writeJSON(t, w, http.StatusOK, []glBridge{})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	client := NewGitLabClient(srv.URL, NewTokenLoader())
	res, err := client.WatchPipeline(context.Background(), "example/project", 500, true, testPollInterval, testWatchTimeout)
	if err != nil {
		t.Fatalf("WatchPipeline: %v", err)
	}
	if res.Status != ResultSucceeded {
		t.Fatalf("expected succeeded after transient 502, got %q (%s)", res.Status, res.Summary)
	}
}

func TestWatchJobFailed(t *testing.T) {
	const secret = "job-secret-token"
	t.Setenv("GITLAB_TOKEN", secret)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.EscapedPath() {
		case "/projects/example%2Fproject/jobs/777":
			writeJSON(t, w, http.StatusOK, glJob{ID: 777, Name: "lint", Stage: "check", Status: "failed"})
		case "/projects/example%2Fproject/jobs/777/trace":
			_, _ = w.Write([]byte("step 1\nboom " + secret + "\n"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	client := NewGitLabClient(srv.URL, NewTokenLoader())
	res, err := client.WatchJob(context.Background(), "example/project", 777, testPollInterval, testWatchTimeout)
	if err != nil {
		t.Fatalf("WatchJob: %v", err)
	}
	if res.Status != ResultFailed || len(res.FailedJobs) != 1 {
		t.Fatalf("unexpected job result: %+v", res)
	}
	joined := strings.Join(res.FailedJobs[0].TraceTail, "\n")
	if strings.Contains(joined, secret) || !strings.Contains(joined, gitlabRedactedPlaceholder) {
		t.Fatalf("expected secret redaction in trace: %q", joined)
	}
}

func TestWatchMRMergedAndClosedAndPipelineDone(t *testing.T) {
	t.Setenv("GITLAB_TOKEN", "tok-mr")
	var mergedPolls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.EscapedPath() {
		case "/projects/example%2Fproject/merge_requests/10":
			state := "opened"
			if mergedPolls.Add(1) >= 2 {
				state = "merged"
			}
			writeJSON(t, w, http.StatusOK, glMergeRequest{IID: 10, State: state, Title: "feat: watch"})
		case "/projects/example%2Fproject/merge_requests/11":
			writeJSON(t, w, http.StatusOK, glMergeRequest{IID: 11, State: "closed", Title: "chore: abandoned"})
		case "/projects/example%2Fproject/merge_requests/12":
			writeJSON(t, w, http.StatusOK, glMergeRequest{
				IID:          12,
				State:        "opened",
				HeadPipeline: &glPipeline{ID: 900, Status: "running"},
			})
		case "/projects/example%2Fproject/pipelines/900":
			writeJSON(t, w, http.StatusOK, glPipeline{ID: 900, Status: "success"})
		case "/projects/example%2Fproject/pipelines/900/bridges":
			writeJSON(t, w, http.StatusOK, []glBridge{})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	client := NewGitLabClient(srv.URL, NewTokenLoader())

	resMerged, err := client.WatchMR(context.Background(), "example/project", 10, "merged", testPollInterval, testWatchTimeout)
	if err != nil {
		t.Fatalf("WatchMR merged: %v", err)
	}
	if resMerged.Status != ResultSucceeded {
		t.Fatalf("expected succeeded for merged MR, got %q", resMerged.Status)
	}

	resClosed, err := client.WatchMR(context.Background(), "example/project", 11, "merged", testPollInterval, testWatchTimeout)
	if err != nil {
		t.Fatalf("WatchMR closed: %v", err)
	}
	if resClosed.Status != ResultCanceled {
		t.Fatalf("expected canceled for closed MR, got %q", resClosed.Status)
	}

	resPipe, err := client.WatchMR(context.Background(), "example/project", 12, "pipeline-done", testPollInterval, testWatchTimeout)
	if err != nil {
		t.Fatalf("WatchMR pipeline-done: %v", err)
	}
	if resPipe.Status != ResultSucceeded || resPipe.Kind != "gitlab-mr" {
		t.Fatalf("expected succeeded gitlab-mr, got %+v", resPipe)
	}
}

func TestWatchHTTPTransitionAndTimeout(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/always503" {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if hits.Add(1) < 3 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	res, err := WatchHTTP(context.Background(), srv.URL+"/health", http.StatusOK, testPollInterval, testWatchTimeout)
	if err != nil {
		t.Fatalf("WatchHTTP: %v", err)
	}
	if res.Status != ResultMatched {
		t.Fatalf("expected matched, got %q (%s)", res.Status, res.Summary)
	}

	resTO, err := WatchHTTP(context.Background(), srv.URL+"/always503", http.StatusOK, testPollInterval, 80*time.Millisecond)
	if err != nil {
		t.Fatalf("WatchHTTP timeout should return nil err, got %v", err)
	}
	if resTO.Status != ResultTimeout {
		t.Fatalf("expected timeout, got %q", resTO.Status)
	}
}

type fakeSessionReader struct {
	mu       sync.Mutex
	sessions map[string]model.SessionRecord
	locks    map[string]*model.ResourceLock
	polls    int
}

func (f *fakeSessionReader) GetSession(sessionID string) (model.SessionRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.polls++
	if f.polls >= 3 {
		rec := f.sessions[sessionID]
		rec.Status = model.StatusDone
		f.sessions[sessionID] = rec
	}
	return f.sessions[sessionID], nil
}

func (f *fakeSessionReader) GetResourceLock(repoRoot, resource string) (*model.ResourceLock, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.polls++
	if f.polls >= 3 {
		return nil, nil
	}
	return f.locks[repoRoot+"|"+resource], nil
}

func TestWatchSessionAndResource(t *testing.T) {
	sr := &fakeSessionReader{
		sessions: map[string]model.SessionRecord{
			"sess-1": {SessionID: "sess-1", Status: model.StatusImplementing},
		},
	}
	res, err := WatchSession(context.Background(), sr, "sess-1", []string{model.StatusDone, model.StatusBlocked}, testPollInterval, testWatchTimeout)
	if err != nil {
		t.Fatalf("WatchSession: %v", err)
	}
	if res.Status != ResultMatched {
		t.Fatalf("expected matched, got %q (%s)", res.Status, res.Summary)
	}

	rr := &fakeSessionReader{
		locks: map[string]*model.ResourceLock{
			"/repo|deploy": {RepoRoot: "/repo", Resource: "deploy", OwnerSession: "other"},
		},
	}
	resLock, err := WatchResource(context.Background(), rr, "/repo", "deploy", testPollInterval, testWatchTimeout)
	if err != nil {
		t.Fatalf("WatchResource: %v", err)
	}
	if resLock.Status != ResultMatched {
		t.Fatalf("expected matched, got %q (%s)", resLock.Status, resLock.Summary)
	}
}

func TestWatchPipelineTimeoutReturnsNilError(t *testing.T) {
	t.Setenv("GITLAB_TOKEN", "tok-timeout")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.EscapedPath() {
		case "/projects/example%2Fproject/pipelines/999":
			writeJSON(t, w, http.StatusOK, glPipeline{ID: 999, Status: "running"})
		case "/projects/example%2Fproject/pipelines/999/bridges":
			writeJSON(t, w, http.StatusOK, []glBridge{})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	client := NewGitLabClient(srv.URL, NewTokenLoader())
	res, err := client.WatchPipeline(context.Background(), "example/project", 999, true, testPollInterval, 80*time.Millisecond)
	if err != nil {
		t.Fatalf("expected nil error on timeout, got %v", err)
	}
	if res.Status != ResultTimeout {
		t.Fatalf("expected timeout status, got %q (%s)", res.Status, res.Summary)
	}
}
