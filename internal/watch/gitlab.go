package watch

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const (
	defaultGitLabPollInterval = 8 * time.Second
	defaultWatchTimeout       = 15 * time.Minute
	defaultHTTPTimeout        = 20 * time.Second
	maxTraceTailLines         = 30
	maxAPIResponseBytes       = 4 << 20  // 4 MiB
	maxTraceResponseBytes     = 10 << 20 // 10 MiB
)

// WatchResult status constants.
const (
	ResultSucceeded = "succeeded"
	ResultFailed    = "failed"
	ResultCanceled  = "canceled"
	ResultMatched   = "matched"
	ResultTimeout   = "timeout"
)

// FailedJobTail holds metadata and the redacted trailing log lines for a failed job.
type FailedJobTail struct {
	JobID     int64    `json:"job_id"`
	Name      string   `json:"name"`
	Stage     string   `json:"stage"`
	Status    string   `json:"status"`
	WebURL    string   `json:"web_url"`
	TraceTail []string `json:"trace_tail"`
}

// ManualJobInfo describes an unplayed manual job waiting on operator action.
type ManualJobInfo struct {
	ID         int64  `json:"id"`
	Name       string `json:"name"`
	Stage      string `json:"stage"`
	PipelineID int64  `json:"pipeline_id"`
}

// ChildPipelineSummary captures the status of a bridge downstream pipeline.
type ChildPipelineSummary struct {
	ID         int64           `json:"id"`
	BridgeName string          `json:"bridge_name"`
	Status     string          `json:"status"`
	ManualJobs []ManualJobInfo `json:"manual_jobs,omitempty"`
}

// PipelineSummary captures the parent and child state for a watched GitLab pipeline.
type PipelineSummary struct {
	ID             int64                  `json:"id"`
	Status         string                 `json:"status"`
	Ref            string                 `json:"ref"`
	SHA            string                 `json:"sha"`
	WebURL         string                 `json:"web_url"`
	ChildPipelines []ChildPipelineSummary `json:"child_pipelines,omitempty"`
	ManualJobs     []ManualJobInfo        `json:"manual_jobs,omitempty"`
}

// WatchResult is the typed terminal result returned by all watch functions.
type WatchResult struct {
	Status     string          `json:"status"`
	Kind       string          `json:"kind"`
	ElapsedSec float64         `json:"elapsed_sec"`
	Summary    string          `json:"summary"`
	FailedJobs []FailedJobTail `json:"failed_jobs,omitempty"`
	Details    json.RawMessage `json:"details,omitempty"`
}

// GitLabClient polls GitLab REST API v4 resources using an in-memory TokenLoader.
type GitLabClient struct {
	BaseURL    string
	HTTPClient *http.Client
	Tokens     *TokenLoader
}

// NewGitLabClient creates a GitLabClient defaulting BaseURL to GITLAB_API_URL or DefaultGitLabAPIURL.
func NewGitLabClient(baseURL string, tokens *TokenLoader) *GitLabClient {
	resolved := strings.TrimSpace(baseURL)
	if resolved == "" {
		resolved = strings.TrimSpace(os.Getenv("GITLAB_API_URL"))
	}
	if resolved == "" {
		resolved = DefaultGitLabAPIURL
	}
	if tokens == nil {
		tokens = NewTokenLoader()
	}
	return &GitLabClient{
		BaseURL: strings.TrimRight(resolved, "/"),
		HTTPClient: &http.Client{
			Timeout: defaultHTTPTimeout,
		},
		Tokens: tokens,
	}
}

type glPipeline struct {
	ID     int64  `json:"id"`
	Status string `json:"status"`
	Ref    string `json:"ref"`
	SHA    string `json:"sha"`
	WebURL string `json:"web_url"`
}

type glBridge struct {
	ID                 int64       `json:"id"`
	Name               string      `json:"name"`
	Stage              string      `json:"stage"`
	Status             string      `json:"status"`
	DownstreamPipeline *glPipeline `json:"downstream_pipeline"`
}

type glJob struct {
	ID            int64  `json:"id"`
	Name          string `json:"name"`
	Stage         string `json:"stage"`
	Status        string `json:"status"`
	WebURL        string `json:"web_url"`
	AllowFailure  bool   `json:"allow_failure"`
	FailureReason string `json:"failure_reason,omitempty"`
}

type glMergeRequest struct {
	IID                 int64       `json:"iid"`
	Title               string      `json:"title"`
	State               string      `json:"state"`
	WebURL              string      `json:"web_url"`
	MergeStatus         string      `json:"merge_status"`
	DetailedMergeStatus string      `json:"detailed_merge_status"`
	HeadPipeline        *glPipeline `json:"head_pipeline"`
}

type httpStatusError struct {
	statusCode int
	body       string
	retryAfter time.Duration
}

func (e *httpStatusError) Error() string {
	if e.body != "" {
		return fmt.Sprintf("gitlab api returned HTTP %d: %s", e.statusCode, e.body)
	}
	return fmt.Sprintf("gitlab api returned HTTP %d", e.statusCode)
}

func parseRetryAfterHeader(val string) time.Duration {
	s := strings.TrimSpace(val)
	if s == "" {
		return 0
	}
	if secs, err := strconv.Atoi(s); err == nil && secs > 0 {
		d := time.Duration(secs) * time.Second
		if d > 60*time.Second {
			return 60 * time.Second
		}
		return d
	}
	if t, err := http.ParseTime(s); err == nil {
		d := time.Until(t)
		if d > 0 {
			if d > 60*time.Second {
				return 60 * time.Second
			}
			return d
		}
	}
	return 0
}

func retryDelayForError(err error, fallback time.Duration) time.Duration {
	var statusErr *httpStatusError
	if errors.As(err, &statusErr) && statusErr.retryAfter > fallback {
		return statusErr.retryAfter
	}
	return fallback
}

func closeQuietly(c io.Closer) {
	if c != nil {
		_ = c.Close()
	}
}

func isTransientError(err error) bool {
	if err == nil {
		return false
	}
	var statusErr *httpStatusError
	if errors.As(err, &statusErr) {
		switch statusErr.statusCode {
		case http.StatusTooManyRequests, http.StatusInternalServerError, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
			return true
		default:
			return false
		}
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	if errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.ECONNREFUSED) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr)
}

func isPipelineTerminal(status string) bool {
	switch status {
	case "success", "failed", "canceled", "skipped":
		return true
	default:
		return false
	}
}

func isJobDoneOrManual(status string) bool {
	switch status {
	case "success", "failed", "canceled", "skipped", "manual":
		return true
	default:
		return false
	}
}

func isBridgeSettled(status string) bool {
	switch status {
	case "success", "failed", "canceled", "skipped", "manual":
		return true
	default:
		return false
	}
}

func normalizeProject(project string) string {
	if p := strings.TrimSpace(project); p != "" {
		return p
	}
	if envP := strings.TrimSpace(os.Getenv("GITLAB_PROJECT")); envP != "" {
		return envP
	}
	return DefaultGitLabProject
}

func normalizeIntervalTimeout(interval, timeout, defaultInterval time.Duration) (time.Duration, time.Duration) {
	if interval <= 0 {
		interval = defaultInterval
	}
	if timeout <= 0 {
		timeout = defaultWatchTimeout
	}
	return interval, timeout
}

func (c *GitLabClient) httpClient() *http.Client {
	if c.HTTPClient != nil {
		return c.HTTPClient
	}
	return &http.Client{Timeout: defaultHTTPTimeout}
}

func (c *GitLabClient) tokenLoader() *TokenLoader {
	if c.Tokens != nil {
		return c.Tokens
	}
	return NewTokenLoader()
}

func (c *GitLabClient) apiBase() string {
	base := strings.TrimRight(strings.TrimSpace(c.BaseURL), "/")
	if base == "" {
		base = DefaultGitLabAPIURL
	}
	return base
}

func (c *GitLabClient) doRequest(ctx context.Context, method, path string, payload any, maxBytes int64) ([]byte, error) {
	tokens := c.tokenLoader()
	token, err := tokens.GetGitLabToken(ctx)
	if err != nil {
		return nil, err
	}
	var bodyReader io.Reader
	if payload != nil {
		raw, mErr := json.Marshal(payload)
		if mErr != nil {
			return nil, fmt.Errorf("marshal gitlab request %s: %w", path, mErr)
		}
		bodyReader = bytes.NewReader(raw)
	}
	reqURL := c.apiBase() + path
	req, err := http.NewRequestWithContext(ctx, method, reqURL, bodyReader)
	if err != nil {
		return nil, fmt.Errorf("build gitlab request %s: %w", path, err)
	}
	req.Header.Set("PRIVATE-TOKEN", token)
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := c.httpClient().Do(req)
	if err != nil {
		return nil, fmt.Errorf("gitlab %s %s: %s", method, path, tokens.Redact(err.Error()))
	}
	defer closeQuietly(resp.Body)

	data, readErr := io.ReadAll(io.LimitReader(resp.Body, maxBytes))
	if readErr != nil {
		return nil, fmt.Errorf("read gitlab response %s: %w", path, readErr)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		snippet := tokens.Redact(strings.TrimSpace(string(data)))
		if len(snippet) > 300 {
			snippet = snippet[:300]
		}
		return nil, &httpStatusError{
			statusCode: resp.StatusCode,
			body:       snippet,
			retryAfter: parseRetryAfterHeader(resp.Header.Get("Retry-After")),
		}
	}
	return data, nil
}

func (c *GitLabClient) doGet(ctx context.Context, path string, maxBytes int64) ([]byte, error) {
	return c.doRequest(ctx, http.MethodGet, path, nil, maxBytes)
}

// FetchJobFailureReason reads /projects/:id/jobs/:job_id and returns its failure_reason string.
func (c *GitLabClient) FetchJobFailureReason(ctx context.Context, project string, jobID int64) (string, error) {
	project = normalizeProject(project)
	if project == "" {
		return "", errors.New("gitlab project is required")
	}
	projectEsc := url.PathEscape(project)
	var job glJob
	if err := c.getJSON(ctx, fmt.Sprintf("/projects/%s/jobs/%d", projectEsc, jobID), &job); err != nil {
		return "", err
	}
	return strings.TrimSpace(job.FailureReason), nil
}

// PlayManualJob triggers a manual GitLab job.
func (c *GitLabClient) PlayManualJob(ctx context.Context, project string, jobID int64) error {
	project = normalizeProject(project)
	if project == "" {
		return errors.New("gitlab project is required")
	}
	_, err := c.doRequest(ctx, http.MethodPost, fmt.Sprintf("/projects/%s/jobs/%d/play", url.PathEscape(project), jobID), nil, maxAPIResponseBytes)
	return err
}

// RetryJob retries a GitLab job and returns the new job ID when present.
func (c *GitLabClient) RetryJob(ctx context.Context, project string, jobID int64) (int64, error) {
	project = normalizeProject(project)
	if project == "" {
		return 0, errors.New("gitlab project is required")
	}
	body, err := c.doRequest(ctx, http.MethodPost, fmt.Sprintf("/projects/%s/jobs/%d/retry", url.PathEscape(project), jobID), nil, maxAPIResponseBytes)
	if err != nil {
		return 0, err
	}
	var job glJob
	if len(bytes.TrimSpace(body)) > 0 {
		_ = json.Unmarshal(body, &job)
	}
	return job.ID, nil
}

// CancelPipeline cancels a GitLab pipeline.
func (c *GitLabClient) CancelPipeline(ctx context.Context, project string, pipelineID int64) error {
	project = normalizeProject(project)
	if project == "" {
		return errors.New("gitlab project is required")
	}
	_, err := c.doRequest(ctx, http.MethodPost, fmt.Sprintf("/projects/%s/pipelines/%d/cancel", url.PathEscape(project), pipelineID), nil, maxAPIResponseBytes)
	return err
}

// MergeMRWithSHA merges a GitLab merge request strictly pinned to expectedSHA.
func (c *GitLabClient) MergeMRWithSHA(ctx context.Context, project string, mrIID int64, expectedSHA string) error {
	project = normalizeProject(project)
	if project == "" {
		return errors.New("gitlab project is required")
	}
	if strings.TrimSpace(expectedSHA) == "" {
		return errors.New("expectedSHA is required")
	}
	payload := map[string]any{
		"sha": strings.TrimSpace(expectedSHA),
	}
	_, err := c.doRequest(ctx, http.MethodPut, fmt.Sprintf("/projects/%s/merge_requests/%d/merge", url.PathEscape(project), mrIID), payload, maxAPIResponseBytes)
	return err
}

// CloseMRWithComment optionally posts a comment and closes a GitLab merge request.
func (c *GitLabClient) CloseMRWithComment(ctx context.Context, project string, mrIID int64, comment string) error {
	project = normalizeProject(project)
	if project == "" {
		return errors.New("gitlab project is required")
	}
	projectEsc := url.PathEscape(project)
	if body := strings.TrimSpace(comment); body != "" {
		if _, err := c.doRequest(ctx, http.MethodPost, fmt.Sprintf("/projects/%s/merge_requests/%d/notes", projectEsc, mrIID), map[string]string{"body": body}, maxAPIResponseBytes); err != nil {
			return err
		}
	}
	_, err := c.doRequest(ctx, http.MethodPut, fmt.Sprintf("/projects/%s/merge_requests/%d", projectEsc, mrIID), map[string]string{"state_event": "close"}, maxAPIResponseBytes)
	return err
}

func (c *GitLabClient) getJSON(ctx context.Context, path string, out any) error {
	body, err := c.doGet(ctx, path, maxAPIResponseBytes)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(body, out); err != nil {
		return fmt.Errorf("decode gitlab response %s: %w", path, err)
	}
	return nil
}

func (c *GitLabClient) getJobTrace(ctx context.Context, projectEsc string, jobID int64) (string, error) {
	path := fmt.Sprintf("/projects/%s/jobs/%d/trace", projectEsc, jobID)
	body, err := c.doGet(ctx, path, maxTraceResponseBytes)
	if err != nil {
		return "", err
	}
	return string(body), nil
}

// LastLines splits text into lines, strips trailing empty lines, caps the result to the
// last n lines, and redacts any secret known via environment variables.
func LastLines(text string, n int) []string {
	return lastLinesWithRedactor(text, n, NewTokenLoader().Redact)
}

func lastLinesWithRedactor(text string, n int, redact func(string) string) []string {
	if n <= 0 || text == "" {
		return []string{}
	}
	normalized := strings.ReplaceAll(text, "\r\n", "\n")
	lines := strings.Split(normalized, "\n")
	for len(lines) > 0 && lines[len(lines)-1] == "" {
		lines = lines[:len(lines)-1]
	}
	if len(lines) == 0 {
		return []string{}
	}
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	out := make([]string, len(lines))
	for i, line := range lines {
		if redact != nil {
			out[i] = redact(line)
		} else {
			out[i] = line
		}
	}
	return out
}

func waitPollInterval(ctx, deadlineCtx context.Context, interval time.Duration) (timedOut bool, canceled bool) {
	if ctx.Err() != nil {
		return false, true
	}
	if deadlineCtx.Err() != nil {
		return true, false
	}
	wait := interval
	if dl, ok := deadlineCtx.Deadline(); ok {
		rem := time.Until(dl)
		if rem <= 0 {
			return true, false
		}
		if rem < wait {
			wait = rem
		}
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false, true
	case <-deadlineCtx.Done():
		return true, false
	case <-timer.C:
		return false, false
	}
}

func marshalDetails(v any) json.RawMessage {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil
	}
	return json.RawMessage(raw)
}

func (c *GitLabClient) collectFailedJobs(ctx context.Context, projectEsc string, pipelineID int64, cachedJobs []glJob) ([]FailedJobTail, error) {
	jobs := cachedJobs
	if jobs == nil {
		path := fmt.Sprintf("/projects/%s/pipelines/%d/jobs?per_page=100", projectEsc, pipelineID)
		if err := c.getJSON(ctx, path, &jobs); err != nil {
			return nil, err
		}
	}
	var failed []glJob
	for _, j := range jobs {
		if j.Status == "failed" && !j.AllowFailure {
			failed = append(failed, j)
		}
	}
	if len(failed) == 0 {
		for _, j := range jobs {
			if j.Status == "failed" {
				failed = append(failed, j)
			}
		}
	}
	tokens := c.tokenLoader()
	tails := make([]FailedJobTail, 0, len(failed))
	for _, j := range failed {
		trace, err := c.getJobTrace(ctx, projectEsc, j.ID)
		var tailLines []string
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			tailLines = []string{fmt.Sprintf("[trace unavailable: %s]", tokens.Redact(err.Error()))}
		} else {
			tailLines = lastLinesWithRedactor(trace, maxTraceTailLines, tokens.Redact)
		}
		tails = append(tails, FailedJobTail{
			JobID:     j.ID,
			Name:      j.Name,
			Stage:     j.Stage,
			Status:    j.Status,
			WebURL:    j.WebURL,
			TraceTail: tailLines,
		})
	}
	return tails, nil
}

func analyzeChildJobs(pipelineID int64, status string, jobs []glJob) (manualJobs []ManualJobInfo, manualOnly bool) {
	allDoneOrManual := len(jobs) > 0
	for _, j := range jobs {
		if j.Status == "manual" {
			manualJobs = append(manualJobs, ManualJobInfo{
				ID:         j.ID,
				Name:       j.Name,
				Stage:      j.Stage,
				PipelineID: pipelineID,
			})
		}
		if !isJobDoneOrManual(j.Status) {
			allDoneOrManual = false
		}
	}
	if status == "manual" {
		return manualJobs, true
	}
	if len(manualJobs) > 0 && allDoneOrManual {
		return manualJobs, true
	}
	return manualJobs, false
}

// WatchPipeline polls a GitLab pipeline (and optionally its downstream bridge child pipelines)
// until completion, failure, cancellation, manual-only pause, or timeout.
func (c *GitLabClient) WatchPipeline(ctx context.Context, project string, pipelineID int64, includeChildren bool, interval, timeout time.Duration) (WatchResult, error) {
	project = normalizeProject(project)
	if project == "" {
		return WatchResult{}, errors.New("gitlab project is required (pass --project or set GITLAB_PROJECT)")
	}
	projectEsc := url.PathEscape(project)
	interval, timeout = normalizeIntervalTimeout(interval, timeout, defaultGitLabPollInterval)

	start := time.Now()
	deadlineCtx, cancel := context.WithDeadline(ctx, start.Add(timeout))
	defer cancel()

	var lastStatus string
	var lastSummary PipelineSummary
	var lastTransient string

	for {
		res, done, err := c.pollPipelineOnce(deadlineCtx, projectEsc, pipelineID, includeChildren, start)
		if err != nil {
			if ctx.Err() != nil {
				return WatchResult{}, ctx.Err()
			}
			if errors.Is(err, context.DeadlineExceeded) || deadlineCtx.Err() != nil {
				return pipelineTimeoutResult(pipelineID, start, lastStatus, lastSummary, lastTransient), nil
			}
			if isTransientError(err) {
				lastTransient = c.tokenLoader().Redact(err.Error())
				if timedOut, canceled := waitPollInterval(ctx, deadlineCtx, retryDelayForError(err, interval)); canceled {
					return WatchResult{}, ctx.Err()
				} else if timedOut {
					return pipelineTimeoutResult(pipelineID, start, lastStatus, lastSummary, lastTransient), nil
				}
				continue
			}
			return WatchResult{}, err
		}
		if done {
			return res, nil
		}
		var snap PipelineSummary
		if len(res.Details) > 0 {
			_ = json.Unmarshal(res.Details, &snap)
		}
		lastStatus = snap.Status
		lastSummary = snap
		lastTransient = ""

		if timedOut, canceled := waitPollInterval(ctx, deadlineCtx, interval); canceled {
			return WatchResult{}, ctx.Err()
		} else if timedOut {
			return pipelineTimeoutResult(pipelineID, start, lastStatus, lastSummary, lastTransient), nil
		}
	}
}

func pipelineTimeoutResult(pipelineID int64, start time.Time, lastStatus string, snap PipelineSummary, lastTransient string) WatchResult {
	summary := fmt.Sprintf("pipeline %d timed out (last status: %s)", pipelineID, nonEmpty(lastStatus, "unknown"))
	if lastTransient != "" {
		summary += fmt.Sprintf("; last transient error: %s", lastTransient)
	}
	return WatchResult{
		Status:     ResultTimeout,
		Kind:       "gitlab-pipeline",
		ElapsedSec: time.Since(start).Seconds(),
		Summary:    summary,
		Details:    marshalDetails(snap),
	}
}

func nonEmpty(s, fallback string) string {
	if s == "" {
		return fallback
	}
	return s
}

func (c *GitLabClient) pollPipelineOnce(ctx context.Context, projectEsc string, pipelineID int64, includeChildren bool, start time.Time) (WatchResult, bool, error) {
	var parent glPipeline
	if err := c.getJSON(ctx, fmt.Sprintf("/projects/%s/pipelines/%d", projectEsc, pipelineID), &parent); err != nil {
		return WatchResult{}, false, err
	}

	summary := PipelineSummary{
		ID:     parent.ID,
		Status: parent.Status,
		Ref:    parent.Ref,
		SHA:    parent.SHA,
		WebURL: parent.WebURL,
	}

	var failedPipelineIDs []int64
	childJobsCache := make(map[int64][]glJob)
	allChildrenSettled := true
	hasManualChild := false

	if includeChildren {
		var bridges []glBridge
		if err := c.getJSON(ctx, fmt.Sprintf("/projects/%s/pipelines/%d/bridges?per_page=100", projectEsc, pipelineID), &bridges); err != nil {
			return WatchResult{}, false, err
		}
		for _, b := range bridges {
			if b.DownstreamPipeline == nil || b.DownstreamPipeline.ID == 0 {
				if !isBridgeSettled(b.Status) {
					allChildrenSettled = false
				}
				continue
			}
			childID := b.DownstreamPipeline.ID
			var child glPipeline
			if err := c.getJSON(ctx, fmt.Sprintf("/projects/%s/pipelines/%d", projectEsc, childID), &child); err != nil {
				return WatchResult{}, false, err
			}
			var childJobs []glJob
			if err := c.getJSON(ctx, fmt.Sprintf("/projects/%s/pipelines/%d/jobs?per_page=100", projectEsc, childID), &childJobs); err != nil {
				return WatchResult{}, false, err
			}
			childJobsCache[childID] = childJobs

			childManuals, manualOnly := analyzeChildJobs(childID, child.Status, childJobs)
			summary.ChildPipelines = append(summary.ChildPipelines, ChildPipelineSummary{
				ID:         childID,
				BridgeName: b.Name,
				Status:     child.Status,
				ManualJobs: childManuals,
			})
			summary.ManualJobs = append(summary.ManualJobs, childManuals...)

			if child.Status == "failed" {
				failedPipelineIDs = append(failedPipelineIDs, childID)
			}
			if manualOnly {
				hasManualChild = true
			}
			if !isPipelineTerminal(child.Status) && !manualOnly {
				allChildrenSettled = false
			}
		}
	}

	if parent.Status == "failed" {
		failedPipelineIDs = append([]int64{parent.ID}, failedPipelineIDs...)
	}

	if len(failedPipelineIDs) > 0 {
		var allTails []FailedJobTail
		for _, fid := range failedPipelineIDs {
			tails, err := c.collectFailedJobs(ctx, projectEsc, fid, childJobsCache[fid])
			if err != nil {
				return WatchResult{}, false, err
			}
			allTails = append(allTails, tails...)
		}
		summaryText := fmt.Sprintf("pipeline %d failed (%d failed job(s))", pipelineID, len(allTails))
		return WatchResult{
			Status:     ResultFailed,
			Kind:       "gitlab-pipeline",
			ElapsedSec: time.Since(start).Seconds(),
			Summary:    summaryText,
			FailedJobs: allTails,
			Details:    marshalDetails(summary),
		}, true, nil
	}

	if parent.Status == "canceled" {
		return WatchResult{
			Status:     ResultCanceled,
			Kind:       "gitlab-pipeline",
			ElapsedSec: time.Since(start).Seconds(),
			Summary:    fmt.Sprintf("pipeline %d canceled", pipelineID),
			Details:    marshalDetails(summary),
		}, true, nil
	}

	parentDoneOrManual := parent.Status == "success" || parent.Status == "skipped" || parent.Status == "manual"
	parentAwaitingManualChild := parent.Status == "running" && includeChildren && len(summary.ChildPipelines) > 0 && allChildrenSettled && hasManualChild

	if (parentDoneOrManual && (!includeChildren || allChildrenSettled)) || parentAwaitingManualChild {
		msg := fmt.Sprintf("pipeline %d %s", pipelineID, parent.Status)
		if len(summary.ChildPipelines) > 0 {
			msg += fmt.Sprintf(" (%d child pipeline(s))", len(summary.ChildPipelines))
		}
		if len(summary.ManualJobs) > 0 {
			names := make([]string, 0, len(summary.ManualJobs))
			for _, mj := range summary.ManualJobs {
				names = append(names, mj.Name)
			}
			msg += fmt.Sprintf("; manual jobs ready: %s", strings.Join(names, ", "))
		}
		return WatchResult{
			Status:     ResultSucceeded,
			Kind:       "gitlab-pipeline",
			ElapsedSec: time.Since(start).Seconds(),
			Summary:    msg,
			Details:    marshalDetails(summary),
		}, true, nil
	}

	return WatchResult{Details: marshalDetails(summary)}, false, nil
}

// WatchJob polls a single GitLab job until it finishes or times out.
func (c *GitLabClient) WatchJob(ctx context.Context, project string, jobID int64, interval, timeout time.Duration) (WatchResult, error) {
	project = normalizeProject(project)
	if project == "" {
		return WatchResult{}, errors.New("gitlab project is required (pass --project or set GITLAB_PROJECT)")
	}
	projectEsc := url.PathEscape(project)
	interval, timeout = normalizeIntervalTimeout(interval, timeout, defaultGitLabPollInterval)

	start := time.Now()
	deadlineCtx, cancel := context.WithDeadline(ctx, start.Add(timeout))
	defer cancel()

	var lastJob glJob
	var lastTransient string

	for {
		var job glJob
		err := c.getJSON(deadlineCtx, fmt.Sprintf("/projects/%s/jobs/%d", projectEsc, jobID), &job)
		if err != nil {
			if ctx.Err() != nil {
				return WatchResult{}, ctx.Err()
			}
			if errors.Is(err, context.DeadlineExceeded) || deadlineCtx.Err() != nil {
				return jobTimeoutResult(jobID, start, lastJob, lastTransient), nil
			}
			if isTransientError(err) {
				lastTransient = c.tokenLoader().Redact(err.Error())
				if timedOut, canceled := waitPollInterval(ctx, deadlineCtx, retryDelayForError(err, interval)); canceled {
					return WatchResult{}, ctx.Err()
				} else if timedOut {
					return jobTimeoutResult(jobID, start, lastJob, lastTransient), nil
				}
				continue
			}
			return WatchResult{}, err
		}

		lastJob = job
		lastTransient = ""

		switch job.Status {
		case "success", "skipped", "manual":
			return WatchResult{
				Status:     ResultSucceeded,
				Kind:       "gitlab-job",
				ElapsedSec: time.Since(start).Seconds(),
				Summary:    fmt.Sprintf("job %d (%s) %s", job.ID, job.Name, job.Status),
				Details:    marshalDetails(job),
			}, nil
		case "canceled":
			return WatchResult{
				Status:     ResultCanceled,
				Kind:       "gitlab-job",
				ElapsedSec: time.Since(start).Seconds(),
				Summary:    fmt.Sprintf("job %d (%s) canceled", job.ID, job.Name),
				Details:    marshalDetails(job),
			}, nil
		case "failed":
			tokens := c.tokenLoader()
			trace, traceErr := c.getJobTrace(deadlineCtx, projectEsc, job.ID)
			var tailLines []string
			if traceErr != nil {
				if ctx.Err() != nil {
					return WatchResult{}, ctx.Err()
				}
				tailLines = []string{fmt.Sprintf("[trace unavailable: %s]", tokens.Redact(traceErr.Error()))}
			} else {
				tailLines = lastLinesWithRedactor(trace, maxTraceTailLines, tokens.Redact)
			}
			return WatchResult{
				Status:     ResultFailed,
				Kind:       "gitlab-job",
				ElapsedSec: time.Since(start).Seconds(),
				Summary:    fmt.Sprintf("job %d (%s) failed", job.ID, job.Name),
				FailedJobs: []FailedJobTail{
					{
						JobID:     job.ID,
						Name:      job.Name,
						Stage:     job.Stage,
						Status:    job.Status,
						WebURL:    job.WebURL,
						TraceTail: tailLines,
					},
				},
				Details: marshalDetails(job),
			}, nil
		}

		if timedOut, canceled := waitPollInterval(ctx, deadlineCtx, interval); canceled {
			return WatchResult{}, ctx.Err()
		} else if timedOut {
			return jobTimeoutResult(jobID, start, lastJob, lastTransient), nil
		}
	}
}

func jobTimeoutResult(jobID int64, start time.Time, lastJob glJob, lastTransient string) WatchResult {
	summary := fmt.Sprintf("job %d timed out (last status: %s)", jobID, nonEmpty(lastJob.Status, "unknown"))
	if lastTransient != "" {
		summary += fmt.Sprintf("; last transient error: %s", lastTransient)
	}
	return WatchResult{
		Status:     ResultTimeout,
		Kind:       "gitlab-job",
		ElapsedSec: time.Since(start).Seconds(),
		Summary:    summary,
		Details:    marshalDetails(lastJob),
	}
}

// WatchMR polls a GitLab merge request until it is merged/closed (until="merged")
// or its head pipeline finishes with children (until="pipeline-done").
func (c *GitLabClient) WatchMR(ctx context.Context, project string, mrIID int64, until string, interval, timeout time.Duration) (WatchResult, error) {
	project = normalizeProject(project)
	if project == "" {
		return WatchResult{}, errors.New("gitlab project is required (pass --project or set GITLAB_PROJECT)")
	}
	projectEsc := url.PathEscape(project)
	interval, timeout = normalizeIntervalTimeout(interval, timeout, defaultGitLabPollInterval)

	mode := strings.ToLower(strings.TrimSpace(until))
	if mode == "" {
		mode = "merged"
	}
	if mode != "merged" && mode != "pipeline-done" {
		return WatchResult{}, fmt.Errorf("invalid WatchMR until mode %q (expected \"merged\" or \"pipeline-done\")", until)
	}

	start := time.Now()
	deadline := start.Add(timeout)
	deadlineCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()

	var lastMR glMergeRequest
	var lastTransient string

	for {
		var mr glMergeRequest
		err := c.getJSON(deadlineCtx, fmt.Sprintf("/projects/%s/merge_requests/%d", projectEsc, mrIID), &mr)
		if err != nil {
			if ctx.Err() != nil {
				return WatchResult{}, ctx.Err()
			}
			if errors.Is(err, context.DeadlineExceeded) || deadlineCtx.Err() != nil {
				return mrTimeoutResult(mrIID, mode, start, lastMR, lastTransient), nil
			}
			if isTransientError(err) {
				lastTransient = c.tokenLoader().Redact(err.Error())
				if timedOut, canceled := waitPollInterval(ctx, deadlineCtx, retryDelayForError(err, interval)); canceled {
					return WatchResult{}, ctx.Err()
				} else if timedOut {
					return mrTimeoutResult(mrIID, mode, start, lastMR, lastTransient), nil
				}
				continue
			}
			return WatchResult{}, err
		}

		lastMR = mr
		lastTransient = ""

		if mr.State == "merged" {
			return WatchResult{
				Status:     ResultSucceeded,
				Kind:       "gitlab-mr",
				ElapsedSec: time.Since(start).Seconds(),
				Summary:    fmt.Sprintf("MR !%d merged", mrIID),
				Details:    marshalDetails(mr),
			}, nil
		}
		if mr.State == "closed" {
			return WatchResult{
				Status:     ResultCanceled,
				Kind:       "gitlab-mr",
				ElapsedSec: time.Since(start).Seconds(),
				Summary:    fmt.Sprintf("MR !%d closed", mrIID),
				Details:    marshalDetails(mr),
			}, nil
		}

		if mode == "pipeline-done" && mr.HeadPipeline != nil && mr.HeadPipeline.ID > 0 {
			remaining := time.Until(deadline)
			if remaining <= 0 {
				return mrTimeoutResult(mrIID, mode, start, lastMR, lastTransient), nil
			}
			pRes, pErr := c.WatchPipeline(ctx, project, mr.HeadPipeline.ID, true, interval, remaining)
			if pErr != nil {
				return WatchResult{}, pErr
			}
			pRes.Kind = "gitlab-mr"
			pRes.ElapsedSec = time.Since(start).Seconds()
			pRes.Summary = fmt.Sprintf("MR !%d: %s", mrIID, pRes.Summary)
			return pRes, nil
		}

		if timedOut, canceled := waitPollInterval(ctx, deadlineCtx, interval); canceled {
			return WatchResult{}, ctx.Err()
		} else if timedOut {
			return mrTimeoutResult(mrIID, mode, start, lastMR, lastTransient), nil
		}
	}
}

func mrTimeoutResult(mrIID int64, mode string, start time.Time, lastMR glMergeRequest, lastTransient string) WatchResult {
	summary := fmt.Sprintf("MR !%d timed out waiting for %s (last state: %s)", mrIID, mode, nonEmpty(lastMR.State, "unknown"))
	if lastTransient != "" {
		summary += fmt.Sprintf("; last transient error: %s", lastTransient)
	}
	return WatchResult{
		Status:     ResultTimeout,
		Kind:       "gitlab-mr",
		ElapsedSec: time.Since(start).Seconds(),
		Summary:    summary,
		Details:    marshalDetails(lastMR),
	}
}
