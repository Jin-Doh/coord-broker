package bridge

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/model"
)

func TestAuditOnlyUsesRepoBoundAgyNotErgo(t *testing.T) {
	st := openBridgeTestStore(t)
	repoDir := t.TempDir()
	// Resolve symlinks on macOS (/var -> /private/var) so pwd comparison is exact.
	if resolved, err := filepath.EvalSymlinks(repoDir); err == nil {
		repoDir = resolved
	}
	if out, err := exec.Command("git", "-C", repoDir, "init").CombinedOutput(); err != nil {
		t.Fatalf("git init failed: %v\n%s", err, string(out))
	}

	ergoCalledMarker := filepath.Join(t.TempDir(), "ergo-was-called")
	canaryErgo := filepath.Join(t.TempDir(), "canary-ergo.sh")
	if err := os.WriteFile(canaryErgo, []byte("#!/bin/sh\ntouch '"+ergoCalledMarker+"'\necho 'ergo must never run' >&2\nexit 99\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	captureFile := filepath.Join(t.TempDir(), "agy-capture.txt")
	mockAgy := filepath.Join(t.TempDir(), "mock-agy.sh")
	agyScript := `#!/bin/sh
if [ "$1" = "server" ] && [ "$2" = "status" ]; then
  echo "Status: running"
  exit 0
fi
{
  printf 'PWD=%s\n' "$(pwd)"
  printf 'COORD_SWARM_BOT=%s\n' "$COORD_SWARM_BOT"
  printf 'COORD_ROLE=%s\n' "$COORD_ROLE"
  printf 'SSH_AUTH_SOCK=%s\n' "$SSH_AUTH_SOCK"
  printf 'GITLAB_TOKEN=%s\n' "$GITLAB_TOKEN"
  printf 'ARGS=%s\n' "$*"
} > '` + captureFile + `'
echo '{"conversation_id":"conv-audit-99","status":"SUCCESS","response":"PASS: verified repo files at go.mod:1"}'
`
	if err := os.WriteFile(mockAgy, []byte(agyScript), 0o755); err != nil {
		t.Fatal(err)
	}

	t.Setenv("SSH_AUTH_SOCK", "/tmp/fake-ssh-agent.sock")
	t.Setenv("GITLAB_TOKEN", "dummy-gitlab-value-for-scrub-test")

	var (
		mu        sync.Mutex
		completed = map[string]completeHandoffRequest{}
	)
	payloadBytes, _ := json.Marshal(map[string]any{
		"mode":      "audit_only",
		"prompt":    "Audit auth middleware for tenant isolation",
		"repo_root": repoDir,
		"files":     []string{"internal/auth.go"},
	})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/mem-gw/handoffs":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"handoffs": []remoteHandoffJob{
					{
						TaintLevel: "trusted_master",
						HandoffJob: model.HandoffJob{
							ID:      "h-audit-real-1",
							Target:  "audit",
							Status:  "pending",
							Payload: payloadBytes,
						},
					},
				},
			})
		case strings.HasSuffix(r.URL.Path, "/claim"):
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "fencing_token": 11})
		case strings.HasSuffix(r.URL.Path, "/complete"):
			id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1/mem-gw/handoffs/"), "/complete")
			var req completeHandoffRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			mu.Lock()
			completed[id] = req
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	// 1. Without AgyBin configured, audit_only MUST NOT fall back to ErgoBin.
	brNoAgy := New(st, Config{MasterURL: srv.URL, ErgoBin: canaryErgo})
	n, err := brNoAgy.PollOnce(context.Background())
	if err == nil || n != 0 {
		t.Fatalf("expected retryable error and n=0 when AgyBin is missing, got n=%d err=%v", n, err)
	}
	if _, statErr := os.Stat(ergoCalledMarker); statErr == nil {
		t.Fatal("ErgoBin MUST NEVER be invoked when AgyBin is missing")
	}

	// 2. With AgyBin configured, audit_only invokes repo-bound headless agy (--mode plan, no --sandbox).
	br := New(st, Config{MasterURL: srv.URL, AgyBin: mockAgy, ErgoBin: canaryErgo})
	t.Cleanup(func() { br.ShutdownAndWait(2 * time.Second) })

	n, err = br.PollOnce(context.Background())
	if err != nil || n != 1 {
		t.Fatalf("PollOnce got n=%d err=%v", n, err)
	}
	if err := br.WaitExec(); err != nil {
		t.Fatalf("WaitExec: %v", err)
	}
	if _, statErr := os.Stat(ergoCalledMarker); statErr == nil {
		t.Fatal("ErgoBin MUST NEVER be invoked for audit_only")
	}

	capturedBytes, err := os.ReadFile(captureFile)
	if err != nil {
		t.Fatalf("read agy capture: %v", err)
	}
	captured := string(capturedBytes)
	for _, want := range []string{
		"PWD=" + repoDir,
		"COORD_SWARM_BOT=1",
		"COORD_ROLE=breaker",
		"SSH_AUTH_SOCK=\n",
		"GITLAB_TOKEN=\n",
		"--mode plan",
		"--output-format json",
		"Audit auth middleware for tenant isolation",
	} {
		if !strings.Contains(captured, want) {
			t.Fatalf("captured agy invocation missing %q:\n%s", want, captured)
		}
	}
	for _, forbidden := range []string{"--fast", "--sandbox", "--dangerously-skip-permissions"} {
		if strings.Contains(captured, forbidden) {
			t.Fatalf("audit_only agy invocation must not contain %q:\n%s", forbidden, captured)
		}
	}

	job, err := st.GetHandoffJob("h-audit-real-1")
	if err != nil || job.Status != "completed" {
		t.Fatalf("expected completed audit job, got %+v err=%v", job, err)
	}
	mu.Lock()
	req := completed["h-audit-real-1"]
	mu.Unlock()
	if req.Status != "completed" || !strings.Contains(req.Summary, "PASS: verified repo files") {
		t.Fatalf("unexpected complete callback: %+v", req)
	}
}

func TestBuildHeadlessAuditArgsContract(t *testing.T) {
	warm := buildHeadlessAuditArgs("inspect repo", true)
	for _, flag := range []string{"-p", "--output-format", "json", "--mode", "plan", "--effort", "medium"} {
		if !slices.Contains(warm, flag) {
			t.Fatalf("warm audit args missing %q: %v", flag, warm)
		}
	}
	for _, forbidden := range []string{"--sandbox", "--dangerously-skip-permissions", "--server", "--fast"} {
		if slices.Contains(warm, forbidden) {
			t.Fatalf("audit args must not include %q: %v", forbidden, warm)
		}
	}
}

func TestFailClosedCompletionGateRejectsInvalidAuditOutputs(t *testing.T) {
	cases := []struct {
		name   string
		stdout string
		want   string
	}{
		{
			name:   "empty_stdout",
			stdout: ``,
			want:   "empty",
		},
		{
			name:   "raw_ergo_wrapper_no_findings",
			stdout: `{"model":"amazon/ergo-1.0-ultrafast","status":"ok","response":""}`,
			want:   "empty",
		},
		{
			name:   "trivial_status_ok_wrapper",
			stdout: `{"status":"ok"}`,
			want:   "empty",
		},
		{
			name:   "korean_workspace_unmounted",
			stdout: `{"conversation_id":"c1","status":"SUCCESS","response":"현재 워크스페이스에 첨부 코드베이스가 마운트되어 있지 않습니다."}`,
			want:   "unmounted",
		},
		{
			name:   "korean_repo_not_mounted_short",
			stdout: `{"conversation_id":"c2","status":"SUCCESS","response":"저장소 마운트 안 됨: 파일을 읽을 수 없습니다."}`,
			want:   "unmounted",
		},
		{
			name:   "english_no_tools_or_repo",
			stdout: `{"conversation_id":"c3","status":"SUCCESS","response":"No codebase is mounted and tools are unavailable in this session."}`,
			want:   "unmounted",
		},
		{
			name:   "explicit_blocked_status",
			stdout: `{"conversation_id":"c4","status":"SUCCESS","response":"BLOCKED: repository root cannot be read"}`,
			want:   "BLOCKED",
		},
		{
			name:   "hallucinated_bash_json_tool_call",
			stdout: `{"conversation_id":"c5","status":"SUCCESS","response":"Checking repository:\n{\"name\":\"bash\",\"arguments\":{\"command\":\"git status\"}}"}`,
			want:   "hallucinated",
		},
		{
			name:   "hallucinated_xml_tool_call",
			stdout: `{"conversation_id":"c6","status":"SUCCESS","response":"<tool_call>{\"name\":\"read_file\",\"arguments\":{\"path\":\"go.mod\"}}</tool_call>"}`,
			want:   "hallucinated",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st := openBridgeTestStore(t)
			outFile := filepath.Join(t.TempDir(), "out.txt")
			if err := os.WriteFile(outFile, []byte(tc.stdout), 0o644); err != nil {
				t.Fatal(err)
			}
			mockAgy := filepath.Join(t.TempDir(), "mock-agy.sh")
			script := "#!/bin/sh\nif [ \"$1\" = \"server\" ]; then echo 'Status: running'; exit 0; fi\ncat '" + outFile + "'\n"
			if err := os.WriteFile(mockAgy, []byte(script), 0o755); err != nil {
				t.Fatal(err)
			}

			var (
				mu        sync.Mutex
				completed completeHandoffRequest
				gotCall   bool
			)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodGet && r.URL.Path == "/v1/mem-gw/handoffs":
					_ = json.NewEncoder(w).Encode(map[string]any{
						"handoffs": []remoteHandoffJob{
							{
								TaintLevel: "trusted_master",
								HandoffJob: model.HandoffJob{
									ID:      "h-bad-" + tc.name,
									Target:  "audit",
									Status:  "pending",
									Payload: json.RawMessage(`{"mode":"audit_only","prompt":"audit repo"}`),
								},
							},
						},
					})
				case strings.HasSuffix(r.URL.Path, "/claim"):
					_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "fencing_token": 5})
				case strings.HasSuffix(r.URL.Path, "/complete"):
					var req completeHandoffRequest
					_ = json.NewDecoder(r.Body).Decode(&req)
					mu.Lock()
					completed = req
					gotCall = true
					mu.Unlock()
					w.WriteHeader(http.StatusOK)
				default:
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()

			br := New(st, Config{MasterURL: srv.URL, AgyBin: mockAgy})
			t.Cleanup(func() { br.ShutdownAndWait(2 * time.Second) })

			if _, err := br.PollOnce(context.Background()); err != nil {
				t.Fatalf("PollOnce: %v", err)
			}
			if err := br.WaitExec(); err != nil {
				t.Fatalf("WaitExec: %v", err)
			}

			job, err := st.GetHandoffJob("h-bad-" + tc.name)
			if err != nil {
				t.Fatalf("GetHandoffJob: %v", err)
			}
			if job.Status != "failed" {
				t.Fatalf("case %s: expected local status=failed (NEVER completed), got %q result=%s", tc.name, job.Status, string(job.Result))
			}
			mu.Lock()
			defer mu.Unlock()
			if !gotCall || completed.Status != "failed" {
				t.Fatalf("case %s: expected remote /complete status=failed, got called=%v req=%+v", tc.name, gotCall, completed)
			}
			if !strings.Contains(strings.ToLower(completed.Summary), strings.ToLower(tc.want)) {
				t.Fatalf("case %s: expected actionable error containing %q, got %q", tc.name, tc.want, completed.Summary)
			}
		})
	}

	// Negative check: normal prose mentioning "blocked" in a real finding must NOT false-positive.
	validOut := `{"conversation_id":"c-ok","status":"SUCCESS","response":"PASS: SSRF guard blocked metadata IP 169.254.169.254 at core/ssrf.go:42."}`
	if err := validateAgyCLIOutput("audit_only", validOut); err != nil {
		t.Fatalf("expected valid audit finding to pass completion gate, got %v", err)
	}
}

func TestPatchAndMREnforcesCoordAutoBranchAndScrubbedEnv(t *testing.T) {
	// Initialize a real temporary git repo so isolated worktree creation runs.
	repoDir := t.TempDir()
	runGit := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", repoDir}, args...)...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
		}
	}
	runGit("init", "-b", "main")
	runGit("config", "user.email", "test@example.com")
	runGit("config", "user.name", "Test")
	if err := os.WriteFile(filepath.Join(repoDir, "README.md"), []byte("hello\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit("add", "README.md")
	runGit("commit", "-m", "init")

	t.Setenv("SSH_AUTH_SOCK", "/tmp/host-ssh.sock")
	t.Setenv("SSH_AGENT_PID", "99999")
	t.Setenv("GIT_SSH_COMMAND", "ssh -i /fake/key")
	t.Setenv("GITLAB_TOKEN", "dummy-gitlab-value-for-patch-test")
	t.Setenv("COORD_BRIDGE_TOKEN", "dummy-bridge-value-for-patch-test")

	// Even if someone passes SSH vars in ExtraEnvKeys, they must remain stripped.
	br := New(nil, Config{
		AllowHeadlessPatch: true,
		ExtraEnvKeys:       []string{"SSH_AUTH_SOCK", "SSH_AGENT_PID", "GIT_SSH_COMMAND"},
	})
	env := br.scrubbedEnvWithRole(os.Environ(), "maker")
	for _, kv := range env {
		k, _, _ := strings.Cut(kv, "=")
		switch k {
		case "SSH_AUTH_SOCK", "SSH_AGENT_PID", "GIT_SSH_COMMAND", "GITLAB_TOKEN", "COORD_BRIDGE_TOKEN":
			t.Fatalf("forbidden secret/SSH env var leaked into scrubbedEnv: %s", k)
		}
	}

	// Verify prompt explicitly mandates coord-auto/* non-force push and forbids main push.
	prompt := buildHeadlessPatchPromptWithPolicy(
		model.HandoffJob{ID: "h-branch-1", Target: "antigravity"},
		handoffPayload{Mode: "patch_and_mr", TaintLevel: "trusted_master", Prompt: "fix bug", RepoRoot: repoDir},
		9,
		"/tmp/wt-1",
		defaultCompleteTool,
		nil,
	)
	for _, want := range []string{"coord-auto/", "NEVER push directly to `main`", "non-force push", "COORD_ROLE=maker"} {
		if !strings.Contains(prompt, want) {
			t.Fatalf("patch prompt missing %q:\n%s", want, prompt)
		}
	}

	// Subtest 1: checking out non-coord-auto branch in isolated worktree fails closed.
	badBranchAgy := filepath.Join(t.TempDir(), "bad-branch-agy.sh")
	badScript := `#!/bin/sh
if [ "$1" = "server" ] && [ "$2" = "status" ]; then echo "Status: running"; exit 0; fi
git checkout -b feat/not-allowed >/dev/null 2>&1
echo '{"summary":"fixed","branch":"feat/not-allowed","mr_url":"https://gitlab.example/org/app/-/merge_requests/12","commit_sha":"abc123"}'
`
	if err := os.WriteFile(badBranchAgy, []byte(badScript), 0o755); err != nil {
		t.Fatal(err)
	}
	brBad := New(nil, Config{AgyBin: badBranchAgy, AllowHeadlessPatch: true})
	if _, _, _, _, err := brBad.runHeadlessPatchAndMR(context.Background(), model.HandoffJob{ID: "h-bad-br", Target: "antigravity"}, handoffPayload{
		Mode:     "patch_and_mr",
		Prompt:   "fix",
		RepoRoot: repoDir,
	}, 1); err == nil || !strings.Contains(err.Error(), "coord-auto/") {
		t.Fatalf("expected non-coord-auto branch rejected, got err=%v", err)
	}

	// Subtest 2: reporting branch="main" fails closed.
	mainBranchAgy := filepath.Join(t.TempDir(), "main-branch-agy.sh")
	mainScript := `#!/bin/sh
if [ "$1" = "server" ] && [ "$2" = "status" ]; then echo "Status: running"; exit 0; fi
echo '{"summary":"fixed","branch":"main","mr_url":"https://gitlab.example/org/app/-/merge_requests/13","commit_sha":"abc123"}'
`
	if err := os.WriteFile(mainBranchAgy, []byte(mainScript), 0o755); err != nil {
		t.Fatal(err)
	}
	brMain := New(nil, Config{AgyBin: mainBranchAgy, AllowHeadlessPatch: true})
	if _, _, _, _, err := brMain.runHeadlessPatchAndMR(context.Background(), model.HandoffJob{ID: "h-main-br", Target: "antigravity"}, handoffPayload{
		Mode:     "patch_and_mr",
		Prompt:   "fix",
		RepoRoot: repoDir,
	}, 2); err == nil || !strings.Contains(err.Error(), "main") {
		t.Fatalf("expected main branch rejected, got err=%v", err)
	}

	// Subtest 3: checking out coord-auto/* branch with scrubbed env succeeds.
	envCapture := filepath.Join(t.TempDir(), "patch-env.txt")
	goodBranchAgy := filepath.Join(t.TempDir(), "good-branch-agy.sh")
	goodScript := `#!/bin/sh
if [ "$1" = "server" ] && [ "$2" = "status" ]; then echo "Status: running"; exit 0; fi
printf 'SSH_AUTH_SOCK=%s\nGITLAB_TOKEN=%s\nCOORD_ROLE=%s\n' "$SSH_AUTH_SOCK" "$GITLAB_TOKEN" "$COORD_ROLE" > '` + envCapture + `'
git checkout -b coord-auto/fix-14 >/dev/null 2>&1
echo '{"summary":"fixed bug cleanly","branch":"coord-auto/fix-14","mr_url":"https://gitlab.example/org/app/-/merge_requests/14","commit_sha":"def456"}'
`
	if err := os.WriteFile(goodBranchAgy, []byte(goodScript), 0o755); err != nil {
		t.Fatal(err)
	}
	brGood := New(nil, Config{AgyBin: goodBranchAgy, AllowHeadlessPatch: true})
	_, summary, mrURL, sha, err := brGood.runHeadlessPatchAndMR(context.Background(), model.HandoffJob{ID: "h-good-br", Target: "antigravity"}, handoffPayload{
		Mode:     "patch_and_mr",
		Prompt:   "fix",
		RepoRoot: repoDir,
	}, 3)
	if err != nil {
		t.Fatalf("expected valid coord-auto/* patch to succeed, got err=%v", err)
	}
	if summary != "fixed bug cleanly" || mrURL != "https://gitlab.example/org/app/-/merge_requests/14" || sha != "def456" {
		t.Fatalf("unexpected good patch result: summary=%q mr=%q sha=%q", summary, mrURL, sha)
	}
	envOut, err := os.ReadFile(envCapture)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(envOut), "SSH_AUTH_SOCK=\n") || !strings.Contains(string(envOut), "GITLAB_TOKEN=\n") || !strings.Contains(string(envOut), "COORD_ROLE=maker\n") {
		t.Fatalf("unexpected patch subprocess env:\n%s", string(envOut))
	}

	// Subtest 4: custom payload.BranchPrefix override succeeds with custom prefix and rejects default prefix.
	customAgy := filepath.Join(t.TempDir(), "custom-branch-agy.sh")
	customScript := `#!/bin/sh
if [ "$1" = "server" ] && [ "$2" = "status" ]; then echo "Status: running"; exit 0; fi
git checkout -b team-auto/fix-15 >/dev/null 2>&1
echo '{"summary":"custom prefix ok","branch":"team-auto/fix-15","mr_url":"https://gitlab.example/org/app/-/merge_requests/15","commit_sha":"abc789"}'
`
	if err := os.WriteFile(customAgy, []byte(customScript), 0o755); err != nil {
		t.Fatal(err)
	}
	brCustom := New(nil, Config{AgyBin: customAgy, AllowHeadlessPatch: true})
	_, cSum, _, _, err := brCustom.runHeadlessPatchAndMR(context.Background(), model.HandoffJob{ID: "h-custom-br", Target: "antigravity"}, handoffPayload{
		Mode:         "patch_and_mr",
		Prompt:       "fix",
		RepoRoot:     repoDir,
		BranchPrefix: "team-auto/",
	}, 4)
	if err != nil || cSum != "custom prefix ok" {
		t.Fatalf("expected custom BranchPrefix team-auto/ to succeed, got summary=%q err=%v", cSum, err)
	}
	// Same script without custom payload.BranchPrefix must fail under default coord-auto/.
	if _, _, _, _, err := brCustom.runHeadlessPatchAndMR(context.Background(), model.HandoffJob{ID: "h-custom-br-fail", Target: "antigravity"}, handoffPayload{
		Mode:     "patch_and_mr",
		Prompt:   "fix",
		RepoRoot: repoDir,
	}, 5); err == nil {
		t.Fatal("expected team-auto/fix-15 rejected when default coord-auto/ is active")
	}
}

func TestExternalTaintMetadataBadgeAttached(t *testing.T) {
	st := openBridgeTestStore(t)
	promptCapture := filepath.Join(t.TempDir(), "prompt.txt")
	mockAgy := filepath.Join(t.TempDir(), "mock-agy.sh")
	script := "#!/bin/sh\nif [ \"$1\" = \"server\" ]; then echo 'Status: running'; exit 0; fi\nprintf '%s' \"$*\" > '" + promptCapture + "'\necho '{\"conversation_id\":\"c-ext\",\"status\":\"SUCCESS\",\"response\":\"Triaged upload timeout at core/upload.go:88\"}'\n"
	if err := os.WriteFile(mockAgy, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	var (
		mu        sync.Mutex
		completed = map[string]completeHandoffRequest{}
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/mem-gw/handoffs":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"handoffs": []remoteHandoffJob{
					{
						TaintLevel: "customer_user",
						HandoffJob: model.HandoffJob{
							ID:     "h-ext-badge-1",
							Target: "audit",
							Status: "pending",
							Payload: json.RawMessage(`{
								"mode": "audit_only",
								"spec": "Customer reported upload timeout",
								"trigger": "customer_feedback_handoff",
								"feedback_id": "fb-777"
							}`),
						},
					},
				},
			})
		case strings.HasSuffix(r.URL.Path, "/claim"):
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "fencing_token": 15})
		case strings.HasSuffix(r.URL.Path, "/complete"):
			id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1/mem-gw/handoffs/"), "/complete")
			var req completeHandoffRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			mu.Lock()
			completed[id] = req
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	br := New(st, Config{MasterURL: srv.URL, AgyBin: mockAgy})
	t.Cleanup(func() { br.ShutdownAndWait(2 * time.Second) })

	if _, err := br.PollOnce(context.Background()); err != nil {
		t.Fatalf("PollOnce: %v", err)
	}
	if err := br.WaitExec(); err != nil {
		t.Fatalf("WaitExec: %v", err)
	}

	wantBadge := "[external-taint: taint=customer_user trigger=customer_feedback_handoff feedback_id=fb-777]"
	promptBytes, err := os.ReadFile(promptCapture)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(promptBytes), wantBadge) {
		t.Fatalf("expected prompt to include badge %q, got:\n%s", wantBadge, string(promptBytes))
	}

	mu.Lock()
	req := completed["h-ext-badge-1"]
	mu.Unlock()
	if req.Status != "completed" || !strings.HasPrefix(req.Summary, wantBadge) {
		t.Fatalf("expected complete summary prefixed with %q, got %+v", wantBadge, req)
	}

	job, err := st.GetHandoffJob("h-ext-badge-1")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(job.Result), wantBadge) {
		t.Fatalf("expected persisted Result to include taint_badge %q, got %s", wantBadge, string(job.Result))
	}

	// Internal trusted_master handoff without external trigger must NOT attach an external taint badge.
	if b := externalTaintBadge("trusted_master", handoffPayload{Trigger: "ci_failure"}); b != "" {
		t.Fatalf("expected no external taint badge for trusted_master ci_failure, got %q", b)
	}
}

func TestPatchAndMRAllowsExternalTaintWithBadgeAndPhysicalBoundaries(t *testing.T) {
	st := openBridgeTestStore(t)
	repoDir := t.TempDir()
	runGit := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", repoDir}, args...)...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
		}
	}
	runGit("init", "-b", "main")
	runGit("config", "user.email", "test@example.com")
	runGit("config", "user.name", "Test")
	if err := os.WriteFile(filepath.Join(repoDir, "README.md"), []byte("hello\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit("add", "README.md")
	runGit("commit", "-m", "init")

	t.Setenv("SSH_AUTH_SOCK", "/tmp/host-ssh-ext.sock")
	t.Setenv("GIT_SSH_COMMAND", "ssh -i /fake/ext-key")
	t.Setenv("GLAB_TOKEN", "dummy-glab-secret")
	t.Setenv("GH_TOKEN", "dummy-gh-secret")

	captureFile := filepath.Join(t.TempDir(), "ext-patch-capture.txt")
	mockAgy := filepath.Join(t.TempDir(), "mock-ext-patch-agy.sh")
	script := `#!/bin/sh
if [ "$1" = "server" ] && [ "$2" = "status" ]; then echo "Status: running"; exit 0; fi
{
  printf 'SSH_AUTH_SOCK=%s\n' "$SSH_AUTH_SOCK"
  printf 'GIT_SSH_COMMAND=%s\n' "$GIT_SSH_COMMAND"
  printf 'GLAB_TOKEN=%s\n' "$GLAB_TOKEN"
  printf 'GH_TOKEN=%s\n' "$GH_TOKEN"
  printf 'GIT_CONFIG_NOSYSTEM=%s\n' "$GIT_CONFIG_NOSYSTEM"
  printf 'GIT_TERMINAL_PROMPT=%s\n' "$GIT_TERMINAL_PROMPT"
  printf 'GIT_CONFIG_GLOBAL=%s\n' "$GIT_CONFIG_GLOBAL"
  printf 'COORD_ROLE=%s\n' "$COORD_ROLE"
  printf 'ARGS=%s\n' "$*"
} > '` + captureFile + `'
git checkout -b coord-auto/cs-fix-88 >/dev/null 2>&1
echo '{"summary":"fixed customer upload timeout","branch":"coord-auto/cs-fix-88","mr_url":"https://gitlab.example/org/app/-/merge_requests/88","commit_sha":"cafe88"}'
`
	if err := os.WriteFile(mockAgy, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	var (
		mu        sync.Mutex
		completed = map[string]completeHandoffRequest{}
	)
	payloadBytes, _ := json.Marshal(map[string]any{
		"mode":          "patch_and_mr",
		"taint_level":   "untrusted_external",
		"origin":        "customer_feedback",
		"branch_prefix": "coord-auto/",
		"trigger":       "customer_feedback_handoff",
		"feedback_id":   "fb-88",
		"repo_root":     repoDir,
		"prompt":        "Fix upload timeout reported by customer",
	})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/mem-gw/handoffs":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"handoffs": []remoteHandoffJob{
					{
						TaintLevel: "untrusted_external",
						HandoffJob: model.HandoffJob{
							ID:      "h-ext-patch-88",
							Target:  "antigravity",
							Status:  "pending",
							Payload: payloadBytes,
						},
					},
				},
			})
		case strings.HasSuffix(r.URL.Path, "/claim"):
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "fencing_token": 21})
		case strings.HasSuffix(r.URL.Path, "/complete"):
			id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1/mem-gw/handoffs/"), "/complete")
			var req completeHandoffRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			mu.Lock()
			completed[id] = req
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	br := New(st, Config{
		MasterURL:          srv.URL,
		AgyBin:             mockAgy,
		AllowHeadlessPatch: true,
		ExtraEnvKeys:       []string{"GLAB_TOKEN", "GH_TOKEN"},
	})
	t.Cleanup(func() { br.ShutdownAndWait(2 * time.Second) })

	n, err := br.PollOnce(context.Background())
	if err != nil || n != 1 {
		t.Fatalf("PollOnce got n=%d err=%v", n, err)
	}
	if err := br.WaitExec(); err != nil {
		t.Fatalf("WaitExec: %v", err)
	}

	wantBadge := "[external-taint: taint=untrusted_external origin=customer_feedback trigger=customer_feedback_handoff feedback_id=fb-88]"
	capturedBytes, err := os.ReadFile(captureFile)
	if err != nil {
		t.Fatalf("read capture: %v", err)
	}
	captured := string(capturedBytes)
	for _, want := range []string{
		"SSH_AUTH_SOCK=\n",
		"GIT_SSH_COMMAND=\n",
		"GLAB_TOKEN=\n",
		"GH_TOKEN=\n",
		"GIT_CONFIG_NOSYSTEM=1\n",
		"GIT_TERMINAL_PROMPT=0\n",
		"GIT_CONFIG_GLOBAL=/dev/null\n",
		"COORD_ROLE=maker\n",
		"--mode auto",
		wantBadge,
		"coord-auto/",
	} {
		if !strings.Contains(captured, want) {
			t.Fatalf("patch_and_mr external-taint run missing %q:\n%s", want, captured)
		}
	}

	// Verify explicit GIT_CONFIG_GLOBAL override is preserved when allowlisted via ExtraEnvKeys.
	brOverride := New(nil, Config{ExtraEnvKeys: []string{"GIT_CONFIG_GLOBAL"}})
	envOver := brOverride.scrubbedEnvForPatch([]string{"PATH=/usr/bin", "GIT_CONFIG_GLOBAL=/tmp/sandbox.gitconfig", "GLAB_TOKEN=secret"}, "maker", true)
	envOverMap := map[string]string{}
	for _, kv := range envOver {
		k, v, _ := strings.Cut(kv, "=")
		envOverMap[k] = v
	}
	if envOverMap["GIT_CONFIG_GLOBAL"] != "/tmp/sandbox.gitconfig" || envOverMap["GIT_CONFIG_NOSYSTEM"] != "1" || envOverMap["GIT_TERMINAL_PROMPT"] != "0" {
		t.Fatalf("unexpected git env override behavior: %v", envOverMap)
	}
	if _, leaked := envOverMap["GLAB_TOKEN"]; leaked {
		t.Fatalf("GLAB_TOKEN must be stripped on external taint: %v", envOverMap)
	}

	mu.Lock()
	req := completed["h-ext-patch-88"]
	mu.Unlock()
	if req.Status != "completed" || req.MRURL != "https://gitlab.example/org/app/-/merge_requests/88" || !strings.HasPrefix(req.Summary, wantBadge) {
		t.Fatalf("unexpected complete callback for external-taint patch_and_mr: %+v", req)
	}

	job, err := st.GetHandoffJob("h-ext-patch-88")
	if err != nil || job.Status != "completed" || !strings.Contains(string(job.Result), wantBadge) {
		t.Fatalf("expected completed job with external taint badge in Result, got %+v result=%s err=%v", job, string(job.Result), err)
	}
}
