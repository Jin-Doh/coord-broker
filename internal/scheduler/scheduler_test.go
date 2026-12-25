package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/agclient"
	"github.com/Jin-Doh/coord-broker/internal/daemon"
	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

func openSchedulerStore(t *testing.T, dbPath string) *store.Store {
	t.Helper()
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	return st
}

func TestMultiplexerDeduplicationAndPredicates(t *testing.T) {
	mux := NewMultiplexer()

	shared := WatchKey{Kind: WatchGitLabPipeline, Target: "proj/123", Condition: "success"}
	allKinds := []WatchKey{
		shared,
		{Kind: WatchGitLabJob, Target: "456"},
		{Kind: WatchGitLabMR, Target: "789"},
		{Kind: WatchHTTPHealthz, Target: "http://127.0.0.1:8080/healthz"},
		{Kind: WatchSiblingSession, Target: "sess-b"},
		{Kind: WatchResourceLock, Target: "db:prod"},
		{Kind: WatchApprovalToken, Target: "tok-1"},
		{Kind: WatchTimer, Target: "t-10s"},
	}

	// Subscribe t1 (ANY on shared + job) and t2 (ALL on shared + approval).
	if _, err := mux.Subscribe("t1", Predicate{Mode: PredicateAny, Keys: allKinds[:2]}); err != nil {
		t.Fatalf("subscribe t1: %v", err)
	}
	if _, err := mux.Subscribe("t2", Predicate{Mode: PredicateAll, Keys: []WatchKey{shared, allKinds[6]}}); err != nil {
		t.Fatalf("subscribe t2: %v", err)
	}
	if mux.ActiveKeyCount() != 3 {
		t.Fatalf("expected 3 deduplicated keys, got %d", mux.ActiveKeyCount())
	}
	if mux.RefCount(shared) != 2 {
		t.Fatalf("expected refcount 2 on shared key, got %d", mux.RefCount(shared))
	}

	// PollOnce must poll each unique key exactly once!
	var mu sync.Mutex
	pollCounts := map[string]int{}
	ready, err := mux.PollOnce(context.Background(), func(_ context.Context, k WatchKey) (bool, json.RawMessage, error) {
		mu.Lock()
		pollCounts[k.String()]++
		mu.Unlock()
		if k.String() == shared.String() {
			return true, json.RawMessage(`{"status":"success"}`), nil
		}
		return false, nil, nil
	})
	if err != nil {
		t.Fatalf("PollOnce: %v", err)
	}
	if pollCounts[shared.String()] != 1 {
		t.Fatalf("expected shared key polled once, got %d", pollCounts[shared.String()])
	}
	if len(ready) != 1 || ready[0].TicketID != "t1" {
		t.Fatalf("expected only t1 satisfied (t2 needs ALL), got %+v", ready)
	}
	if mux.RefCount(shared) != 1 {
		t.Fatalf("expected refcount 1 after t1 unsubscribed, got %d", mux.RefCount(shared))
	}

	// Satisfying approval_token completes t2.
	ready2 := mux.Notify(allKinds[6], json.RawMessage(`{"approved":true}`))
	if len(ready2) != 1 || ready2[0].TicketID != "t2" {
		t.Fatalf("expected t2 satisfied, got %+v", ready2)
	}
	if mux.ActiveKeyCount() != 0 {
		t.Fatalf("expected 0 active keys after all satisfied, got %d", mux.ActiveKeyCount())
	}

	// Reject unsupported watch kind.
	if _, err := mux.Subscribe("t3", Predicate{Mode: PredicateAny, Keys: []WatchKey{{Kind: "bogus", Target: "x"}}}); err == nil {
		t.Fatalf("expected error on bogus watch kind")
	}
}

func TestYieldWaiterAckAndRehydrateIdempotency(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "broker.db")
	st := openSchedulerStore(t, dbPath)
	defer func() { _ = st.Close() }()

	// Mock LS that already has a successor conversation for ticket-dispatch.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == agclient.ServicePrefix+"ListConversations" {
			_ = json.NewEncoder(w).Encode(agclient.ListConversationsResponse{
				Conversations: []agclient.Conversation{
					{
						ID:       "succ-conv-99",
						Metadata: agclient.ConversationMetadata{Tags: []string{agclient.IdempotencyTag("idem-disp")}},
					},
				},
			})
			return
		}
		t.Errorf("unexpected RPC: %s", r.URL.Path)
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	reg := agclient.NewLSEndpointRegistry(agclient.Endpoint{Address: srv.URL, CSRFToken: "tok"}, nil)
	ag := agclient.NewClient(reg, srv.Client())
	bus := daemon.NewEventBus(16)
	sched := New(st, ag, NewMultiplexer(), bus)
	ctx := context.Background()

	// Yield with idempotency dedup & CAS fence_epoch.
	tk1, err := sched.YieldUntil(ctx, YieldRequest{
		SessionID:      "sess-1",
		RepoRoot:       "/repo",
		Predicate:      Predicate{Mode: PredicateAny, Keys: []WatchKey{{Kind: WatchTimer, Target: "t1"}}},
		IdempotencyKey: "idem-1",
	})
	if err != nil {
		t.Fatalf("YieldUntil 1: %v", err)
	}
	if tk1.FenceEpoch != 1 {
		t.Fatalf("expected fence_epoch 1, got %d", tk1.FenceEpoch)
	}
	// Duplicate idempotency_key returns same ticket.
	tkDup, err := sched.YieldUntil(ctx, YieldRequest{
		SessionID:      "sess-1",
		Predicate:      Predicate{Mode: PredicateAny, Keys: []WatchKey{{Kind: WatchTimer, Target: "t1"}}},
		IdempotencyKey: "idem-1",
	})
	if err != nil || tkDup.TicketID != tk1.TicketID {
		t.Fatalf("expected idempotent dedup, got %+v err=%v", tkDup, err)
	}
	// Wrong ExpectedFenceEpoch rejected with ErrFenceConflict.
	if _, err := sched.YieldUntil(ctx, YieldRequest{
		SessionID:          "sess-1",
		Predicate:          Predicate{Mode: PredicateAny, Keys: []WatchKey{{Kind: WatchTimer, Target: "t2"}}},
		ExpectedFenceEpoch: 99,
	}); !errors.Is(err, ErrFenceConflict) {
		t.Fatalf("expected ErrFenceConflict, got %v", err)
	}

	// Mode A AttachWaiter + Trigger + AckDelivered.
	if err := sched.AttachWaiter(ctx, tk1.TicketID, 4242); err != nil {
		t.Fatalf("AttachWaiter: %v", err)
	}
	satCh, unsub := bus.Subscribe(daemon.TopicTicketSatisfied)
	defer unsub()
	if err := sched.TriggerTicket(ctx, tk1.TicketID, json.RawMessage(`{"ok":true}`)); err != nil {
		t.Fatalf("TriggerTicket: %v", err)
	}
	select {
	case <-satCh:
	case <-time.After(time.Second):
		t.Fatalf("expected TicketSatisfied event")
	}
	if err := sched.AckDelivered(ctx, tk1.TicketID, WakeModeUDSTicket); err != nil {
		t.Fatalf("AckDelivered: %v", err)
	}
	got, err := sched.GetTicket(ctx, tk1.TicketID)
	if err != nil || got.State != StateWoken || got.WakeMode != WakeModeUDSTicket {
		t.Fatalf("unexpected acked ticket: %+v err=%v", got, err)
	}

	// Prepare a DISPATCHING ticket and an ARMED ticket, then Rehydrate on a brand new Scheduler.
	tkDisp, err := sched.YieldUntil(ctx, YieldRequest{
		SessionID:         "sess-2",
		Predicate:         Predicate{Mode: PredicateAny, Keys: []WatchKey{{Kind: WatchTimer, Target: "t-disp"}}},
		IdempotencyKey:    "idem-disp",
		AllowBatonRespawn: true,
	})
	if err != nil {
		t.Fatalf("YieldUntil disp: %v", err)
	}
	if err := sched.TriggerTicket(ctx, tkDisp.TicketID, json.RawMessage(`{}`)); err != nil {
		t.Fatalf("trigger disp: %v", err)
	}
	if err := sched.MarkDispatching(ctx, tkDisp.TicketID); err != nil {
		t.Fatalf("mark dispatching: %v", err)
	}

	tkArmed, err := sched.YieldUntil(ctx, YieldRequest{
		SessionID:      "sess-3",
		Predicate:      Predicate{Mode: PredicateAny, Keys: []WatchKey{{Kind: WatchGitLabJob, Target: "777"}}},
		IdempotencyKey: "idem-armed",
	})
	if err != nil {
		t.Fatalf("YieldUntil armed: %v", err)
	}

	restarted := New(st, ag, NewMultiplexer(), nil)
	rep, err := restarted.Rehydrate(ctx)
	if err != nil {
		t.Fatalf("Rehydrate: %v", err)
	}
	if rep.Adopted != 1 || rep.Rearmed != 1 {
		t.Fatalf("expected Adopted=1 Rearmed=1, got %+v", rep)
	}
	adopted, err := restarted.GetTicket(ctx, tkDisp.TicketID)
	if err != nil || adopted.State != StateRespawned || adopted.SuccessorSessionID != "succ-conv-99" {
		t.Fatalf("expected adopted successor succ-conv-99, got %+v err=%v", adopted, err)
	}
	if restarted.Mux().ActiveKeyCount() != 1 {
		t.Fatalf("expected 1 rearmed key in mux, got %d (ticket %s)", restarted.Mux().ActiveKeyCount(), tkArmed.TicketID)
	}
}

func TestModeBRescueAllFiveGatesAndExtractor(t *testing.T) {
	base := RescueInput{
		PrevRunState:          "RUN_STATE_IDLE",
		CurrRunState:          "RUN_STATE_IDLE",
		PrevUpdateTime:        "2026-12-22T01:00:00Z",
		CurrUpdateTime:        "2026-12-22T01:00:00Z",
		IsHumanWait:           false,
		HasUnfinishedEvidence: true,
		HostID:                "mac-1",
		LocalHostID:           "mac-1",
		HostActive:            true,
		OutOfHookFence:        true,
	}
	if d := EvaluateRescue(base); !d.ShouldRescue {
		t.Fatalf("expected rescue=true when all 5 gates pass, got %+v", d)
	}

	// Each gate failing individually must block rescue.
	cases := []struct {
		name   string
		mutate func(*RescueInput)
	}{
		{"different_update_time", func(r *RescueInput) { r.CurrUpdateTime = "2026-12-22T01:00:01Z" }},
		{"running_state", func(r *RescueInput) { r.CurrRunState = "RUN_STATE_RUNNING" }},
		{"human_wait", func(r *RescueInput) { r.IsHumanWait = true }},
		{"no_evidence", func(r *RescueInput) { r.HasUnfinishedEvidence = false }},
		{"remote_host", func(r *RescueInput) { r.HostID = "other-host" }},
		{"inactive_host", func(r *RescueInput) { r.HostActive = false }},
		{"no_out_of_hook_fence", func(r *RescueInput) { r.OutOfHookFence = false }},
	}
	for _, tc := range cases {
		in := base
		tc.mutate(&in)
		if d := EvaluateRescue(in); d.ShouldRescue {
			t.Fatalf("case %s: expected ShouldRescue=false", tc.name)
		}
	}

	now := time.Now().UTC()
	if pe := ExtractInferredPendingExternal("curl ...", 0, "Created pipeline #98765", now); pe == nil || pe.Kind != "gitlab-pipeline" || pe.Ref != "98765" {
		t.Fatalf("pipeline extraction failed: %+v", pe)
	}
	if pe := ExtractInferredPendingExternal("glab mr create", 0, "https://gitlab.example/group/proj/-/merge_requests/42", now); pe == nil || pe.Kind != "gitlab-mr" || pe.Ref != "42" {
		t.Fatalf("MR extraction failed: %+v", pe)
	}
	if pe := ExtractInferredPendingExternal("echo ok", 0, "hello world", now); pe != nil {
		t.Fatalf("expected nil for sync echo, got %+v", pe)
	}
	// Regression: read-only git/shell commands referencing a deploy/ directory MUST NOT infer a deploy wait.
	for _, roCmd := range []string{
		`wc -l core/internal/agent/engine.go && git status --short deploy/`,
		`ls -la sidecars/ 2>/dev/null || true; git grep -n "GITLAB_URL" core/ deploy/ 2>/dev/null || true`,
		`git -C /tmp/repo grep -n "foo" core/ deploy/`,
		`grep -E "^Host " ~/.ssh/config && cat deploy/README.md`,
		// Bug B1 regressions: read-only inspection & inline code/filter pipes MUST return nil.
		`coord-broker status --include-done | python3 -c 'import sys,json; data=json.load(sys.stdin); print("mr !24")'`,
		`rg "pipeline #12345"`,
		`fd migrations | sort | uniq`,
		`coord-broker goal status | jq '.goals[]'`,
		`coord-broker train status && coord-broker invariant list && coord-broker snapshot list && coord-broker mesh status`,
		`awk '{print $1}' notes.txt | cut -d: -f1 | tr 'a-z' 'A-Z'`,
		`sed 's/pipeline #12345/ok/g' notes.txt`,
		`diff -u a.txt b.txt`,
	} {
		if pe := ExtractInferredPendingExternal(roCmd, 0, "mr !24 pipeline #12345 job #99999", now); pe != nil {
			t.Fatalf("expected nil for read-only command %q, got %+v", roCmd, pe)
		}
	}
	// Non-read-only command with inline "mr !24" or "pipeline #12345" in cmdLine MUST NOT infer without URL/creation output or mutating glab CLI.
	if pe := ExtractInferredPendingExternal(`my-custom-tool --filter "mr !24" --tag "pipeline #12345"`, 0, "ok", now); pe != nil {
		t.Fatalf("expected nil when mr/pipeline text only appears in cmdLine, got %+v", pe)
	}
	// Explicit mutating glab CLI command with structured output still infers properly.
	if pe := ExtractInferredPendingExternal(`glab ci run -b feat/test`, 0, "Pipeline #54321 created", now); pe == nil || pe.Kind != "gitlab-pipeline" || pe.Ref != "54321" {
		t.Fatalf("expected gitlab-pipeline from glab ci run, got %+v", pe)
	}
	if pe := ExtractInferredPendingExternal("kubectl rollout status deploy/app-server", 0, "Waiting...", now); pe == nil || pe.Kind != "deploy" {
		t.Fatalf("expected deploy inference for kubectl rollout, got %+v", pe)
	}
}

func TestExtractInferredPendingExternalDeployFrictionAndRefSanitization(t *testing.T) {
	now := time.Now().UTC()

	// Synchronous completed deploys MUST NOT register pending_external(kind="deploy").
	syncCases := []struct {
		name   string
		cmd    string
		output string
	}{
		{
			name:   "ssh_systemctl_restart_empty_output",
			cmd:    `ssh prod-host 'sudo systemctl restart coord-broker'`,
			output: "",
		},
		{
			name:   "ssh_systemctl_restart_multiline_active_running",
			cmd:    "ssh prod-host '\n  systemctl restart app-server &&\n  systemctl status app-server --no-pager\n'",
			output: "● app-server.service - App Server\n   Active: active (running) since Fri 2026-12-25 12:00:00 UTC; 1s ago\n",
		},
		{
			name:   "ssh_systemctl_restart_done",
			cmd:    `ssh prod-host 'systemctl restart app-server && echo done'`,
			output: "done\n",
		},
		{
			name:   "ssh_systemctl_is_active",
			cmd:    `ssh prod-host 'systemctl restart app-server && systemctl is-active app-server'`,
			output: "active\n",
		},
		{
			name:   "ssh_quoted_ampersand_not_background",
			cmd:    `ssh prod-host 'echo "a & b" && systemctl restart app-server'`,
			output: "a & b\n",
		},
		{
			name:   "helm_upgrade_sync_completed",
			cmd:    `helm upgrade --install app ./charts/app`,
			output: "Release \"app\" has been upgraded. Happy Helming!\nSTATUS: deployed\n",
		},
		{
			name:   "helm_upgrade_empty_output",
			cmd:    `helm upgrade --install app ./charts/app`,
			output: "",
		},
		{
			name:   "terraform_apply_complete",
			cmd:    `terraform apply -auto-approve`,
			output: "Apply complete! Resources: 1 added, 0 changed, 0 destroyed.\n",
		},
		{
			name:   "kubectl_rollout_finished_after_waiting",
			cmd:    `kubectl rollout status deploy/app-server`,
			output: "Waiting for deployment \"app-server\" rollout to finish: 0 of 1 updated replicas are available...\ndeployment \"app-server\" successfully rolled out\n",
		},
		{
			name:   "deploy_script_completed",
			cmd:    `./deploy/rollout.sh --env staging`,
			output: "Starting rollout...\ncompleted\n",
		},
		{
			name:   "kubectl_rollout_restart_chained_with_completed_status",
			cmd:    `kubectl rollout restart deploy/api && kubectl rollout status deploy/api`,
			output: "deployment.apps/api restarted\nWaiting for deployment \"api\" rollout to finish: 0 of 1 updated replicas are available...\ndeployment \"api\" successfully rolled out\n",
		},
		{
			name:   "deploy_script_redirect_stdout_stderr_not_background",
			cmd:    `./deploy.sh &>/tmp/deploy.log`,
			output: "completed\n",
		},
	}
	for _, tc := range syncCases {
		if pe := ExtractInferredPendingExternal(tc.cmd, 0, tc.output, now); pe != nil {
			t.Fatalf("case %s: expected nil for sync deploy, got %+v", tc.name, pe)
		}
	}

	// Genuine async / backgrounded / waiting deploys MUST register pending_external(kind="deploy").
	asyncCases := []struct {
		name   string
		cmd    string
		output string
	}{
		{
			name:   "kubectl_rollout_waiting_ellipsis",
			cmd:    `kubectl rollout status deploy/app-server`,
			output: "Waiting...",
		},
		{
			name:   "kubectl_rollout_waiting_for",
			cmd:    `kubectl rollout status deploy/app-server`,
			output: `Waiting for deployment "app-server" rollout to finish: 0 of 1 updated replicas are available...`,
		},
		{
			name:   "kubectl_rollout_restart_async",
			cmd:    `kubectl rollout restart deploy/api`,
			output: "deployment.apps/api restarted\n",
		},
		{
			name:   "kubectl_rollout_restart_empty_output",
			cmd:    `kubectl rollout restart deploy/api`,
			output: "",
		},
		{
			name:   "kubectl_rollout_undo_async",
			cmd:    `kubectl rollout undo deployment/api`,
			output: "deployment.apps/api rolled back\n",
		},
		{
			name:   "deploy_script_in_progress",
			cmd:    `./deploy/release.sh --env prod`,
			output: "Deployment release-42 created\nstatus: running\n",
		},
		{
			name:   "deploy_script_queued",
			cmd:    `deploy/deploy-canary.sh`,
			output: "Release queued for canary cluster",
		},
		{
			name:   "deploy_script_job_started_background",
			cmd:    `scripts/deploy-worker.sh`,
			output: "Job started in background",
		},
		{
			name:   "nohup_deploy",
			cmd:    `nohup ./deploy/rollout.sh >/tmp/deploy.log 2>&1 &`,
			output: "",
		},
		{
			name:   "trailing_ampersand_deploy",
			cmd:    `./deploy/rollout.sh --env staging &`,
			output: "",
		},
		{
			name:   "mid_command_background_echo_pid",
			cmd:    `./deploy.sh & echo $!`,
			output: "42424\n",
		},
		{
			name:   "mid_command_background_with_2_to_1_and_echo_pid",
			cmd:    `./deploy.sh >/tmp/deploy.log 2>&1 & echo $!`,
			output: "42425\n",
		},
		{
			name:   "disown_background_deploy",
			cmd:    `./deploy.sh; disown`,
			output: "",
		},
		{
			name:   "chained_helm_completed_then_kubectl_waiting",
			cmd:    `helm upgrade a ./a && kubectl rollout status deploy/b`,
			output: "Release \"a\" has been upgraded. Happy Helming!\nSTATUS: deployed\nWaiting for deployment \"b\" rollout to finish: 0 of 1 updated replicas are available...\n",
		},
		{
			name:   "chained_helm_completed_then_kubectl_restart",
			cmd:    `helm upgrade a ./a && kubectl rollout restart deploy/b`,
			output: "Release \"a\" has been upgraded. Happy Helming!\nSTATUS: deployed\ndeployment.apps/b restarted\n",
		},
	}
	for _, tc := range asyncCases {
		pe := ExtractInferredPendingExternal(tc.cmd, 0, tc.output, now)
		if pe == nil || pe.Kind != "deploy" {
			t.Fatalf("case %s: expected pending deploy, got %+v", tc.name, pe)
		}
	}

	// Multiline bash deploy command ref MUST collapse whitespace/newlines and cap at 80 runes.
	multilineCmd := "nohup ./deploy/rollout.sh \\\n\t--env   production \\\n\t--service   very-long-service-name-for-testing-truncation \\\n\t--region ap-northeast-2 &\n"
	pe := ExtractInferredPendingExternal(multilineCmd, 0, "", now)
	if pe == nil || pe.Kind != "deploy" {
		t.Fatalf("expected pending deploy for multiline backgrounded command, got %+v", pe)
	}
	if len([]rune(pe.Ref)) > 80 {
		t.Fatalf("expected Ref capped at 80 runes, got %d (%q)", len([]rune(pe.Ref)), pe.Ref)
	}
	for _, bad := range []string{"\n", "\r", "\t", "  "} {
		if strings.Contains(pe.Ref, bad) {
			t.Fatalf("expected sanitized Ref without %q, got %q", bad, pe.Ref)
		}
	}

	// Direct multibyte UTF-8 rune cap check on sanitizePendingRef.
	korean := "배포   스크립트\n\t" + "가나다라마바사아자차카타파하가나다라마바사아자차카타파하가나다라마바사아자차카타파하가나다라마바사아자차카타파하가나다라마바사아자차카타파하가나다라마바사아자차카타파하"
	sanitized := sanitizePendingRef(korean)
	if len([]rune(sanitized)) != 80 {
		t.Fatalf("expected 80 runes for long UTF-8 input, got %d (%q)", len([]rune(sanitized)), sanitized)
	}
}

func TestDoomLoopFourMetricsAndEscalation(t *testing.T) {
	// 1. Repeat count -> Tier 1 warn, Tier 2 hard_loop, Tier 3 migrate_required.
	makeErrRepeats := func(n int) []model.ToolEvent {
		out := make([]model.ToolEvent, n)
		for i := range out {
			out[i] = model.ToolEvent{
				SessionID:        "s1",
				ToolName:         "run_command",
				CmdCanonicalHash: "cmd-test",
				ErrSigHash:       "err-nil-ptr",
				IsError:          true,
				WorktreeStatHash: "wt-same",
			}
		}
		return out
	}

	sig1, m1, ok := EvaluateDoomLoop("s1", makeErrRepeats(3))
	if !ok || sig1.Severity != "warn" || sig1.RecommendAction != "nudge" || m1.RRep != 3 {
		t.Fatalf("expected Tier 1 warn nudge, got sig=%+v m=%+v ok=%v", sig1, m1, ok)
	}
	sig2, _, ok := EvaluateDoomLoop("s1", makeErrRepeats(5))
	if !ok || sig2.Severity != "hard_loop" || sig2.RecommendAction != "deny_sig" {
		t.Fatalf("expected Tier 2 hard_loop deny_sig, got sig=%+v ok=%v", sig2, ok)
	}
	sig3, _, ok := EvaluateDoomLoop("s1", makeErrRepeats(7))
	if !ok || sig3.Severity != "migrate_required" || sig3.RecommendAction != "checkpoint_and_migrate" {
		t.Fatalf("expected Tier 3 migrate_required, got sig=%+v ok=%v", sig3, ok)
	}

	// 2. Edit oscillation cycle p=2 (A, B, A, B, A, B).
	osc := make([]model.ToolEvent, 6)
	for i := range osc {
		tHash := "fileA"
		if i%2 == 1 {
			tHash = "fileB"
		}
		osc[i] = model.ToolEvent{
			SessionID:        "s2",
			ToolName:         "edit_file",
			TargetHash:       tHash,
			WorktreeStatHash: tHash,
		}
	}
	sigOsc, mOsc, ok := EvaluateDoomLoop("s2", osc)
	if !ok || sigOsc.LoopKind != "edit_oscillation" || mOsc.OscPeriod != 2 || mOsc.COsc != 3 {
		t.Fatalf("expected edit_oscillation p=2 c=3, got sig=%+v m=%+v ok=%v", sigOsc, mOsc, ok)
	}

	// 3. Context rot S_rot -> migrate_required.
	rotEvents := make([]model.ToolEvent, 10)
	for i := range rotEvents {
		rotEvents[i] = model.ToolEvent{
			SessionID:        "s3",
			ToolName:         "run_command",
			CmdCanonicalHash: "c" + string(rune('a'+i)),
			ErrSigHash:       "e" + string(rune('a'+i)),
			IsError:          true,
			StepCount:        95,
			WorktreeStatHash: "unchanged",
		}
	}
	sigRot, mRot, ok := EvaluateDoomLoop("s3", rotEvents)
	if !ok || sigRot.LoopKind != "context_rot" || sigRot.Severity != "migrate_required" || mRot.SRot < 0.90 {
		t.Fatalf("expected context_rot migrate_required, got sig=%+v m=%+v ok=%v", sigRot, mRot, ok)
	}
}

func TestCanRemoteFailoverSelfFencing(t *testing.T) {
	grant := time.Date(2026, 12, 22, 0, 0, 0, 0, time.UTC)

	// Default disabled.
	if ok, reason := CanRemoteFailover(grant, grant.Add(time.Hour), DefaultLeaseTTL, DefaultClockSkew, DefaultSafetyMargin, DefaultGracePeriod, DefaultAllowRemoteFailover); ok || reason != "remote_failover_disabled" {
		t.Fatalf("expected disabled by default, got ok=%v reason=%s", ok, reason)
	}
	// Inside 310s non-overlap window.
	if ok, _ := CanRemoteFailover(grant, grant.Add(309*time.Second), DefaultLeaseTTL, DefaultClockSkew, DefaultSafetyMargin, DefaultGracePeriod, true); ok {
		t.Fatalf("must not allow failover inside 310s non-overlap window")
	}
	// Between 310s and 640s (grace+margin).
	if ok, reason := CanRemoteFailover(grant, grant.Add(350*time.Second), DefaultLeaseTTL, DefaultClockSkew, DefaultSafetyMargin, DefaultGracePeriod, true); ok || reason != "within_grace_margin_window" {
		t.Fatalf("expected blocked within grace/margin window, got ok=%v reason=%s", ok, reason)
	}
	// At/after 640s -> eligible.
	if ok, _ := CanRemoteFailover(grant, grant.Add(640*time.Second), DefaultLeaseTTL, DefaultClockSkew, DefaultSafetyMargin, DefaultGracePeriod, true); !ok {
		t.Fatalf("expected eligible after full fencing + margin + grace window")
	}
	// Verify SelfFenceDeadline strictly precedes RemoteFailoverEligibleAt.
	if !SelfFenceDeadline(grant, DefaultLeaseTTL, DefaultClockSkew, DefaultSafetyMargin).Before(grant.Add(DefaultLeaseTTL)) {
		t.Fatalf("SelfFenceDeadline must precede lease expiry")
	}
}

func TestFiveLayerPersistentCircuitBreaker(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "broker.db")
	st := openSchedulerStore(t, dbPath)
	cb := NewCircuitBreaker(st)
	ctx := context.Background()
	now := time.Date(2026, 12, 22, 1, 0, 0, 0, time.UTC)

	// Layer 1: MAX_LINEAGE_GENERATIONS=2.
	if err := cb.CheckAndRecordSpawn(ctx, SpawnCheckRequest{Generation: 2}, now); !errors.Is(err, ErrMaxGenerationExceeded) {
		t.Fatalf("expected ErrMaxGenerationExceeded, got %v", err)
	}

	// Layer 2: <= 3 in 15m.
	for i := 0; i < 3; i++ {
		if err := cb.CheckAndRecordSpawn(ctx, SpawnCheckRequest{Generation: 0, EstimatedTokens: 1000}, now.Add(time.Duration(i)*time.Minute)); err != nil {
			t.Fatalf("spawn %d unexpected err: %v", i, err)
		}
	}
	if err := cb.CheckAndRecordSpawn(ctx, SpawnCheckRequest{Generation: 0}, now.Add(4*time.Minute)); !errors.Is(err, ErrRateLimit15m) {
		t.Fatalf("expected ErrRateLimit15m, got %v", err)
	}

	// Re-open DB to prove persistence across restart!
	_ = st.Close()
	st2 := openSchedulerStore(t, dbPath)
	defer func() { _ = st2.Close() }()
	cb2 := NewCircuitBreaker(st2)

	// Still rate-limited inside 15m after restart.
	if err := cb2.CheckAndRecordSpawn(ctx, SpawnCheckRequest{Generation: 0}, now.Add(5*time.Minute)); !errors.Is(err, ErrRateLimit15m) {
		t.Fatalf("expected persisted ErrRateLimit15m after restart, got %v", err)
	}

	// Layer 3: <= 8 in 24h (advance past 15m windows).
	cur := now
	for i := 3; i < 8; i++ {
		if i%3 == 0 {
			cur = cur.Add(20 * time.Minute)
		} else {
			cur = cur.Add(time.Minute)
		}
		if err := cb2.CheckAndRecordSpawn(ctx, SpawnCheckRequest{Generation: 0}, cur); err != nil {
			t.Fatalf("spawn %d unexpected err: %v", i, err)
		}
	}
	cur = cur.Add(20 * time.Minute)
	if err := cb2.CheckAndRecordSpawn(ctx, SpawnCheckRequest{Generation: 0}, cur); !errors.Is(err, ErrRateLimit24h) {
		t.Fatalf("expected ErrRateLimit24h, got %v", err)
	}

	// Layer 4: ping-pong >= 3 -> WAKE_STORM_TRIPPED.
	if _, err := cb2.RecordPingPong(ctx, "a", "b", cur); err != nil {
		t.Fatalf("pingpong 1: %v", err)
	}
	if _, err := cb2.RecordPingPong(ctx, "b", "a", cur); err != nil {
		t.Fatalf("pingpong 2: %v", err)
	}
	if _, err := cb2.RecordPingPong(ctx, "a", "b", cur); !errors.Is(err, ErrWakeStormTripped) {
		t.Fatalf("expected ErrWakeStormTripped on 3rd ping-pong, got %v", err)
	}

	// Layer 5: auto_wake_est_tokens_24h >= 1,500,000 -> BUDGET_EXHAUSTED.
	if err := cb2.RecordTokens(ctx, MaxAutoWakeTokens24h, cur); !errors.Is(err, ErrBudgetExhausted) {
		t.Fatalf("expected ErrBudgetExhausted, got %v", err)
	}
}
