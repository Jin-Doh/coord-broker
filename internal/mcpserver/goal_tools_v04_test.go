package mcpserver

import (
	"context"
	"encoding/json"
	"io"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Jin-Doh/coord-broker/internal/store"
	"github.com/Jin-Doh/coord-broker/internal/traceknot"
)

func initTestRepoV04(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	run := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v (%s)", args, err, string(out))
		}
	}
	run("init", "-b", "main")
	run("config", "user.email", "test@example.com")
	run("config", "user.name", "Test User")
	if err := os.WriteFile(filepath.Join(dir, "main.go"), []byte("package main\nfunc main() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	run("add", "main.go")
	run("commit", "-m", "initial")
	return dir
}

func newTestServerV04(t *testing.T) (*server, *store.Store) {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "broker.db"))
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return &server{
		store:          st,
		logger:         log.New(io.Discard, "", 0),
		activeVerifies: make(map[string]bool),
	}, st
}

func TestGoalRecordEvidenceCallerAndAntiSpoof(t *testing.T) {
	ctx := context.Background()
	s, st := newTestServerV04(t)
	repo := initTestRepoV04(t)

	goal, err := traceknot.LockGoal(ctx, st, traceknot.GoalContract{
		SessionID:      "impl-conv-1",
		RepoRoot:       repo,
		Branch:         "main",
		Summary:        "Verify independent subagent MCP tool",
		Assurance:      traceknot.AssuranceRelease,
		AutoFinalAudit: true,
		Basis:          []traceknot.BasisItem{{ID: "B-1", Kind: "requirement", Origin: "explicit", Text: "main exists"}},
		Obligations: []traceknot.Obligation{
			{
				ID:              "OBL-CMD",
				BasisIDs:        []string{"B-1"},
				Summary:         "grep main",
				RiskLevel:       traceknot.RiskR2,
				Mandatory:       true,
				ExecKind:        traceknot.ExecKindCommand,
				MinIndependence: traceknot.IndSeparateContext,
				Executable:      "grep",
				Argv:            []string{"-q", "func main", "main.go"},
				RequireCleanWT:  true,
			},
		},
	})
	if err != nil {
		t.Fatalf("LockGoal: %v", err)
	}
	if _, err := traceknot.RunVerification(ctx, st, goal.GoalID, repo, traceknot.EvaluateRunOptions{}); err != nil {
		t.Fatalf("RunVerification: %v", err)
	}

	// Anti-spoof: when ANTIGRAVITY_CONVERSATION_ID is the implementing session, spoofing caller_session_id fails.
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "impl-conv-1")
	spoofRes := s.toolGoalRecordEvidence(ctx, goalRecordEvidenceArgs{
		GoalID:           goal.GoalID,
		CallerSessionID:  "fake-qa-sub",
		ObligationID:     traceknot.OblIDAutoAdversarialZTQA,
		WorktreePath:     repo,
		ProducerKind:     traceknot.ProducerExternal,
		ProducerIdentity: "redteam",
		Independence:     traceknot.IndIndependentProduce,
		ExecKind:         traceknot.ExecKindReview,
		ExecIdentity:     "zt-qa",
		ExitStatus:       traceknot.ExitPassed,
		Verdict:          traceknot.VerdictPass,
		Summary:          "spoof attempt",
	})
	if !spoofRes.IsError {
		t.Fatalf("expected spoof attempt to fail, got %+v", spoofRes)
	}

	// Env fallback: when ANTIGRAVITY_CONVERSATION_ID is a distinct verifier session, attestation succeeds and auto-reevaluates.
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "qa-sub-42")
	okRes := s.toolGoalRecordEvidence(ctx, goalRecordEvidenceArgs{
		GoalID:           goal.GoalID,
		ObligationID:     traceknot.OblIDAutoAdversarialZTQA,
		WorktreePath:     repo,
		ProducerKind:     traceknot.ProducerExternal,
		ProducerIdentity: "ux-zero-trust-redteam",
		Independence:     traceknot.IndIndependentProduce,
		ExecKind:         traceknot.ExecKindReview,
		ExecIdentity:     "zt-qa",
		ExitStatus:       traceknot.ExitPassed,
		Verdict:          traceknot.VerdictPass,
		Summary:          "Zero P0/P1 defects on final clean snapshot",
	})
	if okRes.IsError {
		t.Fatalf("expected independent subagent evidence accepted, got %+v", okRes)
	}
	updated, err := traceknot.GetGoalByID(ctx, st, goal.GoalID)
	if err != nil {
		t.Fatal(err)
	}
	if updated.LastVerdict != traceknot.VerdictPass {
		t.Fatalf("expected goal auto-reevaluated to PASS, got %s", updated.LastVerdict)
	}
}

func TestGoalAppBatchApproveTool(t *testing.T) {
	ctx := context.Background()
	s, st := newTestServerV04(t)
	repo := initTestRepoV04(t)

	// Verify app-only tool definition contract.
	defs := goalAppToolDefinitions()
	if len(defs) != 1 || defs[0].Name != "coord_app_approve_goal_batch" {
		t.Fatalf("unexpected goalAppToolDefinitions: %+v", defs)
	}
	if defs[0].InputSchema.AdditionalProperties {
		t.Fatalf("coord_app_approve_goal_batch must have additionalProperties=false")
	}
	if defs[0].Meta == nil || defs[0].Meta.UI == nil || len(defs[0].Meta.UI.Visibility) != 1 || defs[0].Meta.UI.Visibility[0] != "app" {
		t.Fatalf("coord_app_approve_goal_batch must be app-only, got %+v", defs[0].Meta)
	}

	goal, err := traceknot.LockGoal(ctx, st, traceknot.GoalContract{
		SessionID: "batch-sess",
		RepoRoot:  repo,
		Branch:    "main",
		Summary:   "Batch approve via app tool",
		Assurance: traceknot.AssuranceLocal,
		Basis:     []traceknot.BasisItem{{ID: "B-1", Kind: "requirement", Origin: "explicit", Text: "verify"}},
		Obligations: []traceknot.Obligation{
			{
				ID:              "OBL-CMD",
				BasisIDs:        []string{"B-1"},
				Summary:         "cmd",
				RiskLevel:       traceknot.RiskR2,
				Mandatory:       true,
				ExecKind:        traceknot.ExecKindCommand,
				MinIndependence: traceknot.IndSeparateContext,
				Executable:      "grep",
				Argv:            []string{"-q", "func main", "main.go"},
			},
			{
				ID:              "OBL-REV",
				BasisIDs:        []string{"B-1"},
				Summary:         "review",
				RiskLevel:       traceknot.RiskR3,
				Mandatory:       true,
				ExecKind:        traceknot.ExecKindReview,
				MinIndependence: traceknot.IndIndependentProduce,
			},
			{
				ID:              "OBL-APR",
				BasisIDs:        []string{"B-1"},
				Summary:         "approval",
				RiskLevel:       traceknot.RiskR3,
				Mandatory:       true,
				ExecKind:        traceknot.ExecKindApproval,
				MinIndependence: traceknot.IndExternalApproval,
			},
		},
	})
	if err != nil {
		t.Fatalf("LockGoal: %v", err)
	}
	run, err := traceknot.RunVerification(ctx, st, goal.GoalID, repo, traceknot.EvaluateRunOptions{})
	if err != nil {
		t.Fatalf("RunVerification: %v", err)
	}

	res := s.toolAppApproveGoalBatch(ctx, appApproveGoalBatchArgs{
		GoalID:               goal.GoalID,
		ExpectedSnapshotID:   run.SnapshotID,
		ExpectedContractHash: goal.ContractHash,
		Summary:              "Batch signed off in Control Room",
		RepoRoot:             repo,
	})
	if res.IsError {
		t.Fatalf("toolAppApproveGoalBatch failed: %+v", res)
	}
	raw, _ := json.Marshal(res.StructuredContent)
	if !strings.Contains(string(raw), `"last_verdict":"PASS"`) {
		t.Fatalf("expected refreshed board snapshot to show PASS, got %s", string(raw))
	}
}
