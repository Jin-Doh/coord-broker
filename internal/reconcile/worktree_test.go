package reconcile

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

func mustGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	cmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=Test",
		"GIT_AUTHOR_EMAIL=test@example.com",
		"GIT_COMMITTER_NAME=Test",
		"GIT_COMMITTER_EMAIL=test@example.com",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v in %s failed: %v\n%s", args, dir, err, out)
	}
	return string(out)
}

func writeFile(t *testing.T, p, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", p, err)
	}
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", p, err)
	}
}

func evalPath(t *testing.T, p string) string {
	t.Helper()
	r, err := filepath.EvalSymlinks(p)
	if err != nil {
		t.Fatalf("EvalSymlinks(%q): %v", p, err)
	}
	return filepath.Clean(r)
}

func TestResolveGitInfoAndInspectRepo(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	// Non-git dir returns ok=false.
	nonGit := filepath.Join(tmp, "not-a-repo")
	if err := os.MkdirAll(nonGit, 0o755); err != nil {
		t.Fatal(err)
	}
	if _, _, _, _, _, ok := ResolveGitInfo(ctx, nonGit); ok {
		t.Fatalf("expected ok=false for non-git dir")
	}

	// Create bare origin repo and main clone.
	bareDir := filepath.Join(tmp, "origin.git")
	if err := os.MkdirAll(bareDir, 0o755); err != nil {
		t.Fatal(err)
	}
	mustGit(t, bareDir, "init", "--bare", "-b", "main")

	mainDir := filepath.Join(tmp, "repo")
	mustGit(t, tmp, "clone", bareDir, mainDir)
	mustGit(t, mainDir, "checkout", "-b", "main")
	writeFile(t, filepath.Join(mainDir, "README.md"), "init\n")
	writeFile(t, filepath.Join(mainDir, "pkg", "a.go"), "package pkg\n")
	mustGit(t, mainDir, "add", ".")
	mustGit(t, mainDir, "commit", "-m", "initial")
	mustGit(t, mainDir, "push", "-u", "origin", "main")

	// Create two sibling worktrees branched from initial commit.
	wt1 := filepath.Join(tmp, "wt-1")
	wt2 := filepath.Join(tmp, "wt-2")
	mustGit(t, mainDir, "worktree", "add", "-b", "feat/one", wt1, "main")
	mustGit(t, mainDir, "worktree", "add", "-b", "feat/two", wt2, "main")

	// Advance origin/main by 2 commits via a separate pusher clone and fetch into mainDir.
	pusher := filepath.Join(tmp, "pusher")
	mustGit(t, tmp, "clone", bareDir, pusher)
	writeFile(t, filepath.Join(pusher, "README.md"), "c1\n")
	mustGit(t, pusher, "add", ".")
	mustGit(t, pusher, "commit", "-m", "main commit 1")
	writeFile(t, filepath.Join(pusher, "README.md"), "c2\n")
	mustGit(t, pusher, "add", ".")
	mustGit(t, pusher, "commit", "-m", "main commit 2")
	mustGit(t, pusher, "push", "origin", "main")
	mustGit(t, mainDir, "fetch", "origin")

	canonMain := evalPath(t, mainDir)
	canonWT1 := evalPath(t, wt1)
	canonWT2 := evalPath(t, wt2)

	// Verify ResolveGitInfo resolves identical repoRoot for main, wt1, wt2.
	for _, tc := range []struct {
		dir    string
		wantWT string
		branch string
	}{
		{mainDir, canonMain, "main"},
		{wt1, canonWT1, "feat/one"},
		{wt2, canonWT2, "feat/two"},
	} {
		repoRoot, wtPath, branch, headSHA, behind, ok := ResolveGitInfo(ctx, tc.dir)
		if !ok {
			t.Fatalf("ResolveGitInfo(%s) ok=false", tc.dir)
		}
		if repoRoot != canonMain {
			t.Fatalf("ResolveGitInfo(%s) repoRoot=%q, want %q", tc.dir, repoRoot, canonMain)
		}
		if wtPath != tc.wantWT {
			t.Fatalf("ResolveGitInfo(%s) wtPath=%q, want %q", tc.dir, wtPath, tc.wantWT)
		}
		if branch != tc.branch {
			t.Fatalf("ResolveGitInfo(%s) branch=%q, want %q", tc.dir, branch, tc.branch)
		}
		if headSHA == "" {
			t.Fatalf("ResolveGitInfo(%s) empty headSHA", tc.dir)
		}
		if behind != 2 {
			t.Fatalf("ResolveGitInfo(%s) behindMain=%d, want 2", tc.dir, behind)
		}
	}

	// Make changes in wt1: one committed branch diff (claimed), one dirty untracked file (unclaimed).
	writeFile(t, filepath.Join(wt1, "internal", "store", "x.go"), "package store\n")
	mustGit(t, wt1, "add", ".")
	mustGit(t, wt1, "commit", "-m", "wt1 change")
	writeFile(t, filepath.Join(wt1, "unclaimed.txt"), "oops\n")
	writeFile(t, filepath.Join(wt1, "pkg", "a.go"), "package pkg // dirty\n")

	// Register sessions in SQLite store (using symlink path for wt1 to test canonical matching).
	st, err := store.Open(filepath.Join(tmp, "broker.db"))
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	_, err = st.UpsertSession(model.SessionRecord{
		SessionID:        "sess-1",
		RepoRoot:         mainDir,
		WorktreePath:     wt1,
		Branch:           "feat/one",
		Status:           model.StatusImplementing,
		ClaimedPaths:     []string{"internal/store/"},
		ClaimedResources: []string{"port:8080", "pg:schema"},
	})
	if err != nil {
		t.Fatalf("UpsertSession(1): %v", err)
	}
	_, err = st.UpsertSession(model.SessionRecord{
		SessionID:        "sess-2",
		RepoRoot:         canonMain,
		WorktreePath:     canonWT2,
		Branch:           "feat/two",
		Status:           model.StatusImplementing,
		ClaimedPaths:     []string{"internal/store/x.go"},
		ClaimedResources: []string{"pg:schema"},
	})
	if err != nil {
		t.Fatalf("UpsertSession(2): %v", err)
	}
	_, err = st.UpsertSession(model.SessionRecord{
		SessionID:        "sess-done",
		RepoRoot:         canonMain,
		WorktreePath:     canonWT2,
		Branch:           "feat/done",
		Status:           model.StatusDone,
		ClaimedPaths:     []string{"internal/store/"},
		ClaimedResources: []string{"port:8080"},
	})
	if err != nil {
		t.Fatalf("UpsertSession(done): %v", err)
	}

	reconciled, snapshots, err := InspectRepo(ctx, st, mainDir, false)
	if err != nil {
		t.Fatalf("InspectRepo: %v", err)
	}
	if len(snapshots) != 3 {
		t.Fatalf("snapshots len = %d, want 3 (main + wt1 + wt2)", len(snapshots))
	}
	if len(reconciled) != 2 {
		t.Fatalf("reconciled len = %d, want 2 (excluding done)", len(reconciled))
	}

	byID := map[string]model.ReconciledSession{}
	for _, rs := range reconciled {
		byID[rs.Session.SessionID] = rs
	}

	r1 := byID["sess-1"]
	if r1.Worktree == nil || r1.Worktree.BehindMain != 2 {
		t.Fatalf("sess-1 worktree = %+v, want behind_main=2", r1.Worktree)
	}
	wantUnclaimed := []string{"pkg/a.go", "unclaimed.txt"}
	if !reflect.DeepEqual(r1.UnclaimedFiles, wantUnclaimed) {
		t.Fatalf("sess-1 unclaimed = %v, want %v", r1.UnclaimedFiles, wantUnclaimed)
	}
	if len(r1.Conflicts) != 1 || r1.Conflicts[0].OtherSessionID != "sess-2" {
		t.Fatalf("sess-1 conflicts = %+v, want 1 conflict with sess-2", r1.Conflicts)
	}
	if !reflect.DeepEqual(r1.Conflicts[0].OverlapPaths, []string{"internal/store/x.go"}) {
		t.Fatalf("sess-1 overlap paths = %v, want [internal/store/x.go]", r1.Conflicts[0].OverlapPaths)
	}
	if !reflect.DeepEqual(r1.Conflicts[0].OverlapResources, []string{"pg:schema"}) {
		t.Fatalf("sess-1 overlap resources = %v, want [pg:schema]", r1.Conflicts[0].OverlapResources)
	}

	r2 := byID["sess-2"]
	if len(r2.Conflicts) != 1 || r2.Conflicts[0].OtherSessionID != "sess-1" {
		t.Fatalf("sess-2 conflicts = %+v, want 1 conflict with sess-1", r2.Conflicts)
	}

	// includeDone=true includes sess-done, without inventing conflicts against done session.
	withDone, _, err := InspectRepo(ctx, st, mainDir, true)
	if err != nil {
		t.Fatalf("InspectRepo(includeDone=true): %v", err)
	}
	if len(withDone) != 3 {
		t.Fatalf("withDone len = %d, want 3", len(withDone))
	}
	for _, rs := range withDone {
		if rs.Session.SessionID == "sess-done" && len(rs.Conflicts) != 0 {
			t.Fatalf("done session should not report conflicts, got %+v", rs.Conflicts)
		}
	}

	// Passing a linked worktree path must canonicalize to the shared main repoRoot.
	fromLinked, _, err := InspectRepo(ctx, st, wt1, false)
	if err != nil {
		t.Fatalf("InspectRepo(linked worktree): %v", err)
	}
	if len(fromLinked) != 2 {
		t.Fatalf("InspectRepo(linked worktree) len = %d, want 2", len(fromLinked))
	}

	// Two sessions in different worktrees touching the same file WITHOUT claiming it must still conflict.
	writeFile(t, filepath.Join(wt2, "pkg", "a.go"), "package pkg // wt2 dirty\n")
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:    "sess-u1",
		RepoRoot:     canonMain,
		WorktreePath: canonWT1,
		Branch:       "feat/one",
		Status:       model.StatusAnalyzing,
	}); err != nil {
		t.Fatalf("UpsertSession(u1): %v", err)
	}
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:    "sess-u2",
		RepoRoot:     canonMain,
		WorktreePath: canonWT2,
		Branch:       "feat/two",
		Status:       model.StatusAnalyzing,
	}); err != nil {
		t.Fatalf("UpsertSession(u2): %v", err)
	}
	unclaimedCheck, _, err := InspectRepo(ctx, st, wt2, false)
	if err != nil {
		t.Fatalf("InspectRepo(unclaimed conflict): %v", err)
	}
	foundUnclaimedOverlap := false
	for _, rs := range unclaimedCheck {
		if rs.Session.SessionID == "sess-u1" {
			for _, c := range rs.Conflicts {
				if c.OtherSessionID == "sess-u2" {
					for _, p := range c.OverlapPaths {
						if p == "pkg/a.go" {
							foundUnclaimedOverlap = true
						}
					}
				}
			}
		}
	}
	if !foundUnclaimedOverlap {
		t.Fatalf("expected unclaimed cross-worktree conflict on pkg/a.go between sess-u1 and sess-u2")
	}
}

func TestResolveGitInfoWithoutOriginMain(t *testing.T) {
	ctx := context.Background()
	repo := filepath.Join(t.TempDir(), "local-only")
	if err := os.MkdirAll(repo, 0o755); err != nil {
		t.Fatal(err)
	}
	mustGit(t, repo, "init", "-b", "main")
	writeFile(t, filepath.Join(repo, "hello.txt"), "hi\n")
	mustGit(t, repo, "add", ".")
	mustGit(t, repo, "commit", "-m", "only")

	repoRoot, wtPath, branch, headSHA, behind, ok := ResolveGitInfo(ctx, repo)
	if !ok {
		t.Fatalf("expected ok=true")
	}
	canon := evalPath(t, repo)
	if repoRoot != canon || wtPath != canon || branch != "main" || headSHA == "" || behind != 0 {
		t.Fatalf("unexpected info: root=%q wt=%q branch=%q sha=%q behind=%d", repoRoot, wtPath, branch, headSHA, behind)
	}

	st, err := store.Open(filepath.Join(t.TempDir(), "broker.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	_, snaps, err := InspectRepo(ctx, st, repo, false)
	if err != nil {
		t.Fatalf("InspectRepo: %v", err)
	}
	if len(snaps) != 1 || snaps[0].BehindMain != 0 || len(snaps[0].BranchDiffFiles) != 0 {
		t.Fatalf("unexpected snaps: %+v", snaps)
	}
}

func countGitObjects(t *testing.T, objDir string) int {
	t.Helper()
	entries, err := os.ReadDir(objDir)
	if err != nil {
		t.Fatalf("readdir %s: %v", objDir, err)
	}
	total := 0
	for _, e := range entries {
		if !e.IsDir() || len(e.Name()) != 2 {
			continue
		}
		sub, err := os.ReadDir(filepath.Join(objDir, e.Name()))
		if err != nil {
			continue
		}
		total += len(sub)
	}
	return total
}

func TestMergeProbeZeroPollutionAndSeverity(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	mainDir := filepath.Join(tmp, "main")
	wtA := filepath.Join(tmp, "wt-a")
	wtB := filepath.Join(tmp, "wt-b")
	if err := os.MkdirAll(mainDir, 0o755); err != nil {
		t.Fatal(err)
	}
	mustGit(t, mainDir, "init", "-b", "main")
	baseContent := "l1\nl2\nl3\nl4\nl5\nl6\nl7\nl8\nl9\nl10\n"
	writeFile(t, filepath.Join(mainDir, "shared.txt"), baseContent)
	mustGit(t, mainDir, "add", ".")
	mustGit(t, mainDir, "commit", "-m", "init")
	mustGit(t, mainDir, "worktree", "add", "-b", "fa", wtA)
	mustGit(t, mainDir, "worktree", "add", "-b", "fb", wtB)

	canonMain := evalPath(t, mainDir)
	canonA := evalPath(t, wtA)
	canonB := evalPath(t, wtB)

	st, err := store.Open(filepath.Join(tmp, "probe.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:    "pa",
		RepoRoot:     canonMain,
		WorktreePath: canonA,
		Branch:       "fa",
		Status:       model.StatusImplementing,
		ClaimedPaths: []string{"shared.txt"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:    "pb",
		RepoRoot:     canonMain,
		WorktreePath: canonB,
		Branch:       "fb",
		Status:       model.StatusImplementing,
		ClaimedPaths: []string{"shared.txt"},
	}); err != nil {
		t.Fatal(err)
	}

	objDir := filepath.Join(mainDir, ".git", "objects")
	beforeObjs := countGitObjects(t, objDir)

	// Case 1: Dirty overlapping edits on line 5 -> merge_conflict, zero object pollution.
	writeFile(t, filepath.Join(wtA, "shared.txt"), "l1\nl2\nl3\nl4\nl5-A\nl6\nl7\nl8\nl9\nl10\n")
	writeFile(t, filepath.Join(wtB, "shared.txt"), "l1\nl2\nl3\nl4\nl5-B\nl6\nl7\nl8\nl9\nl10\n")

	resConflict, _, err := InspectRepo(ctx, st, canonMain, false)
	if err != nil {
		t.Fatalf("InspectRepo conflict: %v", err)
	}
	afterObjs1 := countGitObjects(t, objDir)
	if afterObjs1 != beforeObjs {
		t.Fatalf("real .git/objects mutated during conflict probe: before=%d after=%d", beforeObjs, afterObjs1)
	}
	var gotConf *model.ConflictInfo
	for _, rs := range resConflict {
		if rs.Session.SessionID == "pa" && len(rs.Conflicts) == 1 {
			c := rs.Conflicts[0]
			gotConf = &c
		}
	}
	if gotConf == nil || gotConf.Severity != model.ConflictSeverityMerge || !reflect.DeepEqual(gotConf.MergeConflictFiles, []string{"shared.txt"}) {
		t.Fatalf("expected merge_conflict on shared.txt, got %+v", gotConf)
	}

	// Case 2: Dirty non-overlapping edits on line 2 vs line 9 -> clean_merge, zero object pollution.
	writeFile(t, filepath.Join(wtA, "shared.txt"), "l1\nl2-A\nl3\nl4\nl5\nl6\nl7\nl8\nl9\nl10\n")
	writeFile(t, filepath.Join(wtB, "shared.txt"), "l1\nl2\nl3\nl4\nl5\nl6\nl7\nl8\nl9-B\nl10\n")

	resClean, _, err := InspectRepo(ctx, st, canonMain, false)
	if err != nil {
		t.Fatalf("InspectRepo clean: %v", err)
	}
	afterObjs2 := countGitObjects(t, objDir)
	if afterObjs2 != beforeObjs {
		t.Fatalf("real .git/objects mutated during clean probe: before=%d after=%d", beforeObjs, afterObjs2)
	}
	gotConf = nil
	for _, rs := range resClean {
		if rs.Session.SessionID == "pa" && len(rs.Conflicts) == 1 {
			c := rs.Conflicts[0]
			gotConf = &c
		}
	}
	if gotConf == nil || gotConf.Severity != model.ConflictSeverityClean || len(gotConf.MergeConflictFiles) != 0 {
		t.Fatalf("expected clean_merge with 0 conflict files, got %+v", gotConf)
	}
}

func TestInspectRepoSkipsStalledAgreedAndWaivedConflicts(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	mainDir := filepath.Join(tmp, "main")
	wtA := filepath.Join(tmp, "wt-a")
	wtB := filepath.Join(tmp, "wt-b")
	wtStalled := filepath.Join(tmp, "wt-stalled")
	if err := os.MkdirAll(mainDir, 0o755); err != nil {
		t.Fatal(err)
	}
	mustGit(t, mainDir, "init", "-b", "main")
	writeFile(t, filepath.Join(mainDir, "a.go"), "package p\n")
	writeFile(t, filepath.Join(mainDir, "b.go"), "package p\n")
	mustGit(t, mainDir, "add", ".")
	mustGit(t, mainDir, "commit", "-m", "init")
	mustGit(t, mainDir, "worktree", "add", "-b", "fa", wtA)
	mustGit(t, mainDir, "worktree", "add", "-b", "fb", wtB)
	mustGit(t, mainDir, "worktree", "add", "-b", "fs", wtStalled)

	canonMain := evalPath(t, mainDir)
	canonA := evalPath(t, wtA)
	canonB := evalPath(t, wtB)
	canonS := evalPath(t, wtStalled)

	st, err := store.Open(filepath.Join(tmp, "waive.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	for _, rec := range []model.SessionRecord{
		{SessionID: "s-a", RepoRoot: canonMain, WorktreePath: canonA, Branch: "fa", Status: model.StatusImplementing, ClaimedPaths: []string{"a.go", "b.go"}},
		{SessionID: "s-b", RepoRoot: canonMain, WorktreePath: canonB, Branch: "fb", Status: model.StatusImplementing, ClaimedPaths: []string{"a.go", "b.go"}},
		{SessionID: "s-stalled", RepoRoot: canonMain, WorktreePath: canonS, Branch: "fs", Status: model.StatusImplementing, ClaimedPaths: []string{"a.go", "b.go"}},
	} {
		if _, err := st.UpsertSession(rec); err != nil {
			t.Fatal(err)
		}
	}
	// Mark s-stalled as 2h idle (stalled).
	twoHoursAgo := time.Now().UTC().Add(-2 * time.Hour).Format("2006-01-02T15:04:05.000000000Z")
	if _, err := st.DB().Exec(`UPDATE sessions SET heartbeat_at = ?, run_state = 'RUN_STATE_IDLE' WHERE session_id = 's-stalled'`, twoHoursAgo); err != nil {
		t.Fatal(err)
	}

	// 1. Stalled sibling must not generate conflicts; s-a and s-b conflict on [a.go, b.go].
	rec1, _, err := InspectRepo(ctx, st, canonMain, false)
	if err != nil {
		t.Fatalf("InspectRepo(1): %v", err)
	}
	byID := map[string]model.ReconciledSession{}
	for _, rs := range rec1 {
		byID[rs.Session.SessionID] = rs
	}
	if !byID["s-stalled"].Stalled || len(byID["s-stalled"].Conflicts) != 0 {
		t.Fatalf("expected s-stalled stalled with 0 conflicts, got %+v", byID["s-stalled"])
	}
	if len(byID["s-a"].Conflicts) != 1 || !reflect.DeepEqual(byID["s-a"].Conflicts[0].OverlapPaths, []string{"a.go", "b.go"}) {
		t.Fatalf("expected s-a conflict with s-b on [a.go, b.go], got %+v", byID["s-a"].Conflicts)
	}

	// 2. Partial pair path waiver on a.go leaves only b.go and records waiver_ids.
	wA, err := st.CreatePairPathWaiver(canonMain, "s-a", "s-b", "a.go", "allow a.go", "op", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	rec2, _, err := InspectRepo(ctx, st, canonMain, false)
	if err != nil {
		t.Fatalf("InspectRepo(2): %v", err)
	}
	for _, rs := range rec2 {
		if rs.Session.SessionID == "s-a" {
			if len(rs.Conflicts) != 1 || !reflect.DeepEqual(rs.Conflicts[0].OverlapPaths, []string{"b.go"}) || !reflect.DeepEqual(rs.Conflicts[0].WaiverIDs, []string{wA.WaiverID}) {
				t.Fatalf("expected partial waiver leaving [b.go] with waiver %s, got %+v", wA.WaiverID, rs.Conflicts)
			}
		}
	}

	// 3. Waiving b.go as well clears the conflict completely.
	wB, err := st.CreatePairPathWaiver(canonMain, "s-b", "s-a", "b.go", "allow b.go", "op", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	rec3, _, err := InspectRepo(ctx, st, canonMain, false)
	if err != nil {
		t.Fatalf("InspectRepo(3): %v", err)
	}
	for _, rs := range rec3 {
		if len(rs.Conflicts) != 0 {
			t.Fatalf("expected 0 conflicts when all paths waived, got %s -> %+v", rs.Session.SessionID, rs.Conflicts)
		}
	}

	// 4. Revoke both waivers -> conflict returns; then agree thread -> conflict clears again.
	if err := st.RevokePairPathWaiver(wA.WaiverID); err != nil {
		t.Fatal(err)
	}
	if err := st.RevokePairPathWaiver(wB.WaiverID); err != nil {
		t.Fatal(err)
	}
	th, err := st.OpenOrAdvanceCoordination(store.CoordRequest{
		RepoRoot:         canonMain,
		InitiatorSession: "s-a",
		TargetSession:    "s-b",
		Intent:           "sync",
		Payload:          json.RawMessage(`{}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.OperatorResolveThread(th.Thread.ThreadID, model.ThreadAgreed, "approved", nil); err != nil {
		t.Fatal(err)
	}
	rec4, _, err := InspectRepo(ctx, st, canonMain, false)
	if err != nil {
		t.Fatalf("InspectRepo(4): %v", err)
	}
	for _, rs := range rec4 {
		if len(rs.Conflicts) != 0 {
			t.Fatalf("expected 0 conflicts after agreed coordination, got %s -> %+v", rs.Session.SessionID, rs.Conflicts)
		}
	}
}
