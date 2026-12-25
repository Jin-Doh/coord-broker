package mcpserver

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/crypto"
	"github.com/Jin-Doh/coord-broker/internal/daemon"
	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/policy"
	"github.com/Jin-Doh/coord-broker/internal/store"
	"github.com/Jin-Doh/coord-broker/internal/traceknot"
	"github.com/Jin-Doh/coord-broker/internal/wakeup"
)

func runRPC(t *testing.T, st *store.Store, requests []string) []rpcResponse {
	t.Helper()
	reqR, reqW := io.Pipe()
	respR, respW := io.Pipe()

	serveErrCh := make(chan error, 1)
	go func() {
		err := Serve(context.Background(), st, reqR, respW)
		_ = respW.Close()
		serveErrCh <- err
	}()

	reader := bufio.NewReaderSize(respR, 256*1024)
	resps := make([]rpcResponse, 0, len(requests))

	for _, rawReq := range requests {
		var probe struct {
			ID json.RawMessage `json:"id"`
		}
		_ = json.Unmarshal([]byte(rawReq), &probe)
		hasID := len(bytes.TrimSpace(probe.ID)) > 0

		if _, err := io.WriteString(reqW, rawReq+"\n"); err != nil {
			t.Fatalf("write request failed: %v", err)
		}
		if !hasID {
			continue
		}
		line, err := reader.ReadBytes('\n')
		if err != nil {
			t.Fatalf("read response failed: %v", err)
		}
		var r rpcResponse
		if err := json.Unmarshal(bytes.TrimSpace(line), &r); err != nil {
			t.Fatalf("invalid json-rpc output %q: %v", string(line), err)
		}
		resps = append(resps, r)
	}

	_ = reqW.Close()
	if err := <-serveErrCh; err != nil {
		t.Fatalf("Serve failed: %v", err)
	}
	_ = respR.Close()
	return resps
}

func decodeToolResult(t *testing.T, resp rpcResponse) callToolResult {
	t.Helper()
	if resp.Error != nil {
		t.Fatalf("unexpected rpc error: %+v", resp.Error)
	}
	raw, err := json.Marshal(resp.Result)
	if err != nil {
		t.Fatal(err)
	}
	var tr callToolResult
	if err := json.Unmarshal(raw, &tr); err != nil {
		t.Fatal(err)
	}
	return tr
}

func TestInitializeAndListTools(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "mcp.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()

	resps := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`,
		`{"jsonrpc":"2.0","id":3,"method":"unknown/method"}`,
	})
	if len(resps) != 3 {
		t.Fatalf("expected 3 responses (notification skipped), got %d", len(resps))
	}

	rawInit, _ := json.Marshal(resps[0].Result)
	var initRes initializeResult
	if err := json.Unmarshal(rawInit, &initRes); err != nil {
		t.Fatal(err)
	}
	if initRes.ProtocolVersion != ProtocolVersion || initRes.ServerInfo.Name != "coord-broker" {
		t.Fatalf("unexpected initialize result: %+v", initRes)
	}

	rawList, _ := json.Marshal(resps[1].Result)
	var listRes listToolsResult
	if err := json.Unmarshal(rawList, &listRes); err != nil {
		t.Fatal(err)
	}
	if len(listRes.Tools) != 43 {
		t.Fatalf("expected 43 tools (22 model + 1 open_board + 20 app-only), got %d", len(listRes.Tools))
	}
	appOnlyExpected := map[string]bool{
		"coord_app_snapshot":           false,
		"coord_app_session_detail":     false,
		"coord_app_approve_obligation": false,
		"coord_app_approve_goal_batch": false,
		"coord_app_start_verify":       false,
		"coord_app_waive_conflict":     false,
		"coord_app_revoke_waiver":      false,
		"coord_app_resolve_thread":     false,
	}
	for _, tool := range listRes.Tools {
		if tool.InputSchema.AdditionalProperties {
			t.Fatalf("tool %s must have additionalProperties=false", tool.Name)
		}
		if _, tracked := appOnlyExpected[tool.Name]; tracked {
			if tool.Meta == nil || tool.Meta.UI == nil || len(tool.Meta.UI.Visibility) != 1 || tool.Meta.UI.Visibility[0] != "app" {
				t.Fatalf("app tool %s must have visibility:[app], got %+v", tool.Name, tool.Meta)
			}
			appOnlyExpected[tool.Name] = true
		}
	}
	for name, seen := range appOnlyExpected {
		if !seen {
			t.Fatalf("missing expected app-only tool %s", name)
		}
	}

	if resps[2].Error == nil || resps[2].Error.Code != rpcErrMethodNotFound {
		t.Fatalf("expected method not found, got %+v", resps[2])
	}
}

func TestAllNineToolsLifecycleAndErrors(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "mcp.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()

	reqs := []string{
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"coord_register_session","arguments":{"session_id":"s1","repo_root":"/repo/demo","worktree_path":"/repo/wt1","branch":"feat-1","status":"implementing","summary":"auth","claimed_paths":["core/auth/"]}}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"coord_register_session","arguments":{"session_id":"s2","repo_root":"/repo/demo","worktree_path":"/repo/wt2","branch":"feat-2","status":"analyzing","summary":"billing","claimed_paths":["core/billing/"]}}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"coord_claim_resource","arguments":{"repo_root":"/repo/demo","resource":"staging-deploy","owner_session":"s1","reason":"deploy v1","ttl_seconds":120}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"coord_claim_resource","arguments":{"repo_root":"/repo/demo","resource":"staging-deploy","owner_session":"s2","reason":"deploy v2","ttl_seconds":120}}}`,
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"coord_coordinate_session","arguments":{"repo_root":"/repo/demo","initiator_session":"s1","target_session":"s2","intent":"split_scope","payload":{"files":["a.go"]}}}}`,
		`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"coord_set_pending_external","arguments":{"session_id":"s1","kind":"gitlab-pipeline","ref":"1234","note":"waiting"}}}`,
		`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"coord_list_active_sessions","arguments":{"include_done":false}}}`,
		`{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"coord_release_resource","arguments":{"repo_root":"/repo/demo","resource":"staging-deploy","owner_session":"s1"}}}`,
		`{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"coord_set_pending_external","arguments":{"session_id":"s1","clear":true}}}`,
		`{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"coord_register_session","arguments":{"session_id":"s3","bogus_field":true}}}`,
	}

	resps := runRPC(t, st, reqs)
	if len(resps) != len(reqs) {
		t.Fatalf("expected %d responses, got %d", len(reqs), len(resps))
	}

	// Lock conflict returns isError: true with actionable guidance matching real CLI flags.
	conflictRes := decodeToolResult(t, resps[3])
	if !conflictRes.IsError || !strings.Contains(conflictRes.Content[0].Text, "coord-broker watch resource --repo /repo/demo --name staging-deploy") {
		t.Fatalf("expected actionable lock conflict error, got %+v", conflictRes)
	}

	// Unknown field fails strictly with isError: true (server stays alive).
	strictErr := decodeToolResult(t, resps[9])
	if !strictErr.IsError {
		t.Fatalf("expected strict arg error, got %+v", strictErr)
	}

	// Extract thread ID from coord_coordinate_session.
	coordOut := decodeToolResult(t, resps[4])
	if coordOut.IsError {
		t.Fatalf("coord_coordinate_session failed: %+v", coordOut)
	}
	var cRes store.CoordResult
	if err := json.Unmarshal([]byte(coordOut.Content[0].Text), &cRes); err != nil {
		t.Fatal(err)
	}
	tid := cRes.Thread.ThreadID
	if tid == "" {
		t.Fatal("expected non-empty thread_id")
	}

	// Reply, get, commit.
	followResps := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":11,"method":"tools/call","params":{"name":"coord_reply_coordination","arguments":{"thread_id":"` + tid + `","sender_session":"s2","intent":"agree","payload":{"ok":true}}}}`,
		`{"jsonrpc":"2.0","id":12,"method":"tools/call","params":{"name":"coord_get_thread","arguments":{"thread_id":"` + tid + `"}}}`,
		`{"jsonrpc":"2.0","id":13,"method":"tools/call","params":{"name":"coord_commit_coordination","arguments":{"thread_id":"` + tid + `","actor_session":"s1","agreed":true,"ownership_updates":[{"session_id":"s1","claimed_paths":["core/auth/"],"status":"implementing"}]}}}`,
	})
	for i, r := range followResps {
		tr := decodeToolResult(t, r)
		if tr.IsError {
			t.Fatalf("follow-up %d failed: %+v", i, tr)
		}
	}

	var committed model.CoordThread
	if err := json.Unmarshal([]byte(decodeToolResult(t, followResps[2]).Content[0].Text), &committed); err != nil {
		t.Fatal(err)
	}
	if committed.Status != model.ThreadAgreed {
		t.Fatalf("expected agreed thread, got %+v", committed)
	}

	// Unknown tool returns JSON-RPC -32601 error.
	unknownResps := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":14,"method":"tools/call","params":{"name":"coord_does_not_exist","arguments":{}}}`,
	})
	if len(unknownResps) != 1 || unknownResps[0].Error == nil || unknownResps[0].Error.Code != rpcErrMethodNotFound {
		t.Fatalf("expected -32601 for unknown tool, got %+v", unknownResps)
	}
}

func TestNormalizeJSONPayload(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "payload.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()
	resps := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"coord_coordinate_session","arguments":{"repo_root":"/repo/p","initiator_session":"pa","target_session":"pb","intent":"open","payload":{"direct":true}}}}`,
	})
	var opened store.CoordResult
	if err := json.Unmarshal([]byte(decodeToolResult(t, resps[0]).Content[0].Text), &opened); err != nil {
		t.Fatal(err)
	}
	if string(opened.Thread.Rounds[0].Payload) != `{"direct":true}` {
		t.Fatalf("round 1 payload mismatch: %s", string(opened.Thread.Rounds[0].Payload))
	}

	replyResps := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"coord_reply_coordination","arguments":{"thread_id":"` + opened.Thread.ThreadID + `","sender_session":"pb","intent":"reply","payload":"{\"unwrapped\":1}"}}}`,
	})
	var replied store.CoordResult
	if err := json.Unmarshal([]byte(decodeToolResult(t, replyResps[0]).Content[0].Text), &replied); err != nil {
		t.Fatal(err)
	}
	if string(replied.Thread.Rounds[1].Payload) != `{"unwrapped":1}` {
		t.Fatalf("expected unwrapped JSON object, got: %s", string(replied.Thread.Rounds[1].Payload))
	}
}

func TestBoardResourcesAndAppTools(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "board.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()

	resps := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`,
		`{"jsonrpc":"2.0","id":2,"method":"resources/list"}`,
		`{"jsonrpc":"2.0","id":3,"method":"resources/read","params":{"uri":"ui://coord-broker/board.html"}}`,
		`{"jsonrpc":"2.0","id":4,"method":"resources/read","params":{"uri":"ui://coord-broker/missing.html"}}`,
		`{"jsonrpc":"2.0","id":5,"method":"tools/list"}`,
	})
	if len(resps) != 5 {
		t.Fatalf("expected 5 responses, got %d", len(resps))
	}

	rawInit, _ := json.Marshal(resps[0].Result)
	var initRes initializeResult
	if err := json.Unmarshal(rawInit, &initRes); err != nil {
		t.Fatal(err)
	}
	if initRes.Capabilities.Resources == nil {
		t.Fatalf("expected capabilities.resources to be advertised")
	}

	rawResList, _ := json.Marshal(resps[1].Result)
	var rList listResourcesResult
	if err := json.Unmarshal(rawResList, &rList); err != nil {
		t.Fatal(err)
	}
	if len(rList.Resources) != 1 || rList.Resources[0].URI != boardResourceURI || rList.Resources[0].MimeType != boardResourceMIME {
		t.Fatalf("unexpected resources/list: %+v", rList)
	}

	rawRead, _ := json.Marshal(resps[2].Result)
	var readRes readResourceResult
	if err := json.Unmarshal(rawRead, &readRes); err != nil {
		t.Fatal(err)
	}
	if len(readRes.Contents) != 1 || readRes.Contents[0].MimeType != boardResourceMIME || len(readRes.Contents[0].Text) == 0 {
		t.Fatalf("unexpected resources/read: %+v", readRes)
	}
	if resps[3].Error == nil || resps[3].Error.Code != rpcErrInvalidParams {
		t.Fatalf("expected -32602 for missing resource URI, got %+v", resps[3])
	}

	rawTools, _ := json.Marshal(resps[4].Result)
	var tList listToolsResult
	if err := json.Unmarshal(rawTools, &tList); err != nil {
		t.Fatal(err)
	}
	var sawOpenBoard, sawAppSnap bool
	for _, td := range tList.Tools {
		if td.Name == "coord_open_board" {
			sawOpenBoard = true
			if td.Meta == nil || td.Meta.UI == nil || td.Meta.UI.ResourceURI != boardResourceURI {
				t.Fatalf("coord_open_board missing ui.resourceUri: %+v", td.Meta)
			}
			if td.Meta.AntigravityUI == nil || len(td.Meta.AntigravityUI.Entrypoints) != 2 {
				t.Fatalf("coord_open_board missing aux_pane+global entrypoints: %+v", td.Meta)
			}
		}
		if td.Name == "coord_app_snapshot" {
			sawAppSnap = true
			if td.Meta == nil || td.Meta.UI == nil || len(td.Meta.UI.Visibility) != 1 || td.Meta.UI.Visibility[0] != "app" {
				t.Fatalf("coord_app_snapshot must have visibility:[app]: %+v", td.Meta)
			}
		}
	}
	if !sawOpenBoard || !sawAppSnap {
		t.Fatalf("missing board tools (open=%v snap=%v)", sawOpenBoard, sawAppSnap)
	}

	// Seed session + lock + thread, then verify empty {} coord_open_board + app actions.
	if _, err := st.UpsertSession(model.SessionRecord{SessionID: "ui-s1", RepoRoot: "/tmp/nonexistent-repo-ui", Status: model.StatusAnalyzing}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.AcquireResourceLock("/tmp/nonexistent-repo-ui", "deploy:oci", "ui-s1", "test", 60*time.Second); err != nil {
		t.Fatal(err)
	}
	actResps := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"coord_open_board","arguments":{}}}`,
		`{"jsonrpc":"2.0","id":11,"method":"tools/call","params":{"name":"coord_app_release_lock","arguments":{"repo_root":"/tmp/nonexistent-repo-ui","resource":"deploy:oci"}}}`,
		`{"jsonrpc":"2.0","id":12,"method":"tools/call","params":{"name":"coord_app_mark_session_done","arguments":{"session_id":"ui-s1"}}}`,
	})
	for i, r := range actResps {
		tr := decodeToolResult(t, r)
		if tr.IsError {
			t.Fatalf("board tool call %d failed: %+v", i, tr)
		}
		if tr.StructuredContent == nil {
			t.Fatalf("board tool call %d missing structuredContent", i)
		}
	}
	afterRaw, _ := json.Marshal(decodeToolResult(t, actResps[2]).StructuredContent)
	var after boardSnapshot
	if err := json.Unmarshal(afterRaw, &after); err != nil {
		t.Fatal(err)
	}
	if after.Summary.ActiveLocks != 0 || after.Summary.ActiveSessions != 0 {
		t.Fatalf("expected 0 active locks & 0 active sessions after app actions, got %+v", after.Summary)
	}

	// Test Overseer note add + dismiss via app-only MCP tools.
	noteResps := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":20,"method":"tools/call","params":{"name":"coord_app_add_note","arguments":{"session_id":"ui-s1","note":"테스트 메모입니다"}}}`,
	})
	noteTR := decodeToolResult(t, noteResps[0])
	if noteTR.IsError {
		t.Fatalf("coord_app_add_note failed: %+v", noteTR)
	}
	noteRaw, _ := json.Marshal(noteTR.StructuredContent)
	var afterNote boardSnapshot
	if err := json.Unmarshal(noteRaw, &afterNote); err != nil {
		t.Fatal(err)
	}
	if len(afterNote.Notes) != 1 || afterNote.Notes[0].Note != "테스트 메모입니다" {
		t.Fatalf("expected 1 overseer note, got %+v", afterNote.Notes)
	}
	dismissResps := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":21,"method":"tools/call","params":{"name":"coord_app_dismiss_note","arguments":{"id":"` + afterNote.Notes[0].ID + `"}}}`,
	})
	dismissTR := decodeToolResult(t, dismissResps[0])
	if dismissTR.IsError {
		t.Fatalf("coord_app_dismiss_note failed: %+v", dismissTR)
	}
	dismissRaw, _ := json.Marshal(dismissTR.StructuredContent)
	var afterDismiss boardSnapshot
	if err := json.Unmarshal(dismissRaw, &afterDismiss); err != nil {
		t.Fatal(err)
	}
	if len(afterDismiss.Notes) != 0 {
		t.Fatalf("expected 0 notes after dismiss, got %+v", afterDismiss.Notes)
	}

	// Editor path boundary checks + prune stale tool.
	ws := t.TempDir()
	if _, err := st.UpsertSession(model.SessionRecord{SessionID: "ed-1", RepoRoot: ws, WorktreePath: ws, Status: model.StatusAnalyzing}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := resolveAllowedEditorPath(st, ws, ws, "../etc/passwd"); err == nil {
		t.Fatal("expected traversal path rejected")
	}
	if _, _, err := resolveAllowedEditorPath(st, "/tmp/unregistered-xyz", "/tmp/unregistered-xyz", ""); err == nil {
		t.Fatal("expected unregistered workspace rejected")
	}
	pruneResps := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":22,"method":"tools/call","params":{"name":"coord_app_prune_stale","arguments":{"stale_minutes":20}}}`,
	})
	if pruneTR := decodeToolResult(t, pruneResps[0]); pruneTR.IsError {
		t.Fatalf("coord_app_prune_stale failed: %+v", pruneTR)
	}
}

func TestKernelToolsAndBoardSnapshot(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(filepath.Join(t.TempDir(), "kernel-mcp.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()

	pol, err := policy.New(st, policy.Config{})
	if err != nil {
		t.Fatal(err)
	}
	card, err := pol.CreateDecision(ctx, model.DecisionCard{
		Kind:         "L3_MUTATION_APPROVAL",
		Tier:         "L3",
		RepoUID:      "repo-abc",
		JobID:        "job-42",
		DiffTreeHash: "deadbeef",
		Title:        "Approve deploy",
		Evidence:     json.RawMessage(`{"summary":"ready"}`),
	})
	if err != nil {
		t.Fatal(err)
	}

	resps := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"coord_app_snapshot","arguments":{}}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"coord_app_resolve_decision","arguments":{"decision_id":"` + card.DecisionID + `","verdict":"rejected","expected_diff_tree_hash":"deadbeef","note":"nope"}}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"coord_app_set_kill_switch","arguments":{"level":1,"reason":"pause test"}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"coord_app_set_kill_switch","arguments":{"level":0,"reason":"try clear"}}}`,
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"coord_app_budget_status","arguments":{}}}`,
		`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"coord_app_diff_timeline","arguments":{"job_id":"job-42"}}}`,
		`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"coord_yield_until","arguments":{"session_id":"s-yield","idempotency_key":"idem-1","predicate":{"mode":"ANY","keys":[{"kind":"timer","target":"10s"}]}}}}`,
		`{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"coord_alloc_sequence","arguments":{"repo_root":"/repo/demo","namespace":"sql_migrations","session_id":"s-1","slug":"add_idx","high_water_mark":15}}}`,
		`{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"coord_train_status","arguments":{"repo_root":"/repo/demo"}}}`,
	})
	if len(resps) != 9 {
		t.Fatalf("expected 9 responses, got %d", len(resps))
	}

	snapTR := decodeToolResult(t, resps[0])
	if snapTR.IsError {
		t.Fatalf("coord_app_snapshot failed: %+v", snapTR)
	}
	snapRaw, _ := json.Marshal(snapTR.StructuredContent)
	var snap boardSnapshot
	if err := json.Unmarshal(snapRaw, &snap); err != nil {
		t.Fatal(err)
	}
	if snap.KillSwitch == nil || snap.KillSwitch.Level != 0 {
		t.Fatalf("expected kill_switch level 0, got %+v", snap.KillSwitch)
	}
	if len(snap.Decisions) != 1 || snap.Decisions[0].DecisionID != card.DecisionID {
		t.Fatalf("expected 1 pending decision in snapshot, got %+v", snap.Decisions)
	}

	if tr := decodeToolResult(t, resps[1]); tr.IsError {
		t.Fatalf("coord_app_resolve_decision failed: %+v", tr)
	}
	if tr := decodeToolResult(t, resps[2]); tr.IsError {
		t.Fatalf("coord_app_set_kill_switch(1) failed: %+v", tr)
	}
	if tr := decodeToolResult(t, resps[3]); !tr.IsError {
		t.Fatalf("expected coord_app_set_kill_switch(0) rejected without Ed25519 signature, got %+v", tr)
	}
	if tr := decodeToolResult(t, resps[4]); tr.IsError || tr.StructuredContent == nil || !strings.Contains(tr.Content[0].Text, `"level":1`) {
		t.Fatalf("coord_app_budget_status unexpected: %+v", tr)
	}
	if tr := decodeToolResult(t, resps[5]); tr.IsError || tr.StructuredContent == nil {
		t.Fatalf("coord_app_diff_timeline failed or missing structuredContent: %+v", tr)
	}
	if tr := decodeToolResult(t, resps[6]); tr.IsError {
		t.Fatalf("coord_yield_until failed: %+v", tr)
	}
	if tr := decodeToolResult(t, resps[7]); tr.IsError || !strings.Contains(tr.Content[0].Text, `"seq_num":16`) {
		t.Fatalf("expected coord_alloc_sequence to reserve 16, got %+v", tr)
	}
	if tr := decodeToolResult(t, resps[8]); tr.IsError {
		t.Fatalf("coord_train_status failed: %+v", tr)
	}
}

func TestCoordAutoWakeEnqueueAndOptOut(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "wakeup-mcp.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()
	// Strip LS env so MCP enqueues as "queued" deterministically without calling live agentapi.
	t.Setenv("ANTIGRAVITY_LS_ADDRESS", "")
	t.Setenv("ANTIGRAVITY_CSRF_TOKEN", "")

	resps := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"coord_coordinate_session","arguments":{"repo_root":"/repo/demo","initiator_session":"sess-a","target_session":"sess-b","intent":"claim_split","payload":{"paths":["a.go"]}}}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"coord_coordinate_session","arguments":{"repo_root":"/repo/demo","initiator_session":"sess-a","target_session":"sess-c","intent":"quiet_split","auto_wake":false}}}`,
	})
	if len(resps) != 2 {
		t.Fatalf("expected 2 responses, got %d", len(resps))
	}

	tr1 := decodeToolResult(t, resps[0])
	if tr1.IsError {
		t.Fatalf("coord 1 failed: %+v", tr1)
	}
	var out1 struct {
		Thread model.CoordThread `json:"thread"`
		Wakeup struct {
			EventID    string `json:"event_id"`
			Status     string `json:"status"`
			SkipReason string `json:"skip_reason"`
		} `json:"wakeup"`
	}
	if err := json.Unmarshal([]byte(tr1.Content[0].Text), &out1); err != nil {
		t.Fatalf("unmarshal out1: %v (%s)", err, tr1.Content[0].Text)
	}
	if out1.Wakeup.Status != "queued" || out1.Wakeup.EventID == "" {
		t.Fatalf("expected queued wakeup summary, got %+v", out1.Wakeup)
	}

	tr2 := decodeToolResult(t, resps[1])
	if tr2.IsError {
		t.Fatalf("coord 2 failed: %+v", tr2)
	}
	var out2 struct {
		Wakeup struct {
			Status     string `json:"status"`
			SkipReason string `json:"skip_reason"`
		} `json:"wakeup"`
	}
	if err := json.Unmarshal([]byte(tr2.Content[0].Text), &out2); err != nil {
		t.Fatalf("unmarshal out2: %v", err)
	}
	if out2.Wakeup.Status != "skipped" || out2.Wakeup.SkipReason != "caller_opt_out" {
		t.Fatalf("expected caller_opt_out, got %+v", out2.Wakeup)
	}

	// P1-4: Round overwrite MUST use posted round (not CurrentRound), and round-4 escalation MUST return skipped/thread_not_open.
	r3 := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"coord_reply_coordination","arguments":{"thread_id":"` + out1.Thread.ThreadID + `","sender_session":"sess-b","intent":"r2"}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"coord_reply_coordination","arguments":{"thread_id":"` + out1.Thread.ThreadID + `","sender_session":"sess-a","round":1,"intent":"edit-r1"}}}`,
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"coord_reply_coordination","arguments":{"thread_id":"` + out1.Thread.ThreadID + `","sender_session":"sess-a","intent":"r3"}}}`,
		`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"coord_reply_coordination","arguments":{"thread_id":"` + out1.Thread.ThreadID + `","sender_session":"sess-b","intent":"r4-escalate"}}}`,
	})
	// Overwrite round 1 returns existing round-1 wakeup event ID (no bogus round-2 a->b event).
	var outOverwrite struct {
		Wakeup struct {
			EventID string `json:"event_id"`
		} `json:"wakeup"`
	}
	if err := json.Unmarshal([]byte(decodeToolResult(t, r3[1]).Content[0].Text), &outOverwrite); err != nil {
		t.Fatal(err)
	}
	if outOverwrite.Wakeup.EventID != out1.Wakeup.EventID {
		t.Fatalf("round-1 overwrite created bogus wakeup %q instead of reusing %q", outOverwrite.Wakeup.EventID, out1.Wakeup.EventID)
	}
	// Round-4 escalation MUST return skipped/thread_not_open.
	var outEsc struct {
		Escalated bool `json:"escalated"`
		Wakeup    struct {
			Status     string `json:"status"`
			SkipReason string `json:"skip_reason"`
		} `json:"wakeup"`
	}
	if err := json.Unmarshal([]byte(decodeToolResult(t, r3[3]).Content[0].Text), &outEsc); err != nil {
		t.Fatal(err)
	}
	if !outEsc.Escalated || outEsc.Wakeup.Status != "skipped" || outEsc.Wakeup.SkipReason != "thread_not_open" {
		t.Fatalf("escalation wakeup unexpected: %+v", outEsc)
	}
}

func initTestGitRepo(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if resolved, err := filepath.EvalSymlinks(dir); err == nil {
		dir = resolved
	}
	run := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Test",
			"GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=Test",
			"GIT_COMMITTER_EMAIL=test@example.com",
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
		}
	}
	run("init", "-b", "main")
	if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte("hello traceknot\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	run("add", "README.md")
	run("commit", "-m", "init")
	return dir
}

func TestConcurrentDispatchNoHeadOfLineBlocking(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(filepath.Join(t.TempDir(), "concurrent.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()

	repoDir := initTestGitRepo(t)
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:    "sess-slow",
		RepoRoot:     repoDir,
		WorktreePath: repoDir,
		Branch:       "main",
		Status:       model.StatusImplementing,
	}); err != nil {
		t.Fatal(err)
	}
	goal, err := traceknot.LockGoal(ctx, st, traceknot.GoalContract{
		GoalID:       "goal-slow",
		SessionID:    "sess-slow",
		RepoRoot:     repoDir,
		WorktreePath: repoDir,
		Branch:       "main",
		Summary:      "Slow verification command should not head-of-line block ping/snapshot/kill-switch",
		Assurance:    traceknot.AssuranceLocal,
		Basis: []traceknot.BasisItem{
			{ID: "B01", Kind: "requirement", Origin: "explicit", Text: "verify file exists after slow run"},
		},
		Obligations: []traceknot.Obligation{
			{
				ID:              "OBL-01",
				BasisIDs:        []string{"B01"},
				Summary:         "Delayed README check",
				ExpectedResult:  "README.md exists",
				RiskLevel:       traceknot.RiskR1,
				Mandatory:       true,
				ExecKind:        traceknot.ExecKindCommand,
				MinIndependence: traceknot.IndSeparateContext,
				Executable:      "sh",
				Argv:            []string{"-c", "sleep 0.6; grep -q traceknot README.md"},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	reqR, reqW := io.Pipe()
	respR, respW := io.Pipe()
	serveErrCh := make(chan error, 1)
	go func() {
		err := Serve(ctx, st, reqR, respW)
		_ = respW.Close()
		serveErrCh <- err
	}()

	type timedResp struct {
		resp rpcResponse
		at   time.Time
	}
	respCh := make(chan timedResp, 8)
	go func() {
		reader := bufio.NewReaderSize(respR, 256*1024)
		for {
			line, rErr := reader.ReadBytes('\n')
			if len(bytes.TrimSpace(line)) > 0 {
				var r rpcResponse
				if err := json.Unmarshal(bytes.TrimSpace(line), &r); err == nil {
					respCh <- timedResp{resp: r, at: time.Now()}
				}
			}
			if rErr != nil {
				close(respCh)
				return
			}
		}
	}()

	start := time.Now()
	slowReq, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "coord_goal_verify",
			"arguments": map[string]any{
				"goal_id":       goal.GoalID,
				"worktree_path": repoDir,
			},
		},
	})
	fastReqs := []string{
		string(slowReq),
		`{"jsonrpc":"2.0","id":2,"method":"ping"}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"coord_app_snapshot","arguments":{}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"coord_app_set_kill_switch","arguments":{"level":1,"reason":"emergency"}}}`,
	}
	for _, r := range fastReqs {
		if _, err := io.WriteString(reqW, r+"\n"); err != nil {
			t.Fatal(err)
		}
	}
	_ = reqW.Close()

	got := make(map[string]timedResp)
	order := make([]string, 0, 4)
	for tr := range respCh {
		id := string(bytes.TrimSpace(tr.resp.ID))
		got[id] = tr
		order = append(order, id)
	}
	if err := <-serveErrCh; err != nil {
		t.Fatalf("Serve failed: %v", err)
	}
	if len(got) != 4 {
		t.Fatalf("expected 4 responses, got %d (%v)", len(got), order)
	}
	slowAt := got["1"].at
	for _, fastID := range []string{"2", "3", "4"} {
		tr := got[fastID]
		if tr.resp.Error != nil {
			t.Fatalf("fast request %s returned error: %+v", fastID, tr.resp.Error)
		}
		if !tr.at.Before(slowAt) {
			t.Fatalf("head-of-line blocking detected: fast id=%s completed at +%v, slow id=1 at +%v (order=%v)",
				fastID, tr.at.Sub(start), slowAt.Sub(start), order)
		}
	}
}

func TestHybridDecisionQueueAndOperatorAppTools(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(filepath.Join(t.TempDir(), "hybrid.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()
	t.Setenv("ANTIGRAVITY_LS_ADDRESS", "")
	t.Setenv("ANTIGRAVITY_CSRF_TOKEN", "")
	t.Setenv("COORD_OPERATOR_PUB", "")

	repoDir := initTestGitRepo(t)
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:    "sess-op-1",
		RepoRoot:     repoDir,
		WorktreePath: repoDir,
		Branch:       "main",
		Status:       model.StatusImplementing,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:    "sess-op-2",
		RepoRoot:     repoDir,
		WorktreePath: repoDir,
		Branch:       "main",
		Status:       model.StatusAnalyzing,
	}); err != nil {
		t.Fatal(err)
	}

	// 1. Lock goal via coord_goal_lock and verify worktree_path is persisted.
	lockArgs, _ := json.Marshal(map[string]any{
		"goal_id":       "goal-hyb-1",
		"session_id":    "sess-op-1",
		"repo_root":     repoDir,
		"worktree_path": repoDir,
		"branch":        "main",
		"summary":       "Hybrid queue verification goal",
		"assurance":     "local",
		"basis": []map[string]any{
			{"id": "B01", "kind": "requirement", "origin": "explicit", "text": "README check passes"},
			{"id": "B02", "kind": "acceptance-criterion", "origin": "explicit", "text": "Human review approved"},
		},
		"obligations": []map[string]any{
			{
				"id":               "OBL-CMD",
				"basis_ids":        []string{"B01"},
				"summary":          "Check README content",
				"expected_result":  "README contains traceknot",
				"risk_level":       "R1",
				"mandatory":        true,
				"exec_kind":        "command",
				"min_independence": "separate-verification-context",
				"executable":       "grep",
				"argv":             []string{"-q", "traceknot", "README.md"},
			},
			{
				"id":               "OBL-REV",
				"basis_ids":        []string{"B02"},
				"summary":          "Operator design review",
				"expected_result":  "Operator approves design",
				"risk_level":       "R2",
				"mandatory":        true,
				"exec_kind":        "review",
				"min_independence": "independent-producer",
			},
		},
	})
	lockResps := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"coord_goal_lock","arguments":` + string(lockArgs) + `}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"coord_goal_verify","arguments":{"goal_id":"goal-hyb-1"}}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"coord_goal_record_defect","arguments":{"defect_id":"DEF-01","goal_id":"goal-hyb-1","summary":"Visual flicker","severity":"S2","priority":"P1","expected":"no flicker","actual":"flickers","obligation_id":"OBL-REV"}}}`,
	})
	for i, r := range lockResps {
		if tr := decodeToolResult(t, r); tr.IsError {
			t.Fatalf("setup call %d failed: %+v", i, tr)
		}
	}
	persistedGoal, err := traceknot.GetGoalByID(ctx, st, "goal-hyb-1")
	if err != nil {
		t.Fatal(err)
	}
	if persistedGoal.WorktreePath != repoDir {
		t.Fatalf("expected persisted worktree_path=%q, got %q", repoDir, persistedGoal.WorktreePath)
	}
	snapID := persistedGoal.LastSnapshotID
	contractHash := persistedGoal.ContractHash
	if snapID == "" || contractHash == "" {
		t.Fatalf("expected non-empty snapshot_id & contract_hash after verify, got snap=%q hash=%q", snapID, contractHash)
	}

	// 2. Seed an escalated coordination thread + a native L3 policy decision + a foreign-repo decision.
	openRes, err := st.OpenOrAdvanceCoordination(store.CoordRequest{
		RepoRoot:         repoDir,
		InitiatorSession: "sess-op-1",
		TargetSession:    "sess-op-2",
		Intent:           "split",
		Payload:          json.RawMessage(`{"paths":["README.md"]}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	escThreadID := openRes.Thread.ThreadID
	if _, err := st.CommitCoordination(store.CommitRequest{
		ThreadID:          escThreadID,
		ActorSession:      "sess-op-1",
		Agreed:            false,
		EscalationSummary: "Cannot agree on README ownership",
	}); err != nil {
		t.Fatal(err)
	}

	pol, err := policy.New(st, policy.Config{})
	if err != nil {
		t.Fatal(err)
	}
	l3Card, err := pol.CreateDecision(ctx, model.DecisionCard{
		Kind:         "L3_MUTATION_APPROVAL",
		Tier:         "L3",
		RepoUID:      repoDir,
		SessionID:    "sess-op-1",
		DiffTreeHash: "ast-hash-1",
		Title:        "Force push release branch",
		Evidence:     json.RawMessage(`{"cmd":"git push --force"}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pol.CreateDecision(ctx, model.DecisionCard{
		Kind:      "L3_MUTATION_APPROVAL",
		Tier:      "L3",
		RepoUID:   "/other/repo",
		SessionID: "sess-op-1",
		Title:     "Other repo card",
	}); err != nil {
		t.Fatal(err)
	}

	// 3. Snapshot filtered by repoDir: should include policy card (ONLY for repoDir), tk-obl, tk-def, and thread.
	snapArgs, _ := json.Marshal(map[string]any{"repo_root": repoDir})
	snapResp := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"coord_app_snapshot","arguments":` + string(snapArgs) + `}}`,
	})
	var snap boardSnapshot
	rawSnap, _ := json.Marshal(decodeToolResult(t, snapResp[0]).StructuredContent)
	if err := json.Unmarshal(rawSnap, &snap); err != nil {
		t.Fatal(err)
	}

	bySource := make(map[string]boardDecisionCard)
	for _, dc := range snap.Decisions {
		bySource[dc.Source] = dc
	}
	if len(snap.Decisions) != 4 {
		t.Fatalf("expected 4 decisions for repoDir (1 policy + 1 obl + 1 def + 1 thread), got %d: %+v", len(snap.Decisions), snap.Decisions)
	}
	if polCard, ok := bySource["policy"]; !ok || polCard.DecisionID != l3Card.DecisionID || polCard.OperatorSigRequired {
		t.Fatalf("unexpected policy decision card: %+v", polCard)
	}
	oblCard, ok := bySource["traceknot_obligation"]
	if !ok || oblCard.DecisionID != "tk-obl:goal-hyb-1:OBL-REV" || oblCard.GoalID != "goal-hyb-1" || oblCard.ObligationID != "OBL-REV" || oblCard.SnapshotID != snapID || oblCard.ContractHash != contractHash || oblCard.WorktreePath != repoDir {
		t.Fatalf("unexpected traceknot_obligation card: %+v", oblCard)
	}
	defCard, ok := bySource["traceknot_defect"]
	if !ok || defCard.DecisionID != "tk-def:goal-hyb-1:DEF-01" || defCard.GoalID != "goal-hyb-1" || defCard.DefectID != "DEF-01" {
		t.Fatalf("unexpected traceknot_defect card: %+v", defCard)
	}
	thrCard, ok := bySource["coord_thread"]
	if !ok || thrCard.DecisionID != "thread:"+escThreadID || thrCard.ThreadID != escThreadID || thrCard.Kind != "ESCALATED_CONFLICT_OR_BISECT" {
		t.Fatalf("unexpected coord_thread card: %+v", thrCard)
	}

	// Verify OperatorSigRequired becomes true when COORD_OPERATOR_PUB is set.
	kp, err := crypto.GenerateKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("COORD_OPERATOR_PUB", crypto.PublicBase64(kp.Public))
	sigSnapResp := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":11,"method":"tools/call","params":{"name":"coord_app_snapshot","arguments":` + string(snapArgs) + `}}`,
	})
	var sigSnap boardSnapshot
	rawSigSnap, _ := json.Marshal(decodeToolResult(t, sigSnapResp[0]).StructuredContent)
	if err := json.Unmarshal(rawSigSnap, &sigSnap); err != nil {
		t.Fatal(err)
	}
	foundSigReq := false
	for _, dc := range sigSnap.Decisions {
		if dc.DecisionID == l3Card.DecisionID && dc.OperatorSigRequired {
			foundSigReq = true
		}
	}
	if !foundSigReq {
		t.Fatalf("expected OperatorSigRequired=true when COORD_OPERATOR_PUB is set")
	}
	t.Setenv("COORD_OPERATOR_PUB", "")

	// 4. coord_app_session_detail returns full GoalDetail + decisions + threads + waivers + verify_running.
	detailResp := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":12,"method":"tools/call","params":{"name":"coord_app_session_detail","arguments":{"session_id":"sess-op-1","goal_id":"goal-hyb-1"}}}`,
	})
	detailTR := decodeToolResult(t, detailResp[0])
	if detailTR.IsError || detailTR.StructuredContent == nil {
		t.Fatalf("coord_app_session_detail failed: %+v", detailTR)
	}
	var detail appSessionDetailOutput
	rawDetail, _ := json.Marshal(detailTR.StructuredContent)
	if err := json.Unmarshal(rawDetail, &detail); err != nil {
		t.Fatal(err)
	}
	if detail.Session == nil || detail.Session.Session.SessionID != "sess-op-1" {
		t.Fatalf("unexpected detail.Session: %+v", detail.Session)
	}
	if len(detail.Goals) != 1 || detail.Goals[0].Goal.GoalID != "goal-hyb-1" || detail.Goals[0].LatestRun == nil {
		t.Fatalf("unexpected detail.Goals: %+v", detail.Goals)
	}
	if len(detail.Threads) != 1 || detail.Threads[0].ThreadID != escThreadID {
		t.Fatalf("unexpected detail.Threads: %+v", detail.Threads)
	}
	if len(detail.Decisions) < 4 {
		t.Fatalf("expected >=4 linked decisions in session detail, got %d", len(detail.Decisions))
	}

	// 5. coord_app_approve_obligation: stale snapshot fails, valid snapshot succeeds & clears tk-obl card & enqueues urgent injection.
	staleApproveArgs, _ := json.Marshal(map[string]any{
		"goal_id":              "goal-hyb-1",
		"obligation_id":        "OBL-REV",
		"expected_snapshot_id": "stale-snap-id",
		"repo_root":            repoDir,
	})
	validApproveArgs, _ := json.Marshal(map[string]any{
		"goal_id":                "goal-hyb-1",
		"obligation_id":          "OBL-REV",
		"expected_snapshot_id":   snapID,
		"expected_contract_hash": contractHash,
		"summary":                "LGTM from operator",
		"repo_root":              repoDir,
	})
	approveResps := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":13,"method":"tools/call","params":{"name":"coord_app_approve_obligation","arguments":` + string(staleApproveArgs) + `}}`,
		`{"jsonrpc":"2.0","id":14,"method":"tools/call","params":{"name":"coord_app_approve_obligation","arguments":` + string(validApproveArgs) + `}}`,
	})
	if !decodeToolResult(t, approveResps[0]).IsError {
		t.Fatalf("expected stale expected_snapshot_id to fail")
	}
	approveTR := decodeToolResult(t, approveResps[1])
	if approveTR.IsError {
		t.Fatalf("coord_app_approve_obligation failed: %+v", approveTR)
	}
	var afterApprove boardSnapshot
	rawAA, _ := json.Marshal(approveTR.StructuredContent)
	if err := json.Unmarshal(rawAA, &afterApprove); err != nil {
		t.Fatal(err)
	}
	for _, dc := range afterApprove.Decisions {
		if dc.DecisionID == "tk-obl:goal-hyb-1:OBL-REV" {
			t.Fatalf("expected tk-obl card cleared after approval, still present: %+v", dc)
		}
	}

	// 6. coord_app_accept_risk clears tk-def card, re-evaluates verdict to PASS_WITH_ACCEPTED_RISK, and enqueues injection.
	acceptRiskArgs, _ := json.Marshal(map[string]any{
		"goal_id":    "goal-hyb-1",
		"target_id":  "DEF-01",
		"reason":     "Minor cosmetic issue",
		"mitigation": "Tracked for follow-up release",
		"ttl_hours":  24,
		"repo_root":  repoDir,
	})
	riskResp := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":15,"method":"tools/call","params":{"name":"coord_app_accept_risk","arguments":` + string(acceptRiskArgs) + `}}`,
	})
	riskTR := decodeToolResult(t, riskResp[0])
	if riskTR.IsError {
		t.Fatalf("coord_app_accept_risk failed: %+v", riskTR)
	}
	var afterRisk boardSnapshot
	rawAR, _ := json.Marshal(riskTR.StructuredContent)
	if err := json.Unmarshal(rawAR, &afterRisk); err != nil {
		t.Fatal(err)
	}
	for _, dc := range afterRisk.Decisions {
		if dc.DecisionID == "tk-def:goal-hyb-1:DEF-01" {
			t.Fatalf("expected tk-def card cleared after accept risk, still present: %+v", dc)
		}
	}
	if len(afterRisk.Goals) != 1 || afterRisk.Goals[0].LastVerdict != traceknot.VerdictPassWithAcceptedRisk {
		t.Fatalf("expected re-evaluated verdict PASS_WITH_ACCEPTED_RISK, got %+v", afterRisk.Goals)
	}

	// 7. coord_app_resolve_thread resolves escalated thread, clears thread card, and enqueues injections to BOTH participants.
	resolveThrArgs, _ := json.Marshal(map[string]any{
		"thread_id":  escThreadID,
		"resolution": "agreed",
		"note":       "sess-op-1 keeps README.md",
		"ownership_updates": []map[string]any{
			{"session_id": "sess-op-1", "claimed_paths": []string{"README.md"}},
		},
		"repo_root": repoDir,
	})
	thrResp := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":16,"method":"tools/call","params":{"name":"coord_app_resolve_thread","arguments":` + string(resolveThrArgs) + `}}`,
	})
	thrTR := decodeToolResult(t, thrResp[0])
	if thrTR.IsError {
		t.Fatalf("coord_app_resolve_thread failed: %+v", thrTR)
	}
	var afterThr boardSnapshot
	rawAT, _ := json.Marshal(thrTR.StructuredContent)
	if err := json.Unmarshal(rawAT, &afterThr); err != nil {
		t.Fatal(err)
	}
	for _, dc := range afterThr.Decisions {
		if dc.DecisionID == "thread:"+escThreadID {
			t.Fatalf("expected thread card cleared after resolve, still present: %+v", dc)
		}
	}

	// 8. coord_app_resolve_decision enqueues urgent injection to card.SessionID and stays in ListRecent as approved.
	resolveDecArgs, _ := json.Marshal(map[string]any{
		"decision_id":             l3Card.DecisionID,
		"verdict":                 "approved",
		"expected_diff_tree_hash": "ast-hash-1",
		"note":                    "approved by operator",
	})
	decResp := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":17,"method":"tools/call","params":{"name":"coord_app_resolve_decision","arguments":` + string(resolveDecArgs) + `}}`,
	})
	decTR := decodeToolResult(t, decResp[0])
	if decTR.IsError {
		t.Fatalf("coord_app_resolve_decision failed: %+v", decTR)
	}
	var afterDec boardSnapshot
	rawAD, _ := json.Marshal(decTR.StructuredContent)
	if err := json.Unmarshal(rawAD, &afterDec); err != nil {
		t.Fatal(err)
	}
	foundResolved := false
	for _, dc := range afterDec.Decisions {
		if dc.DecisionID == l3Card.DecisionID && dc.Status == "approved" {
			foundResolved = true
		}
	}
	if !foundResolved {
		t.Fatalf("expected resolved decision card returned via ListRecent, got %+v", afterDec.Decisions)
	}

	// 9. coord_app_unlock_goal enqueues urgent injection.
	unlockArgs, _ := json.Marshal(map[string]any{
		"goal_id":   "goal-hyb-1",
		"reason":    "scope changed",
		"repo_root": repoDir,
	})
	unlockResp := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":18,"method":"tools/call","params":{"name":"coord_app_unlock_goal","arguments":` + string(unlockArgs) + `}}`,
	})
	if tr := decodeToolResult(t, unlockResp[0]); tr.IsError {
		t.Fatalf("coord_app_unlock_goal failed: %+v", tr)
	}

	// Verify urgent session_injections were queued for sess-op-1 (approve_obligation, accept_risk, resolve_thread, resolve_decision, unlock_goal) and sess-op-2 (resolve_thread).
	injs1, err := daemon.PopPendingInjections(ctx, st, "sess-op-1", false)
	if err != nil {
		t.Fatal(err)
	}
	if len(injs1) != 5 {
		t.Fatalf("expected 5 urgent injections for sess-op-1, got %d: %+v", len(injs1), injs1)
	}
	for _, inj := range injs1 {
		if inj.Priority != "urgent" || inj.Source != "control-room" {
			t.Fatalf("unexpected injection metadata: %+v", inj)
		}
	}
	injs2, err := daemon.PopPendingInjections(ctx, st, "sess-op-2", false)
	if err != nil {
		t.Fatal(err)
	}
	if len(injs2) != 1 || injs2[0].Priority != "urgent" {
		t.Fatalf("expected 1 urgent injection for sess-op-2 from resolve_thread, got %+v", injs2)
	}
}

func TestAppStartVerifyDedupeAndCompletion(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(filepath.Join(t.TempDir(), "async-verify.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()
	t.Setenv("ANTIGRAVITY_LS_ADDRESS", "")
	t.Setenv("ANTIGRAVITY_CSRF_TOKEN", "")

	repoDir := initTestGitRepo(t)
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:    "sess-av",
		RepoRoot:     repoDir,
		WorktreePath: repoDir,
		Branch:       "main",
		Status:       model.StatusImplementing,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := traceknot.LockGoal(ctx, st, traceknot.GoalContract{
		GoalID:       "goal-av-1",
		SessionID:    "sess-av",
		RepoRoot:     repoDir,
		WorktreePath: repoDir,
		Branch:       "main",
		Summary:      "Async verify test",
		Assurance:    traceknot.AssuranceLocal,
		Basis:        []traceknot.BasisItem{{ID: "B01", Kind: "requirement", Origin: "explicit", Text: "README exists"}},
		Obligations: []traceknot.Obligation{
			{
				ID:              "OBL-01",
				BasisIDs:        []string{"B01"},
				Summary:         "Delayed README grep",
				ExpectedResult:  "README contains traceknot",
				RiskLevel:       traceknot.RiskR1,
				Mandatory:       true,
				ExecKind:        traceknot.ExecKindCommand,
				MinIndependence: traceknot.IndSeparateContext,
				Executable:      "sh",
				Argv:            []string{"-c", "sleep 0.35; grep -q traceknot README.md"},
			},
		},
	}); err != nil {
		t.Fatal(err)
	}

	reqR, reqW := io.Pipe()
	respR, respW := io.Pipe()
	serveErrCh := make(chan error, 1)
	go func() {
		err := Serve(ctx, st, reqR, respW)
		_ = respW.Close()
		serveErrCh <- err
	}()
	reader := bufio.NewReaderSize(respR, 256*1024)
	call := func(req string) rpcResponse {
		t.Helper()
		if _, err := io.WriteString(reqW, req+"\n"); err != nil {
			t.Fatal(err)
		}
		line, err := reader.ReadBytes('\n')
		if err != nil {
			t.Fatal(err)
		}
		var r rpcResponse
		if err := json.Unmarshal(bytes.TrimSpace(line), &r); err != nil {
			t.Fatal(err)
		}
		return r
	}

	r1 := call(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"coord_app_start_verify","arguments":{"goal_id":"goal-av-1"}}}`)
	tr1 := decodeToolResult(t, r1)
	if tr1.IsError {
		t.Fatalf("first start_verify failed: %+v", tr1)
	}
	var out1 appStartVerifyOutput
	raw1, _ := json.Marshal(tr1.StructuredContent)
	if err := json.Unmarshal(raw1, &out1); err != nil {
		t.Fatal(err)
	}
	if !out1.Started || out1.AlreadyRunning || out1.GoalID != "goal-av-1" {
		t.Fatalf("unexpected first start_verify output: %+v", out1)
	}

	// Second call while still running must dedupe.
	r2 := call(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"coord_app_start_verify","arguments":{"goal_id":"goal-av-1"}}}`)
	var out2 appStartVerifyOutput
	raw2, _ := json.Marshal(decodeToolResult(t, r2).StructuredContent)
	if err := json.Unmarshal(raw2, &out2); err != nil {
		t.Fatal(err)
	}
	if out2.Started || !out2.AlreadyRunning {
		t.Fatalf("expected deduplicated already_running=true, got %+v", out2)
	}

	// Snapshot should report goal-av-1 in active_verifies while running.
	rSnap := call(`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"coord_app_snapshot","arguments":{}}}`)
	var snapRunning boardSnapshot
	rawSR, _ := json.Marshal(decodeToolResult(t, rSnap).StructuredContent)
	if err := json.Unmarshal(rawSR, &snapRunning); err != nil {
		t.Fatal(err)
	}
	if !containsString(snapRunning.ActiveVerifies, "goal-av-1") {
		t.Fatalf("expected goal-av-1 in active_verifies, got %+v", snapRunning.ActiveVerifies)
	}

	// Poll until async verify finishes and clears active_verifies.
	deadline := time.Now().Add(5 * time.Second)
	cleared := false
	reqID := 4
	for time.Now().Before(deadline) {
		rPoll := call(`{"jsonrpc":"2.0","id":` + strconv.Itoa(reqID) + `,"method":"tools/call","params":{"name":"coord_app_snapshot","arguments":{}}}`)
		reqID++
		var sp boardSnapshot
		rawSP, _ := json.Marshal(decodeToolResult(t, rPoll).StructuredContent)
		if err := json.Unmarshal(rawSP, &sp); err != nil {
			t.Fatal(err)
		}
		if len(sp.ActiveVerifies) == 0 {
			cleared = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	_ = reqW.Close()
	if err := <-serveErrCh; err != nil {
		t.Fatalf("Serve failed: %v", err)
	}
	_ = respR.Close()

	if !cleared {
		t.Fatal("timed out waiting for async verify to clear active_verifies")
	}

	injs, err := daemon.PopPendingInjections(ctx, st, "sess-av", false)
	if err != nil {
		t.Fatal(err)
	}
	if len(injs) != 1 || !strings.Contains(injs[0].Body, "verdict=PASS") {
		t.Fatalf("expected urgent verify completion injection with verdict=PASS, got %+v", injs)
	}
}

func TestAppWaiversRunningMarkDoneAndPruneBlocked(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(filepath.Join(t.TempDir(), "waivers-prune.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()
	t.Setenv("ANTIGRAVITY_LS_ADDRESS", "")
	t.Setenv("ANTIGRAVITY_CSRF_TOKEN", "")

	repoDir := "/tmp/nonexistent-waiver-repo"
	if _, err := st.UpsertSession(model.SessionRecord{SessionID: "wa", RepoRoot: repoDir, Status: model.StatusImplementing}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.UpsertSession(model.SessionRecord{SessionID: "wb", RepoRoot: repoDir, Status: model.StatusImplementing}); err != nil {
		t.Fatal(err)
	}
	// Mark wb as RUN_STATE_RUNNING to test mark_session_done urgent injection.
	if err := st.UpdateSessionRuntimeState("wb", "Running Peer", "RUN_STATE_RUNNING", time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	// Seed a stale blocked session (35 minutes old): pruned when stale_minutes=20 & include_blocked=true.
	if _, err := st.UpsertSession(model.SessionRecord{SessionID: "stale-blk", RepoRoot: repoDir, Status: model.StatusBlocked}); err != nil {
		t.Fatal(err)
	}
	oldTS := time.Now().UTC().Add(-35 * time.Minute).Format("2006-01-02T15:04:05.000000000Z")
	if _, err := st.DB().ExecContext(ctx, `UPDATE sessions SET heartbeat_at = ?, updated_at = ? WHERE session_id = 'stale-blk'`, oldTS, oldTS); err != nil {
		t.Fatal(err)
	}

	waiveArgs, _ := json.Marshal(map[string]any{
		"repo_root":   repoDir,
		"session_a":   "wa",
		"session_b":   "wb",
		"path_prefix": "internal/mcpserver/",
		"reason":      "Disjoint file ownership verified",
		"ttl_minutes": 60,
	})
	resps := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"coord_app_waive_conflict","arguments":` + string(waiveArgs) + `}}`,
	})
	trW := decodeToolResult(t, resps[0])
	if trW.IsError {
		t.Fatalf("coord_app_waive_conflict failed: %+v", trW)
	}
	var snapW boardSnapshot
	rawW, _ := json.Marshal(trW.StructuredContent)
	if err := json.Unmarshal(rawW, &snapW); err != nil {
		t.Fatal(err)
	}
	if len(snapW.Waivers) != 1 || snapW.Waivers[0].PathPrefix != "internal/mcpserver" {
		t.Fatalf("expected 1 active waiver in snapshot, got %+v", snapW.Waivers)
	}
	waiverID := snapW.Waivers[0].WaiverID

	// Verify both wa & wb received urgent waiver injection.
	injsA, err := daemon.PopPendingInjections(ctx, st, "wa", true)
	if err != nil || len(injsA) != 1 {
		t.Fatalf("expected 1 waiver injection for wa, got %+v (err=%v)", injsA, err)
	}
	injsB, err := daemon.PopPendingInjections(ctx, st, "wb", true)
	if err != nil || len(injsB) != 1 {
		t.Fatalf("expected 1 waiver injection for wb, got %+v (err=%v)", injsB, err)
	}

	// Revoke waiver, mark running wb done, prune stale with include_blocked=true.
	followResps := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"coord_app_revoke_waiver","arguments":{"waiver_id":"` + waiverID + `"}}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"coord_app_mark_session_done","arguments":{"session_id":"wb"}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"coord_app_prune_stale","arguments":{"stale_minutes":20,"include_blocked":true}}}`,
	})
	for i, r := range followResps {
		if tr := decodeToolResult(t, r); tr.IsError {
			t.Fatalf("follow call %d failed: %+v", i, tr)
		}
	}

	var snapRevoked boardSnapshot
	rawRev, _ := json.Marshal(decodeToolResult(t, followResps[0]).StructuredContent)
	if err := json.Unmarshal(rawRev, &snapRevoked); err != nil {
		t.Fatal(err)
	}
	if len(snapRevoked.Waivers) != 0 {
		t.Fatalf("expected 0 waivers after revoke, got %+v", snapRevoked.Waivers)
	}

	// Running wb should have received an urgent mark-done injection.
	injsBDone, err := daemon.PopPendingInjections(ctx, st, "wb", false)
	if err != nil || len(injsBDone) != 1 || !strings.Contains(injsBDone[0].Body, "marked done") {
		t.Fatalf("expected urgent marked-done injection for running wb, got %+v (err=%v)", injsBDone, err)
	}

	// stale-blk should have been pruned to done by include_blocked=true.
	blkSess, err := st.GetSession("stale-blk")
	if err != nil {
		t.Fatal(err)
	}
	if blkSess.Status != model.StatusDone {
		t.Fatalf("expected stale-blk pruned to done with include_blocked=true, got %q", blkSess.Status)
	}
}

func TestAwaitingApprovalSnapshotDetailAndRecordEvidenceRefresh(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(filepath.Join(t.TempDir(), "awaiting-approval.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()
	t.Setenv("ANTIGRAVITY_LS_ADDRESS", "")
	t.Setenv("ANTIGRAVITY_CSRF_TOKEN", "")

	repoDir := initTestGitRepo(t)
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:    "sess-await-1",
		RepoRoot:     repoDir,
		WorktreePath: repoDir,
		Branch:       "main",
		Status:       model.StatusImplementing,
	}); err != nil {
		t.Fatal(err)
	}

	// Lock a goal with 1 command obligation, 1 self-check browser obligation, and 1 independent-producer review obligation.
	lockArgs, _ := json.Marshal(map[string]any{
		"goal_id":       "goal-await-1",
		"session_id":    "sess-await-1",
		"repo_root":     repoDir,
		"worktree_path": repoDir,
		"branch":        "main",
		"summary":       "Awaiting approval propagation test",
		"assurance":     "local",
		"basis": []map[string]any{
			{"id": "B01", "kind": "requirement", "origin": "explicit", "text": "README check passes"},
			{"id": "B02", "kind": "acceptance-criterion", "origin": "explicit", "text": "Browser self-check passes"},
			{"id": "B03", "kind": "acceptance-criterion", "origin": "explicit", "text": "Independent operator review approved"},
		},
		"obligations": []map[string]any{
			{
				"id":               "OBL-CMD",
				"basis_ids":        []string{"B01"},
				"summary":          "Check README content",
				"expected_result":  "README contains traceknot",
				"risk_level":       "R1",
				"mandatory":        true,
				"exec_kind":        "command",
				"min_independence": "separate-verification-context",
				"executable":       "grep",
				"argv":             []string{"-q", "traceknot", "README.md"},
			},
			{
				"id":               "OBL-BRW",
				"basis_ids":        []string{"B02"},
				"summary":          "Self-check browser smoke",
				"expected_result":  "Board renders cleanly",
				"risk_level":       "R1",
				"mandatory":        true,
				"exec_kind":        "browser",
				"min_independence": "self-check",
			},
			{
				"id":               "OBL-REV",
				"basis_ids":        []string{"B03"},
				"summary":          "Operator independent sign-off",
				"expected_result":  "Operator approves release",
				"risk_level":       "R2",
				"mandatory":        true,
				"exec_kind":        "review",
				"min_independence": "independent-producer",
			},
		},
	})

	snapArgs, _ := json.Marshal(map[string]any{"repo_root": repoDir})
	setupResps := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"coord_goal_lock","arguments":` + string(lockArgs) + `}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"coord_goal_verify","arguments":{"goal_id":"goal-await-1"}}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"coord_app_snapshot","arguments":` + string(snapArgs) + `}}`,
	})
	for i, r := range setupResps {
		if tr := decodeToolResult(t, r); tr.IsError {
			t.Fatalf("setup call %d failed: %+v", i, tr)
		}
	}

	// Before recording OBL-BRW evidence, OBL-BRW (self-check) is still unmet -> awaiting_approval MUST be false.
	var snapBefore boardSnapshot
	rawBefore, _ := json.Marshal(decodeToolResult(t, setupResps[2]).StructuredContent)
	if err := json.Unmarshal(rawBefore, &snapBefore); err != nil {
		t.Fatal(err)
	}
	if len(snapBefore.Goals) != 1 || snapBefore.Goals[0].AwaitingApproval {
		t.Fatalf("expected awaiting_approval=false while self-check OBL-BRW is still unmet, got %+v", snapBefore.Goals)
	}

	// Record external self-check evidence for OBL-BRW via coord_goal_record_evidence (no re-verify call!).
	// toolGoalRecordEvidence must best-effort re-evaluate from latest run so awaiting_approval flips to true immediately.
	recEvArgs, _ := json.Marshal(map[string]any{
		"goal_id":           "goal-await-1",
		"session_id":        "sess-await-1",
		"obligation_id":     "OBL-BRW",
		"producer_kind":     "self",
		"producer_identity": "agent-browser-check",
		"independence":      "self-check",
		"exec_kind":         "browser",
		"exec_identity":     "playwright-smoke",
		"exit_status":       "passed",
		"verdict":           "PASS",
		"summary":           "Board rendered with 0 console errors",
	})
	afterResps := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"coord_goal_record_evidence","arguments":` + string(recEvArgs) + `}}`,
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"coord_app_snapshot","arguments":` + string(snapArgs) + `}}`,
		`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"coord_app_session_detail","arguments":{"session_id":"sess-await-1","goal_id":"goal-await-1"}}}`,
	})
	for i, r := range afterResps {
		if tr := decodeToolResult(t, r); tr.IsError {
			t.Fatalf("after call %d failed: %+v", i, tr)
		}
	}

	// 1. Verify boardSnapshot.Goals exposes awaiting_approval=true and awaiting_approval_ids=["OBL-REV"].
	var snapAfter boardSnapshot
	rawAfter, _ := json.Marshal(decodeToolResult(t, afterResps[1]).StructuredContent)
	if err := json.Unmarshal(rawAfter, &snapAfter); err != nil {
		t.Fatal(err)
	}
	if len(snapAfter.Goals) != 1 {
		t.Fatalf("expected 1 goal in snapshot, got %d", len(snapAfter.Goals))
	}
	gs := snapAfter.Goals[0]
	if !gs.AwaitingApproval || len(gs.AwaitingApprovalIDs) != 1 || gs.AwaitingApprovalIDs[0] != "OBL-REV" || gs.PassedCount != 3 || gs.MandatoryCount != 4 {
		t.Fatalf("expected boardSnapshot goal awaiting_approval=true (3/4 passed incl. auto hardcoding audit, [OBL-REV]), got %+v", gs)
	}

	// 2. Verify coord_app_session_detail exposes awaiting_approval=true and awaiting_approval_ids=["OBL-REV"] in DeliveryGate.
	var detail appSessionDetailOutput
	rawDetail, _ := json.Marshal(decodeToolResult(t, afterResps[2]).StructuredContent)
	if err := json.Unmarshal(rawDetail, &detail); err != nil {
		t.Fatal(err)
	}
	if len(detail.Goals) != 1 {
		t.Fatalf("expected 1 goal detail, got %d", len(detail.Goals))
	}
	dg := detail.Goals[0].DeliveryGate
	if !dg.AwaitingApproval || len(dg.AwaitingApprovalIDs) != 1 || dg.AwaitingApprovalIDs[0] != "OBL-REV" || dg.PassedCount != 3 || dg.MandatoryCount != 4 {
		t.Fatalf("expected session detail delivery_gate awaiting_approval=true (3/4 passed incl. auto hardcoding audit, [OBL-REV]), got %+v", dg)
	}
	if dg.Allowed {
		t.Fatalf("expected delivery_gate.allowed=false while awaiting operator approval, got true")
	}

	// Also verify canonical persisted goal in DB refreshed its last_verdict via ReevaluateFromLatestRun.
	persisted, err := traceknot.GetGoalByID(ctx, st, "goal-await-1")
	if err != nil {
		t.Fatal(err)
	}
	if persisted.LastVerdict != traceknot.VerdictIncomplete {
		t.Fatalf("expected canonical last_verdict=INCOMPLETE, got %q", persisted.LastVerdict)
	}
}

func TestV031ReposDiscoveryCardEnrichmentRecencyAndFilterPreservation(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(filepath.Join(t.TempDir(), "v031.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()
	t.Setenv("ANTIGRAVITY_LS_ADDRESS", "")
	t.Setenv("ANTIGRAVITY_CSRF_TOKEN", "")
	t.Setenv("COORD_OPERATOR_PUB", "")

	repoActive := initTestGitRepo(t)
	repoGoalOnly := "/tmp/nonexistent-oss-goal-only-repo"
	repoDecisionOnly := "/tmp/nonexistent-oss-decision-only-repo"

	// Seed 3 sessions in repoActive testing session_label priority:
	// 1. titled session -> Title wins
	// 2. untitled session with goal -> truncated goal summary wins
	// 3. untitled session without goal, with branch -> Branch wins
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:    "sess-titled-1111",
		RepoRoot:     repoActive,
		WorktreePath: repoActive,
		Branch:       "feat/titled",
		Status:       model.StatusImplementing,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.UpdateSessionRuntimeState("sess-titled-1111", "Release Checklist Session", "RUN_STATE_IDLE", time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID:    "sess-branch-2222",
		RepoRoot:     repoActive,
		WorktreePath: repoActive,
		Branch:       "feat/branch-fallback",
		Status:       model.StatusImplementing,
	}); err != nil {
		t.Fatal(err)
	}

	// Lock a goal ONLY in repoGoalOnly (no session in repoGoalOnly!) with a long summary (>64 chars) to verify truncation + repo discovery.
	longSummary := "Implement comprehensive multi-repository decision queue filtering and enrichment across control room snapshots"
	if _, err := traceknot.LockGoal(ctx, st, traceknot.GoalContract{
		GoalID:    "goal-only-repo-1",
		SessionID: "sess-goal-only-3333",
		RepoRoot:  repoGoalOnly,
		Branch:    "main",
		Summary:   longSummary,
		Assurance: traceknot.AssuranceLocal,
		Basis:     []traceknot.BasisItem{{ID: "B01", Kind: "requirement", Origin: "explicit", Text: "review required"}},
		Obligations: []traceknot.Obligation{
			{
				ID:              "OBL-R",
				BasisIDs:        []string{"B01"},
				Summary:         "Independent sign-off",
				ExpectedResult:  "Operator approves",
				RiskLevel:       traceknot.RiskR2,
				Mandatory:       true,
				ExecKind:        traceknot.ExecKindReview,
				MinIndependence: traceknot.IndIndependentProduce,
			},
		},
	}); err != nil {
		t.Fatal(err)
	}

	// Also lock a goal in repoActive so we can test filter preservation on coord_app_unlock_goal and recency ordering.
	if _, err := traceknot.LockGoal(ctx, st, traceknot.GoalContract{
		GoalID:       "goal-active-1",
		SessionID:    "sess-titled-1111",
		RepoRoot:     repoActive,
		WorktreePath: repoActive,
		Branch:       "feat/titled",
		Summary:      "Active repo goal",
		Assurance:    traceknot.AssuranceLocal,
		Basis:        []traceknot.BasisItem{{ID: "B01", Kind: "requirement", Origin: "explicit", Text: "review"}},
		Obligations: []traceknot.Obligation{
			{
				ID:              "OBL-ACT",
				BasisIDs:        []string{"B01"},
				Summary:         "Approve active change",
				ExpectedResult:  "Approved",
				RiskLevel:       traceknot.RiskR2,
				Mandatory:       true,
				ExecKind:        traceknot.ExecKindReview,
				MinIndependence: traceknot.IndIndependentProduce,
			},
		},
	}); err != nil {
		t.Fatal(err)
	}

	pol, err := policy.New(st, policy.Config{})
	if err != nil {
		t.Fatal(err)
	}

	// Create a decision ONLY in repoDecisionOnly (no session or goal there!) to verify snap.Repos includes it.
	if _, _, err := pol.UpsertOrRefreshDecision(ctx, model.DecisionCard{
		Kind:         "L3_MUTATION_APPROVAL",
		Tier:         "L3",
		RepoUID:      repoDecisionOnly,
		SessionID:    "sess-dec-only-44445555",
		DiffTreeHash: "hash-dec-only",
		Title:        "Deploy decision-only repo",
	}, 45*time.Minute); err != nil {
		t.Fatal(err)
	}

	// Create a policy decision in repoActive for sess-branch-2222, then sleep briefly and bump it via UpsertOrRefreshDecision
	// so hit_count=2 and updated_at is strictly newer than goal-active-1's updated_at.
	c1, _, err := pol.UpsertOrRefreshDecision(ctx, model.DecisionCard{
		Kind:         "L3_MUTATION_APPROVAL",
		Tier:         "L3",
		RepoUID:      repoActive,
		SessionID:    "sess-branch-2222",
		DiffTreeHash: "hash-bump-1",
		Title:        "Force push branch",
	}, 45*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(15 * time.Millisecond)
	bumped, refreshed, err := pol.UpsertOrRefreshDecision(ctx, model.DecisionCard{
		Kind:         "L3_MUTATION_APPROVAL",
		Tier:         "L3",
		RepoUID:      repoActive,
		SessionID:    "sess-branch-2222",
		DiffTreeHash: "hash-bump-1",
		Title:        "Force push branch",
	}, 45*time.Minute)
	if err != nil || !refreshed || bumped.DecisionID != c1.DecisionID || bumped.HitCount != 2 {
		t.Fatalf("expected bumped decision with hit_count=2, got card=%+v refreshed=%v err=%v", bumped, refreshed, err)
	}

	// 1. Unfiltered snapshot: snap.Repos must include all 3 repos (session, goal-only, decision-only).
	unfilteredResp := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"coord_app_snapshot","arguments":{}}}`,
	})
	var snapAll boardSnapshot
	rawAll, _ := json.Marshal(decodeToolResult(t, unfilteredResp[0]).StructuredContent)
	if err := json.Unmarshal(rawAll, &snapAll); err != nil {
		t.Fatal(err)
	}
	for _, wantRepo := range []string{repoActive, repoGoalOnly, repoDecisionOnly} {
		if !containsString(snapAll.Repos, wantRepo) {
			t.Fatalf("expected snap.Repos to include %q, got %+v", wantRepo, snapAll.Repos)
		}
	}

	// Check enrichment fields across all 4 cards (repo_name, session_label, hit_count, expires_at) & recency ordering.
	if len(snapAll.Decisions) < 4 {
		t.Fatalf("expected at least 4 pending decisions, got %d: %+v", len(snapAll.Decisions), snapAll.Decisions)
	}
	// The most recently bumped decision (bumped.DecisionID) MUST be first!
	if snapAll.Decisions[0].DecisionID != bumped.DecisionID {
		t.Fatalf("expected bumped decision %q at index 0 by recency, got %q", bumped.DecisionID, snapAll.Decisions[0].DecisionID)
	}
	if snapAll.Decisions[0].HitCount != 2 || snapAll.Decisions[0].ExpiresAt == nil || snapAll.Decisions[0].ExpiresAt.IsZero() {
		t.Fatalf("expected hit_count=2 and non-zero expires_at on bumped decision, got %+v", snapAll.Decisions[0])
	}
	if snapAll.Decisions[0].RepoName != filepath.Base(repoActive) || snapAll.Decisions[0].SessionLabel != "feat/branch-fallback" {
		t.Fatalf("expected repo_name=%q and branch session_label, got repo_name=%q session_label=%q",
			filepath.Base(repoActive), snapAll.Decisions[0].RepoName, snapAll.Decisions[0].SessionLabel)
	}

	cardsByID := make(map[string]boardDecisionCard, len(snapAll.Decisions))
	for _, dc := range snapAll.Decisions {
		cardsByID[dc.DecisionID] = dc
	}
	if actObl, ok := cardsByID["tk-obl:goal-active-1:OBL-ACT"]; !ok || actObl.SessionLabel != "Release Checklist Session" || actObl.RepoName != filepath.Base(repoActive) {
		t.Fatalf("expected titled session_label on active goal obligation card, got %+v", actObl)
	}
	if goObl, ok := cardsByID["tk-obl:goal-only-repo-1:OBL-R"]; !ok || goObl.RepoName != "nonexistent-oss-goal-only-repo" || !strings.HasSuffix(goObl.SessionLabel, "…") || len([]rune(goObl.SessionLabel)) > 64 {
		t.Fatalf("expected truncated goal summary session_label and repo_name on goal-only card, got %+v", goObl)
	}
	foundDecOnly := false
	for _, dc := range snapAll.Decisions {
		if dc.RepoUID == repoDecisionOnly {
			foundDecOnly = true
			if dc.RepoName != "nonexistent-oss-decision-only-repo" || dc.SessionLabel != "sess-dec" {
				t.Fatalf("expected short session_id fallback and repo_name on decision-only card, got %+v", dc)
			}
		}
	}
	if !foundDecOnly {
		t.Fatalf("missing decision-only repo card in unfiltered snapshot")
	}

	// 2. Mutating decision, goal, note, kill-switch, and prune with repo_root MUST preserve FilterRepo and complete snap.Repos!
	resolveArgs, _ := json.Marshal(map[string]any{
		"decision_id":             bumped.DecisionID,
		"verdict":                 "rejected",
		"expected_diff_tree_hash": "hash-bump-1",
		"note":                    "blocked in test",
		"repo_root":               repoActive,
	})
	unlockArgs, _ := json.Marshal(map[string]any{
		"goal_id":   "goal-active-1",
		"reason":    "done testing",
		"repo_root": repoActive,
	})
	addNoteArgs, _ := json.Marshal(map[string]any{
		"session_id": "sess-titled-1111",
		"note":       "filtered note",
		"repo_root":  repoActive,
	})
	ksArgs, _ := json.Marshal(map[string]any{
		"level":     1,
		"reason":    "filtered ks",
		"repo_root": repoActive,
	})
	pruneArgs, _ := json.Marshal(map[string]any{
		"stale_minutes": 20,
		"repo_root":     repoActive,
	})
	mutResps := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"coord_app_resolve_decision","arguments":` + string(resolveArgs) + `}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"coord_app_unlock_goal","arguments":` + string(unlockArgs) + `}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"coord_app_add_note","arguments":` + string(addNoteArgs) + `}}`,
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"coord_app_set_kill_switch","arguments":` + string(ksArgs) + `}}`,
		`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"coord_app_prune_stale","arguments":` + string(pruneArgs) + `}}`,
	})
	for i, r := range mutResps {
		tr := decodeToolResult(t, r)
		if tr.IsError {
			t.Fatalf("mutation %d failed: %+v", i, tr)
		}
		var sp boardSnapshot
		rawSP, _ := json.Marshal(tr.StructuredContent)
		if err := json.Unmarshal(rawSP, &sp); err != nil {
			t.Fatal(err)
		}
		if sp.FilterRepo != repoActive {
			t.Fatalf("mutation %d lost FilterRepo: got %q want %q", i, sp.FilterRepo, repoActive)
		}
		for _, wantRepo := range []string{repoActive, repoGoalOnly, repoDecisionOnly} {
			if !containsString(sp.Repos, wantRepo) {
				t.Fatalf("mutation %d missing %q in snap.Repos: %+v", i, wantRepo, sp.Repos)
			}
		}
	}

	// 3. coord_app_waive_conflict and coord_app_release_lock with explicit filter_repo:"" MUST preserve All Repos view
	// (not clobber FilterRepo to the target lock/waiver's repo_root), while omitting filter_repo falls back to repo_root.
	if _, err := st.AcquireResourceLock(repoActive, "deploy:test", "sess-titled-1111", "lock test", 60*time.Second); err != nil {
		t.Fatal(err)
	}
	waiveAllReposArgs, _ := json.Marshal(map[string]any{
		"repo_root":   repoActive,
		"session_a":   "sess-titled-1111",
		"session_b":   "sess-branch-2222",
		"path_prefix": "README.md",
		"reason":      "all-repos view test",
		"filter_repo": "",
	})
	releaseAllReposArgs, _ := json.Marshal(map[string]any{
		"repo_root":   repoActive,
		"resource":    "deploy:test",
		"filter_repo": "",
	})
	filterResps := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"coord_app_waive_conflict","arguments":` + string(waiveAllReposArgs) + `}}`,
		`{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"coord_app_release_lock","arguments":` + string(releaseAllReposArgs) + `}}`,
	})
	for i, r := range filterResps {
		tr := decodeToolResult(t, r)
		if tr.IsError {
			t.Fatalf("all-repos filter_repo call %d failed: %+v", i, tr)
		}
		var sp boardSnapshot
		rawSP, _ := json.Marshal(tr.StructuredContent)
		if err := json.Unmarshal(rawSP, &sp); err != nil {
			t.Fatal(err)
		}
		if sp.FilterRepo != "" {
			t.Fatalf("call %d clobbered All Repos view: got FilterRepo=%q, want empty", i, sp.FilterRepo)
		}
		// Must still include decisions from repoDecisionOnly (other repo did NOT vanish!).
		hasOtherRepoDecision := false
		for _, dc := range sp.Decisions {
			if dc.RepoUID == repoDecisionOnly {
				hasOtherRepoDecision = true
				break
			}
		}
		if !hasOtherRepoDecision {
			t.Fatalf("call %d dropped other-repo decision under filter_repo:\"\": %+v", i, sp.Decisions)
		}
	}
}

func TestV031CrossRepoPendingDecisionCounts(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(filepath.Join(t.TempDir(), "cross-repo-counts.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()
	t.Setenv("ANTIGRAVITY_LS_ADDRESS", "")
	t.Setenv("ANTIGRAVITY_CSRF_TOKEN", "")
	t.Setenv("COORD_OPERATOR_PUB", "")

	repoA := "/tmp/nonexistent-oss-repo-a"
	repoB := "/tmp/nonexistent-oss-repo-b"
	repoC := "/tmp/nonexistent-oss-repo-c-empty"

	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID: "sess-a-1",
		RepoRoot:  repoA,
		Branch:    "feat/a",
		Status:    model.StatusImplementing,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID: "sess-b-1",
		RepoRoot:  repoB,
		Branch:    "feat/b",
		Status:    model.StatusImplementing,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID: "sess-b-2",
		RepoRoot:  repoB,
		Branch:    "feat/b2",
		Status:    model.StatusAnalyzing,
	}); err != nil {
		t.Fatal(err)
	}

	pol, err := policy.New(st, policy.Config{})
	if err != nil {
		t.Fatal(err)
	}

	// Repo A: 1 pending native L3 decision + 1 already-rejected decision (must NOT be counted as pending).
	if _, _, err := pol.UpsertOrRefreshDecision(ctx, model.DecisionCard{
		Kind:         "L3_MUTATION_APPROVAL",
		Tier:         "L3",
		RepoUID:      repoA,
		SessionID:    "sess-a-1",
		DiffTreeHash: "hash-a-pending",
		Title:        "Repo A pending L3",
	}, 45*time.Minute); err != nil {
		t.Fatal(err)
	}
	resolvedA, _, err := pol.UpsertOrRefreshDecision(ctx, model.DecisionCard{
		Kind:         "L3_MUTATION_APPROVAL",
		Tier:         "L3",
		RepoUID:      repoA,
		SessionID:    "sess-a-1",
		DiffTreeHash: "hash-a-rejected",
		Title:        "Repo A already rejected",
	}, 45*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pol.ResolveDecision(ctx, policy.ResolveDecisionRequest{
		DecisionID:           resolvedA.DecisionID,
		Status:               "rejected",
		ExpectedDiffTreeHash: "hash-a-rejected",
		LocalHumanUI:         true,
	}); err != nil {
		t.Fatal(err)
	}

	// Repo B: 1 pending native L3 decision + 1 Traceknot pending obligation + 1 escalated thread = 3?
	// Let's seed exactly 2 pending in Repo B (1 native L3 + 1 Traceknot obligation) -> total 3 across A+B,
	// plus test adding an escalated thread in Repo B -> total 4 across A+B!
	if _, _, err := pol.UpsertOrRefreshDecision(ctx, model.DecisionCard{
		Kind:         "L3_MUTATION_APPROVAL",
		Tier:         "L3",
		RepoUID:      repoB,
		SessionID:    "sess-b-1",
		DiffTreeHash: "hash-b-pending",
		Title:        "Repo B pending L3",
	}, 45*time.Minute); err != nil {
		t.Fatal(err)
	}
	if _, err := traceknot.LockGoal(ctx, st, traceknot.GoalContract{
		GoalID:    "goal-b-1",
		SessionID: "sess-b-1",
		RepoRoot:  repoB,
		Branch:    "feat/b",
		Summary:   "Repo B goal requiring review",
		Assurance: traceknot.AssuranceLocal,
		Basis:     []traceknot.BasisItem{{ID: "B01", Kind: "requirement", Origin: "explicit", Text: "review"}},
		Obligations: []traceknot.Obligation{
			{
				ID:              "OBL-B1",
				BasisIDs:        []string{"B01"},
				Summary:         "Repo B independent approval",
				ExpectedResult:  "Approved",
				RiskLevel:       traceknot.RiskR2,
				Mandatory:       true,
				ExecKind:        traceknot.ExecKindReview,
				MinIndependence: traceknot.IndIndependentProduce,
			},
		},
	}); err != nil {
		t.Fatal(err)
	}

	checkSnapshotCounts := func(id int, filterRepo string, wantPending, wantGlobal, wantOther int) {
		t.Helper()
		args, _ := json.Marshal(map[string]any{"repo_root": filterRepo})
		resps := runRPC(t, st, []string{
			`{"jsonrpc":"2.0","id":` + strconv.Itoa(id) + `,"method":"tools/call","params":{"name":"coord_app_snapshot","arguments":` + string(args) + `}}`,
		})
		tr := decodeToolResult(t, resps[0])
		if tr.IsError {
			t.Fatalf("snapshot(%q) failed: %+v", filterRepo, tr)
		}
		var snap boardSnapshot
		raw, _ := json.Marshal(tr.StructuredContent)
		if err := json.Unmarshal(raw, &snap); err != nil {
			t.Fatal(err)
		}
		if snap.Summary.PendingDecisions != wantPending ||
			snap.Summary.GlobalPendingDecisions != wantGlobal ||
			snap.Summary.OtherReposPendingDecisions != wantOther {
			t.Fatalf("snapshot(%q) counts = (pending=%d, global=%d, other=%d), want (%d, %d, %d)",
				filterRepo,
				snap.Summary.PendingDecisions, snap.Summary.GlobalPendingDecisions, snap.Summary.OtherReposPendingDecisions,
				wantPending, wantGlobal, wantOther,
			)
		}
	}

	// Case 1: Filtered to Repo A -> 1 in A, 3 global, 2 in other repos (B).
	checkSnapshotCounts(1, repoA, 1, 3, 2)
	// Case 2: Filtered to empty Repo C (0 sessions, 0 decisions) -> 0 in C, 3 global, 3 in other repos.
	checkSnapshotCounts(2, repoC, 0, 3, 3)
	// Case 3: Unfiltered All Repos ("") -> 3 pending, 3 global, 0 in other repos.
	checkSnapshotCounts(3, "", 3, 3, 0)

	// Case 4: Add an escalated thread in Repo B -> Repo A sees (1, 4, 3), empty Repo C sees (0, 4, 4), All Repos sees (4, 4, 0).
	openRes, err := st.OpenOrAdvanceCoordination(store.CoordRequest{
		RepoRoot:         repoB,
		InitiatorSession: "sess-b-1",
		TargetSession:    "sess-b-2",
		Intent:           "split",
		Payload:          json.RawMessage(`{"paths":["pkg/x.go"]}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.CommitCoordination(store.CommitRequest{
		ThreadID:          openRes.Thread.ThreadID,
		ActorSession:      "sess-b-1",
		Agreed:            false,
		EscalationSummary: "Conflict escalation in repo B",
	}); err != nil {
		t.Fatal(err)
	}

	checkSnapshotCounts(4, repoA, 1, 4, 3)
	checkSnapshotCounts(5, repoC, 0, 4, 4)
	checkSnapshotCounts(6, "", 4, 4, 0)
}

func TestV032GoalLockAutoFinalAuditDefaultsAndReleaseEnforcement(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "v032-auto-audit.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()

	repoDir := initTestGitRepo(t)
	baseBasis := []map[string]any{
		{"id": "B01", "kind": "requirement", "origin": "explicit", "text": "README check passes"},
	}
	baseObls := []map[string]any{
		{
			"id":               "OBL-CMD",
			"basis_ids":        []string{"B01"},
			"summary":          "Check README content",
			"expected_result":  "README contains traceknot",
			"risk_level":       "R1",
			"mandatory":        true,
			"exec_kind":        "command",
			"min_independence": "separate-verification-context",
			"executable":       "grep",
			"argv":             []string{"-q", "traceknot", "README.md"},
		},
	}

	// 1. Local default (auto_final_audit omitted) -> injects OBL-AUTO-HARDCODING-AUDIT, NOT OBL-AUTO-ADVERSARIAL-ZT-QA.
	localDefaultArgs, _ := json.Marshal(map[string]any{
		"goal_id":       "goal-local-default",
		"session_id":    "sess-local-default",
		"repo_root":     repoDir,
		"worktree_path": repoDir,
		"branch":        "main",
		"summary":       "Local default auto final audit",
		"assurance":     "local",
		"basis":         baseBasis,
		"obligations":   baseObls,
	})
	// 2. Local with explicit auto_final_audit=false -> skips auto-injected obligations.
	localOptOutArgs, _ := json.Marshal(map[string]any{
		"goal_id":          "goal-local-optout",
		"session_id":       "sess-local-optout",
		"repo_root":        repoDir,
		"worktree_path":    repoDir,
		"branch":           "main",
		"summary":          "Local opt-out auto final audit",
		"assurance":        "local",
		"auto_final_audit": false,
		"basis":            baseBasis,
		"obligations":      baseObls,
	})
	// 3. Release with explicit auto_final_audit=false -> ALWAYS enforces BOTH OBL-AUTO-HARDCODING-AUDIT & OBL-AUTO-ADVERSARIAL-ZT-QA.
	releaseForcedArgs, _ := json.Marshal(map[string]any{
		"goal_id":          "goal-release-forced",
		"session_id":       "sess-release-forced",
		"repo_root":        repoDir,
		"worktree_path":    repoDir,
		"branch":           "main",
		"summary":          "Release always enforces auto final audit",
		"assurance":        "release",
		"auto_final_audit": false,
		"basis":            baseBasis,
		"obligations":      baseObls,
	})

	resps := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"coord_goal_lock","arguments":` + string(localDefaultArgs) + `}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"coord_goal_lock","arguments":` + string(localOptOutArgs) + `}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"coord_goal_lock","arguments":` + string(releaseForcedArgs) + `}}`,
	})

	hasObl := func(g traceknot.GoalContract, id string) bool {
		for _, ob := range g.Obligations {
			if ob.ID == id {
				return true
			}
		}
		return false
	}

	var gLocalDef, gLocalOptOut, gRelease traceknot.GoalContract
	for i, dst := range []*traceknot.GoalContract{&gLocalDef, &gLocalOptOut, &gRelease} {
		tr := decodeToolResult(t, resps[i])
		if tr.IsError {
			t.Fatalf("goal lock %d failed: %+v", i, tr)
		}
		if err := json.Unmarshal([]byte(tr.Content[0].Text), dst); err != nil {
			t.Fatal(err)
		}
	}

	if !hasObl(gLocalDef, traceknot.OblIDAutoHardcodingAudit) || hasObl(gLocalDef, traceknot.OblIDAutoAdversarialZTQA) {
		t.Fatalf("local default should inject only %s, got %+v", traceknot.OblIDAutoHardcodingAudit, gLocalDef.Obligations)
	}
	if hasObl(gLocalOptOut, traceknot.OblIDAutoHardcodingAudit) || hasObl(gLocalOptOut, traceknot.OblIDAutoAdversarialZTQA) {
		t.Fatalf("local auto_final_audit=false should skip auto obligations, got %+v", gLocalOptOut.Obligations)
	}
	if !hasObl(gRelease, traceknot.OblIDAutoHardcodingAudit) || !hasObl(gRelease, traceknot.OblIDAutoAdversarialZTQA) {
		t.Fatalf("release assurance MUST force both %s and %s even with auto_final_audit=false, got %+v",
			traceknot.OblIDAutoHardcodingAudit, traceknot.OblIDAutoAdversarialZTQA, gRelease.Obligations)
	}
}

func TestV032ControlRoomApprovalWakeupTriggersAndBatching(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(filepath.Join(t.TempDir(), "v032-wakeups.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()
	// Keep ANTIGRAVITY_LS_ADDRESS empty so wakeups stay deterministically "queued" (pending in wakeup_events) without invoking agentapi.
	t.Setenv("ANTIGRAVITY_LS_ADDRESS", "")
	t.Setenv("ANTIGRAVITY_CSRF_TOKEN", "")
	t.Setenv("COORD_OPERATOR_PUB", "")

	repoDir := initTestGitRepo(t)
	for _, sid := range []string{"sess-wk-a", "sess-wk-b"} {
		if _, err := st.UpsertSession(model.SessionRecord{
			SessionID:    sid,
			RepoRoot:     repoDir,
			WorktreePath: repoDir,
			Branch:       "main",
			Status:       model.StatusImplementing,
		}); err != nil {
			t.Fatal(err)
		}
	}

	// Lock goal with 1 command obligation + 2 independent review obligations (OBL-R1, OBL-R2) to test multi-approval batching.
	lockArgs, _ := json.Marshal(map[string]any{
		"goal_id":          "goal-wk-batch",
		"session_id":       "sess-wk-a",
		"repo_root":        repoDir,
		"worktree_path":    repoDir,
		"branch":           "main",
		"summary":          "Batching wakeup test goal",
		"assurance":        "local",
		"auto_final_audit": false,
		"basis": []map[string]any{
			{"id": "B01", "kind": "requirement", "origin": "explicit", "text": "README check"},
			{"id": "B02", "kind": "acceptance-criterion", "origin": "explicit", "text": "Review 1"},
			{"id": "B03", "kind": "acceptance-criterion", "origin": "explicit", "text": "Review 2"},
		},
		"obligations": []map[string]any{
			{
				"id":               "OBL-CMD",
				"basis_ids":        []string{"B01"},
				"summary":          "Check README",
				"expected_result":  "README contains traceknot",
				"risk_level":       "R1",
				"mandatory":        true,
				"exec_kind":        "command",
				"min_independence": "separate-verification-context",
				"executable":       "grep",
				"argv":             []string{"-q", "traceknot", "README.md"},
			},
			{
				"id":               "OBL-R1",
				"basis_ids":        []string{"B02"},
				"summary":          "Security review",
				"expected_result":  "Approved",
				"risk_level":       "R2",
				"mandatory":        true,
				"exec_kind":        "review",
				"min_independence": "independent-producer",
			},
			{
				"id":               "OBL-R2",
				"basis_ids":        []string{"B03"},
				"summary":          "UX review",
				"expected_result":  "Approved",
				"risk_level":       "R2",
				"mandatory":        true,
				"exec_kind":        "review",
				"min_independence": "independent-producer",
			},
		},
	})
	setupResps := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"coord_goal_lock","arguments":` + string(lockArgs) + `}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"coord_goal_verify","arguments":{"goal_id":"goal-wk-batch"}}}`,
	})
	for i, r := range setupResps {
		if tr := decodeToolResult(t, r); tr.IsError {
			t.Fatalf("setup call %d failed: %+v", i, tr)
		}
	}
	g, err := traceknot.GetGoalByID(ctx, st, "goal-wk-batch")
	if err != nil {
		t.Fatal(err)
	}

	countControlRoomWakeups := func(prefix, recipient string) int {
		t.Helper()
		var n int
		if err := st.DB().QueryRowContext(ctx,
			`SELECT COUNT(1) FROM wakeup_events WHERE sender_session = ? AND thread_id LIKE ? AND recipient_session = ? AND status = ?`,
			wakeup.ControlRoomSender, wakeup.ControlRoomThreadPrefix+prefix+"%", recipient, wakeup.StatusPending,
		).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}

	// 1. Approve 1st of 2 pending review obligations -> skipped: more_approvals_pending, 0 wakeup events!
	approve1Args, _ := json.Marshal(map[string]any{
		"goal_id":              "goal-wk-batch",
		"obligation_id":        "OBL-R1",
		"expected_snapshot_id": g.LastSnapshotID,
		"repo_root":            repoDir,
	})
	// 2. Approve 2nd of 2 -> PASS -> queued, 1 control-room:obl:... wakeup event!
	approve2Args, _ := json.Marshal(map[string]any{
		"goal_id":              "goal-wk-batch",
		"obligation_id":        "OBL-R2",
		"expected_snapshot_id": g.LastSnapshotID,
		"repo_root":            repoDir,
	})
	approveResps := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"coord_app_approve_obligation","arguments":` + string(approve1Args) + `}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"coord_app_approve_obligation","arguments":` + string(approve2Args) + `}}`,
	})

	var snap1, snap2 boardSnapshot
	raw1, _ := json.Marshal(decodeToolResult(t, approveResps[0]).StructuredContent)
	if err := json.Unmarshal(raw1, &snap1); err != nil {
		t.Fatal(err)
	}
	if snap1.LastActionWakeup == nil || snap1.LastActionWakeup.Status != wakeup.StatusSkipped || snap1.LastActionWakeup.SkipReason != "more_approvals_pending" {
		t.Fatalf("expected 1st approval skipped: more_approvals_pending, got %+v", snap1.LastActionWakeup)
	}
	if n := countControlRoomWakeups("obl:goal-wk-batch:OBL-R1", "sess-wk-a"); n != 0 {
		t.Fatalf("expected 0 wakeup events for batched 1st approval, got %d", n)
	}

	raw2, _ := json.Marshal(decodeToolResult(t, approveResps[1]).StructuredContent)
	if err := json.Unmarshal(raw2, &snap2); err != nil {
		t.Fatal(err)
	}
	if snap2.LastActionWakeup == nil || snap2.LastActionWakeup.Status != "queued" || snap2.LastActionWakeup.EventID == "" {
		t.Fatalf("expected 2nd approval to queue wakeup, got %+v", snap2.LastActionWakeup)
	}
	if n := countControlRoomWakeups("obl:goal-wk-batch:OBL-R2", "sess-wk-a"); n != 1 {
		t.Fatalf("expected 1 control-room:obl wakeup event after final approval, got %d", n)
	}

	// 3. Record open defect on goal-wk-batch, then accept risk -> queued control-room:risk:... wakeup event!
	defResp := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"coord_goal_record_defect","arguments":{"defect_id":"DEF-WK-1","goal_id":"goal-wk-batch","summary":"Minor UI nit","severity":"S3","priority":"P2"}}}`,
	})
	if tr := decodeToolResult(t, defResp[0]); tr.IsError {
		t.Fatalf("record defect failed: %+v", tr)
	}
	acceptRiskArgs, _ := json.Marshal(map[string]any{
		"goal_id":    "goal-wk-batch",
		"target_id":  "DEF-WK-1",
		"reason":     "Acceptable for local release",
		"mitigation": "Follow-up task logged",
		"repo_root":  repoDir,
	})
	riskResp := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"coord_app_accept_risk","arguments":` + string(acceptRiskArgs) + `}}`,
	})
	var snapRisk boardSnapshot
	rawRisk, _ := json.Marshal(decodeToolResult(t, riskResp[0]).StructuredContent)
	if err := json.Unmarshal(rawRisk, &snapRisk); err != nil {
		t.Fatal(err)
	}
	if snapRisk.LastActionWakeup == nil || snapRisk.LastActionWakeup.Status != "queued" {
		t.Fatalf("expected accept_risk to queue wakeup, got %+v", snapRisk.LastActionWakeup)
	}
	if n := countControlRoomWakeups("risk:goal-wk-batch:DEF-WK-1", "sess-wk-a"); n != 1 {
		t.Fatalf("expected 1 control-room:risk wakeup event, got %d", n)
	}

	// 4. Resolve L3 decision -> queued control-room:dec:... wakeup event!
	pol, err := policy.New(st, policy.Config{})
	if err != nil {
		t.Fatal(err)
	}
	l3Card, err := pol.CreateDecision(ctx, model.DecisionCard{
		Kind:         "L3_MUTATION_APPROVAL",
		Tier:         "L3",
		RepoUID:      repoDir,
		SessionID:    "sess-wk-a",
		DiffTreeHash: "ast-wk-1",
		Title:        "Approve deploy command",
	})
	if err != nil {
		t.Fatal(err)
	}
	resDecArgs, _ := json.Marshal(map[string]any{
		"decision_id":             l3Card.DecisionID,
		"verdict":                 "approved",
		"expected_diff_tree_hash": "ast-wk-1",
		"repo_root":               repoDir,
	})
	decResp := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"coord_app_resolve_decision","arguments":` + string(resDecArgs) + `}}`,
	})
	var snapDec boardSnapshot
	rawDec, _ := json.Marshal(decodeToolResult(t, decResp[0]).StructuredContent)
	if err := json.Unmarshal(rawDec, &snapDec); err != nil {
		t.Fatal(err)
	}
	if snapDec.LastActionWakeup == nil || snapDec.LastActionWakeup.Status != "queued" {
		t.Fatalf("expected resolve_decision to queue wakeup, got %+v", snapDec.LastActionWakeup)
	}
	if n := countControlRoomWakeups("dec:"+l3Card.DecisionID+":approved", "sess-wk-a"); n != 1 {
		t.Fatalf("expected 1 control-room:dec wakeup event, got %d", n)
	}

	// 5. Unlock goal -> queued control-room:unlock:... wakeup event!
	unlockArgs, _ := json.Marshal(map[string]any{
		"goal_id":   "goal-wk-batch",
		"reason":    "Scope revised",
		"repo_root": repoDir,
	})
	unlockResp := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"coord_app_unlock_goal","arguments":` + string(unlockArgs) + `}}`,
	})
	var snapUnlock boardSnapshot
	rawUnlock, _ := json.Marshal(decodeToolResult(t, unlockResp[0]).StructuredContent)
	if err := json.Unmarshal(rawUnlock, &snapUnlock); err != nil {
		t.Fatal(err)
	}
	if snapUnlock.LastActionWakeup == nil || snapUnlock.LastActionWakeup.Status != "queued" {
		t.Fatalf("expected unlock_goal to queue wakeup, got %+v", snapUnlock.LastActionWakeup)
	}
	if n := countControlRoomWakeups("unlock:goal-wk-batch:", "sess-wk-a"); n != 1 {
		t.Fatalf("expected 1 control-room:unlock wakeup event, got %d", n)
	}

	// 6. Resolve escalated thread -> queues wakeup for BOTH initiator and target peers!
	openRes, err := st.OpenOrAdvanceCoordination(store.CoordRequest{
		RepoRoot:         repoDir,
		InitiatorSession: "sess-wk-a",
		TargetSession:    "sess-wk-b",
		Intent:           "split",
		Payload:          json.RawMessage(`{"paths":["README.md"]}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.CommitCoordination(store.CommitRequest{
		ThreadID:          openRes.Thread.ThreadID,
		ActorSession:      "sess-wk-a",
		Agreed:            false,
		EscalationSummary: "Need operator ruling",
	}); err != nil {
		t.Fatal(err)
	}
	resThrArgs, _ := json.Marshal(map[string]any{
		"thread_id":  openRes.Thread.ThreadID,
		"resolution": "agreed",
		"note":       "sess-wk-a owns README.md",
		"repo_root":  repoDir,
	})
	thrResp := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"coord_app_resolve_thread","arguments":` + string(resThrArgs) + `}}`,
	})
	var snapThr boardSnapshot
	rawThr, _ := json.Marshal(decodeToolResult(t, thrResp[0]).StructuredContent)
	if err := json.Unmarshal(rawThr, &snapThr); err != nil {
		t.Fatal(err)
	}
	if snapThr.LastActionWakeup == nil || snapThr.LastActionWakeup.Status != "queued" {
		t.Fatalf("expected resolve_thread to queue wakeup, got %+v", snapThr.LastActionWakeup)
	}
	thrPrefix := "thr:" + openRes.Thread.ThreadID + ":agreed"
	if na, nb := countControlRoomWakeups(thrPrefix, "sess-wk-a"), countControlRoomWakeups(thrPrefix, "sess-wk-b"); na != 1 || nb != 1 {
		t.Fatalf("expected 1 wakeup each for both thread participants, got sess-wk-a=%d sess-wk-b=%d", na, nb)
	}
}

func TestCoordinateSessionSubagentAutoReroute(t *testing.T) {
	t.Setenv("COORD_AUTO_WAKE", "1")
	t.Setenv("ANTIGRAVITY_LS_ADDRESS", "")
	t.Setenv("ANTIGRAVITY_CSRF_TOKEN", "")

	st, err := store.Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()

	repoDir := filepath.Join(t.TempDir(), "repo")
	for _, rec := range []model.SessionRecord{
		{SessionID: "root-a", RepoRoot: repoDir, Status: model.StatusImplementing},
		{SessionID: "root-b", RepoRoot: repoDir, Status: model.StatusImplementing},
		{SessionID: "sub-b1", RepoRoot: repoDir, Status: model.StatusImplementing, ParentConversationID: "root-b"},
		{SessionID: "sub-b2", RepoRoot: repoDir, Status: model.StatusImplementing, ParentConversationID: "sub-b1"},
		{SessionID: "sub-a1", RepoRoot: repoDir, Status: model.StatusImplementing, ParentConversationID: "root-a"},
		{SessionID: "cyc-1", RepoRoot: repoDir, Status: model.StatusImplementing, ParentConversationID: "cyc-2"},
		{SessionID: "cyc-2", RepoRoot: repoDir, Status: model.StatusImplementing, ParentConversationID: "cyc-1"},
	} {
		if _, err := st.UpsertSession(rec); err != nil {
			t.Fatalf("upsert %s: %v", rec.SessionID, err)
		}
	}

	// 1. Targeting a 2-hop subagent of another root reroutes automatically to root-b.
	rerouteArgs, _ := json.Marshal(map[string]any{
		"repo_root":         repoDir,
		"initiator_session": "root-a",
		"target_session":    "sub-b2",
		"intent":            "claim_split",
		"payload":           map[string]any{"paths": []string{"internal/a.go"}},
	})
	resps := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"coord_coordinate_session","arguments":` + string(rerouteArgs) + `}}`,
	})
	tr := decodeToolResult(t, resps[0])
	if tr.IsError {
		t.Fatalf("expected reroute success, got error: %s", tr.Content[0].Text)
	}
	var out coordToolOutput
	if err := json.Unmarshal([]byte(tr.Content[0].Text), &out); err != nil {
		t.Fatalf("unmarshal coordToolOutput: %v (raw=%s)", err, tr.Content[0].Text)
	}
	if out.Thread.TargetSession != "root-b" {
		t.Fatalf("expected rerouted target_session=root-b, got %q", out.Thread.TargetSession)
	}
	if out.ReroutedFromSubagent != "sub-b2" {
		t.Fatalf("expected rerouted_from_subagent=sub-b2, got %q", out.ReroutedFromSubagent)
	}
	var wkRecipient string
	if err := st.DB().QueryRow(`SELECT recipient_session FROM wakeup_events WHERE thread_id = ?`, out.Thread.ThreadID).Scan(&wkRecipient); err != nil {
		t.Fatalf("query wakeup recipient: %v", err)
	}
	if wkRecipient != "root-b" {
		t.Fatalf("expected wakeup recipient root-b, got %q", wkRecipient)
	}

	// 2. Targeting initiator's own subagent returns a clean non-error response without creating a thread.
	ownArgs, _ := json.Marshal(map[string]any{
		"repo_root":         repoDir,
		"initiator_session": "root-a",
		"target_session":    "sub-a1",
		"intent":            "claim_split",
	})
	ownResps := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"coord_coordinate_session","arguments":` + string(ownArgs) + `}}`,
	})
	ownTR := decodeToolResult(t, ownResps[0])
	if ownTR.IsError {
		t.Fatalf("expected non-error response for own subagent, got error: %s", ownTR.Content[0].Text)
	}
	var ownOut coordOwnSubagentOutput
	if err := json.Unmarshal([]byte(ownTR.Content[0].Text), &ownOut); err != nil {
		t.Fatalf("unmarshal ownOut: %v (raw=%s)", err, ownTR.Content[0].Text)
	}
	if !ownOut.Skipped || ownOut.Reason != "own_subagent" || ownOut.RootSession != "root-a" || ownOut.ReroutedFromSubagent != "sub-a1" {
		t.Fatalf("unexpected own-subagent output: %+v", ownOut)
	}
	if !strings.Contains(strings.ToLower(ownOut.Message), "own subagent") {
		t.Fatalf("expected clear own-subagent guidance in message, got %q", ownOut.Message)
	}
	var thrCount int
	if err := st.DB().QueryRow(`SELECT COUNT(1) FROM coord_threads WHERE target_session = 'sub-a1' OR (initiator_session = 'root-a' AND target_session = 'root-a')`).Scan(&thrCount); err != nil {
		t.Fatal(err)
	}
	if thrCount != 0 {
		t.Fatalf("expected 0 threads created for own subagent, got %d", thrCount)
	}

	// 3. Cyclic parent pointers terminate safely without hanging.
	cycArgs, _ := json.Marshal(map[string]any{
		"repo_root":         repoDir,
		"initiator_session": "root-a",
		"target_session":    "cyc-1",
		"intent":            "sync",
	})
	cycResps := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"coord_coordinate_session","arguments":` + string(cycArgs) + `}}`,
	})
	cycTR := decodeToolResult(t, cycResps[0])
	if cycTR.IsError {
		t.Fatalf("expected cycle-guarded reroute to succeed, got error: %s", cycTR.Content[0].Text)
	}
	var cycOut coordToolOutput
	if err := json.Unmarshal([]byte(cycTR.Content[0].Text), &cycOut); err != nil {
		t.Fatalf("unmarshal cycOut: %v", err)
	}
	if cycOut.Thread.TargetSession != "cyc-2" || cycOut.ReroutedFromSubagent != "cyc-1" {
		t.Fatalf("unexpected cycle reroute result: target=%q from=%q", cycOut.Thread.TargetSession, cycOut.ReroutedFromSubagent)
	}

	// 4. Same-session-tree checks (Rel P2-1): subA->root, subA->subB, grandchild->sibling, and cycle peer
	//    must return clean non-error skipped output without creating any coordination thread.
	for _, rec := range []model.SessionRecord{
		{SessionID: "sub-a2", RepoRoot: repoDir, Status: model.StatusImplementing, ParentConversationID: "root-a"},
		{SessionID: "sub-a1-grand", RepoRoot: repoDir, Status: model.StatusImplementing, ParentConversationID: "sub-a1"},
	} {
		if _, err := st.UpsertSession(rec); err != nil {
			t.Fatalf("upsert %s: %v", rec.SessionID, err)
		}
	}

	sameTreeCases := []struct {
		name             string
		initiator        string
		target           string
		wantRoot         string
		wantReroutedFrom string
	}{
		{name: "sub_to_own_root", initiator: "sub-a1", target: "root-a", wantRoot: "root-a", wantReroutedFrom: ""},
		{name: "sibling_subagents", initiator: "sub-a1", target: "sub-a2", wantRoot: "root-a", wantReroutedFrom: "sub-a2"},
		{name: "grandchild_to_sibling", initiator: "sub-a1-grand", target: "sub-a2", wantRoot: "root-a", wantReroutedFrom: "sub-a2"},
		{name: "grandchild_to_root", initiator: "sub-a1-grand", target: "root-a", wantRoot: "root-a", wantReroutedFrom: ""},
		{name: "cyclic_same_component", initiator: "cyc-1", target: "cyc-2", wantRoot: "cyc-2", wantReroutedFrom: "cyc-2"},
	}
	var beforeCount int
	if err := st.DB().QueryRow(`SELECT COUNT(1) FROM coord_threads`).Scan(&beforeCount); err != nil {
		t.Fatal(err)
	}
	for i, tc := range sameTreeCases {
		t.Run(tc.name, func(t *testing.T) {
			argsJSON, _ := json.Marshal(map[string]any{
				"repo_root":         repoDir,
				"initiator_session": tc.initiator,
				"target_session":    tc.target,
				"intent":            "claim_split",
			})
			rs := runRPC(t, st, []string{
				`{"jsonrpc":"2.0","id":` + strconv.Itoa(10+i) + `,"method":"tools/call","params":{"name":"coord_coordinate_session","arguments":` + string(argsJSON) + `}}`,
			})
			res := decodeToolResult(t, rs[0])
			if res.IsError {
				t.Fatalf("%s: expected non-error skipped response, got error: %s", tc.name, res.Content[0].Text)
			}
			var skipOut coordOwnSubagentOutput
			if err := json.Unmarshal([]byte(res.Content[0].Text), &skipOut); err != nil {
				t.Fatalf("%s: unmarshal skipOut: %v (raw=%s)", tc.name, err, res.Content[0].Text)
			}
			if !skipOut.Skipped || skipOut.Reason != "same_session_tree" || skipOut.RootSession != tc.wantRoot || skipOut.TargetSession != tc.target || skipOut.ReroutedFromSubagent != tc.wantReroutedFrom {
				t.Fatalf("%s: unexpected output %+v (want skipped=true reason=same_session_tree root=%q target=%q from=%q)",
					tc.name, skipOut, tc.wantRoot, tc.target, tc.wantReroutedFrom)
			}
		})
	}
	var afterCount int
	if err := st.DB().QueryRow(`SELECT COUNT(1) FROM coord_threads`).Scan(&afterCount); err != nil {
		t.Fatal(err)
	}
	if afterCount != beforeCount {
		t.Fatalf("expected 0 new coord_threads for same-tree calls, count went %d -> %d", beforeCount, afterCount)
	}

	// 5. Cross-tree subagent (sub-a1 under root-a -> sub-b2 under root-b) still opens a thread rerouted to root-b.
	crossArgs, _ := json.Marshal(map[string]any{
		"repo_root":         repoDir,
		"initiator_session": "sub-a1",
		"target_session":    "sub-b2",
		"intent":            "cross_tree_sync",
	})
	crossResps := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":30,"method":"tools/call","params":{"name":"coord_coordinate_session","arguments":` + string(crossArgs) + `}}`,
	})
	crossTR := decodeToolResult(t, crossResps[0])
	if crossTR.IsError {
		t.Fatalf("expected cross-tree subagent coordination to succeed, got error: %s", crossTR.Content[0].Text)
	}
	var crossOut coordToolOutput
	if err := json.Unmarshal([]byte(crossTR.Content[0].Text), &crossOut); err != nil {
		t.Fatalf("unmarshal crossOut: %v", err)
	}
	if crossOut.Thread.InitiatorSession != "sub-a1" || crossOut.Thread.TargetSession != "root-b" || crossOut.ReroutedFromSubagent != "sub-b2" {
		t.Fatalf("unexpected cross-tree output: init=%q target=%q from=%q", crossOut.Thread.InitiatorSession, crossOut.Thread.TargetSession, crossOut.ReroutedFromSubagent)
	}
}

func TestBoardSnapshotFrictionSummary(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()

	repoA := filepath.Join(t.TempDir(), "repo-a")
	repoB := filepath.Join(t.TempDir(), "repo-b")
	now := time.Now().UTC()

	denials := []model.HookDenialRecord{
		{
			SessionID: "sess-f1", RepoRoot: repoA, HookEvent: "PreToolUse",
			Rule: "zero_secret_exfil_heuristic", Target: "src/config.ts",
			Reason: "heuristic secret pattern matched", CreatedAt: now.Add(-10 * time.Minute),
		},
		{
			SessionID: "sess-f1", RepoRoot: repoA, HookEvent: "PreToolUse",
			Rule: "zero_secret_exfil_heuristic", Target: "src/auth.ts",
			Reason: "heuristic secret pattern matched again", CreatedAt: now.Add(-5 * time.Minute),
		},
		{
			SessionID: "sess-f2", RepoRoot: repoA, HookEvent: "PreToolUse",
			Rule: "sibling_conflict_edit", Target: "internal/api.go",
			Reason: "path claimed by sibling session", CreatedAt: now.Add(-2 * time.Minute),
		},
		{
			SessionID: "sess-f3", RepoRoot: repoB, HookEvent: "Stop",
			Rule: "stop_guard", Target: "goal-1",
			Reason: "unmet mandatory obligation", CreatedAt: now.Add(-1 * time.Minute),
		},
		{
			SessionID: "sess-old", RepoRoot: repoA, HookEvent: "PreToolUse",
			Rule: "blind_timer", Target: "sleep 30",
			Reason: "old denial outside 24h window", CreatedAt: now.Add(-30 * time.Hour),
		},
	}
	for _, rec := range denials {
		if err := st.RecordHookDenial(ctx, rec); err != nil {
			t.Fatalf("RecordHookDenial(%s): %v", rec.Rule, err)
		}
	}

	// Filtered to repoA: should include only the 3 denials within 24h for repoA.
	argsA, _ := json.Marshal(map[string]any{"repo_root": repoA})
	resps := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"coord_app_snapshot","arguments":` + string(argsA) + `}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"coord_app_snapshot","arguments":{}}}`,
	})

	var snapA boardSnapshot
	rawA, _ := json.Marshal(decodeToolResult(t, resps[0]).StructuredContent)
	if err := json.Unmarshal(rawA, &snapA); err != nil {
		t.Fatalf("unmarshal snapA: %v", err)
	}
	if snapA.Friction == nil {
		t.Fatalf("expected non-nil Friction summary in board snapshot")
	}
	if snapA.Friction.Total != 3 {
		t.Fatalf("expected repoA 24h friction total=3, got %d (%+v)", snapA.Friction.Total, snapA.Friction)
	}
	if len(snapA.Friction.ByRule) != 2 || snapA.Friction.ByRule[0].Rule != "zero_secret_exfil_heuristic" || snapA.Friction.ByRule[0].Count != 2 {
		t.Fatalf("unexpected repoA friction by_rule: %+v", snapA.Friction.ByRule)
	}
	if len(snapA.Friction.Recent) != 3 {
		t.Fatalf("expected 3 recent denials for repoA, got %d", len(snapA.Friction.Recent))
	}

	// All Repos snapshot: should include repoA (3) + repoB (1) = 4, still excluding >24h denial.
	var snapAll boardSnapshot
	rawAll, _ := json.Marshal(decodeToolResult(t, resps[1]).StructuredContent)
	if err := json.Unmarshal(rawAll, &snapAll); err != nil {
		t.Fatalf("unmarshal snapAll: %v", err)
	}
	if snapAll.Friction == nil || snapAll.Friction.Total != 4 {
		t.Fatalf("expected all-repos 24h friction total=4, got %+v", snapAll.Friction)
	}
}

func TestAppResolveSecretHeuristicDecision(t *testing.T) {
	t.Setenv("COORD_AUTO_WAKE", "1")
	t.Setenv("ANTIGRAVITY_LS_ADDRESS", "")
	t.Setenv("ANTIGRAVITY_CSRF_TOKEN", "")
	t.Setenv("COORD_OPERATOR_PUB", "")

	ctx := context.Background()
	st, err := store.Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()

	repoDir := filepath.Join(t.TempDir(), "repo-sec")
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID: "sess-sec-ui", RepoRoot: repoDir, Status: model.StatusImplementing,
	}); err != nil {
		t.Fatal(err)
	}

	pol, err := policy.New(st, policy.Config{})
	if err != nil {
		t.Fatal(err)
	}
	ev := json.RawMessage(`{"file":"src/config.ts","line":42,"rule":"high_entropy_assignment","is_heuristic":true,"action":"write_file"}`)
	card1, _, err := pol.UpsertPendingSecretHeuristicDecision(ctx, repoDir, "sess-sec-ui", "payload-hash-1", "Approve heuristic secret in src/config.ts:42", ev)
	if err != nil {
		t.Fatalf("UpsertPendingSecretHeuristicDecision(1): %v", err)
	}

	// 1. Snapshot exposes L3_SECRET_HEURISTIC_APPROVAL with operator_sig_required=false when COORD_OPERATOR_PUB unset.
	snapArgs, _ := json.Marshal(map[string]any{"repo_root": repoDir})
	snapResps := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"coord_app_snapshot","arguments":` + string(snapArgs) + `}}`,
	})
	var snap boardSnapshot
	rawSnap, _ := json.Marshal(decodeToolResult(t, snapResps[0]).StructuredContent)
	if err := json.Unmarshal(rawSnap, &snap); err != nil {
		t.Fatal(err)
	}
	var found *boardDecisionCard
	for i := range snap.Decisions {
		if snap.Decisions[i].DecisionID == card1.DecisionID {
			found = &snap.Decisions[i]
			break
		}
	}
	if found == nil || found.Kind != policy.DecisionKindSecretHeuristic || found.OperatorSigRequired {
		t.Fatalf("expected pending L3_SECRET_HEURISTIC_APPROVAL with operator_sig_required=false, got %+v", found)
	}

	// 2. With COORD_OPERATOR_PUB set, snapshot reports operator_sig_required=true.
	kp, err := crypto.GenerateKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("COORD_OPERATOR_PUB", crypto.PublicBase64(kp.Public))
	snapPubResps := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"coord_app_snapshot","arguments":` + string(snapArgs) + `}}`,
	})
	var snapPub boardSnapshot
	rawPub, _ := json.Marshal(decodeToolResult(t, snapPubResps[0]).StructuredContent)
	if err := json.Unmarshal(rawPub, &snapPub); err != nil {
		t.Fatal(err)
	}
	var foundPub *boardDecisionCard
	for i := range snapPub.Decisions {
		if snapPub.Decisions[i].DecisionID == card1.DecisionID {
			foundPub = &snapPub.Decisions[i]
			break
		}
	}
	if foundPub == nil || !foundPub.OperatorSigRequired {
		t.Fatalf("expected operator_sig_required=true when COORD_OPERATOR_PUB is set, got %+v", foundPub)
	}
	t.Setenv("COORD_OPERATOR_PUB", "")

	// 3. Strictly reject scope="session_pattern" (both explicit field and via note convention).
	badScopeArgs, _ := json.Marshal(map[string]any{
		"decision_id":             card1.DecisionID,
		"verdict":                 "approved",
		"expected_diff_tree_hash": "payload-hash-1",
		"scope":                   "session_pattern",
		"repo_root":               repoDir,
	})
	badNoteArgs, _ := json.Marshal(map[string]any{
		"decision_id":             card1.DecisionID,
		"verdict":                 "approved",
		"expected_diff_tree_hash": "payload-hash-1",
		"note":                    "scope=session_pattern",
		"repo_root":               repoDir,
	})
	badResps := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"coord_app_resolve_decision","arguments":` + string(badScopeArgs) + `}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"coord_app_resolve_decision","arguments":` + string(badNoteArgs) + `}}`,
	})
	if r := decodeToolResult(t, badResps[0]); !r.IsError || !strings.Contains(r.Content[0].Text, "session_pattern") {
		t.Fatalf("expected session_pattern scope rejected cleanly, got %+v", r)
	}
	if r := decodeToolResult(t, badResps[1]); !r.IsError || !strings.Contains(r.Content[0].Text, "session_pattern") {
		t.Fatalf("expected note scope=session_pattern rejected cleanly, got %+v", r)
	}

	// 4. One-shot approval succeeds, enqueues urgent injection + wakeup event, and can be consumed once.
	approveArgs, _ := json.Marshal(map[string]any{
		"decision_id":             card1.DecisionID,
		"verdict":                 "approved",
		"expected_diff_tree_hash": "payload-hash-1",
		"repo_root":               repoDir,
	})
	appResps := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"coord_app_resolve_decision","arguments":` + string(approveArgs) + `}}`,
	})
	appTR := decodeToolResult(t, appResps[0])
	if appTR.IsError {
		t.Fatalf("expected one-shot approve to succeed, got error: %s", appTR.Content[0].Text)
	}
	var snapApp boardSnapshot
	rawApp, _ := json.Marshal(appTR.StructuredContent)
	if err := json.Unmarshal(rawApp, &snapApp); err != nil {
		t.Fatal(err)
	}
	if snapApp.LastActionWakeup == nil || snapApp.LastActionWakeup.Status != "queued" {
		t.Fatalf("expected approve to queue wakeup, got %+v", snapApp.LastActionWakeup)
	}
	injsApp, err := daemon.PopPendingInjections(ctx, st, "sess-sec-ui", true)
	if err != nil || len(injsApp) != 1 {
		t.Fatalf("expected 1 urgent control-room injection on approve, got len=%d err=%v injs=%+v", len(injsApp), err, injsApp)
	}
	if injsApp[0].Source != "control-room" || injsApp[0].Priority != "urgent" || !strings.Contains(injsApp[0].Body, card1.DecisionID) || !strings.Contains(injsApp[0].Body, "one-shot") {
		t.Fatalf("unexpected control-room injection on approve: %+v", injsApp[0])
	}
	var wkCount int
	if err := st.DB().QueryRow(`SELECT COUNT(1) FROM wakeup_events WHERE thread_id = ? AND recipient_session = 'sess-sec-ui'`, "control-room:dec:"+card1.DecisionID+":approved").Scan(&wkCount); err != nil || wkCount != 1 {
		t.Fatalf("expected 1 wakeup event for approved secret heuristic card, got count=%d err=%v", wkCount, err)
	}
	consumed, decID, err := pol.ConsumeApprovedSecretHeuristicDecision(ctx, "sess-sec-ui", "payload-hash-1")
	if err != nil || !consumed || decID != card1.DecisionID {
		t.Fatalf("expected one-shot consume to succeed, got consumed=%v decID=%q err=%v", consumed, decID, err)
	}
	if consumed2, _, err := pol.ConsumeApprovedSecretHeuristicDecision(ctx, "sess-sec-ui", "payload-hash-1"); err != nil || consumed2 {
		t.Fatalf("expected replay consume to fail, got consumed2=%v err=%v", consumed2, err)
	}

	// 5. Rejecting a secret heuristic card also enqueues urgent injection + wakeup event.
	card2, _, err := pol.UpsertPendingSecretHeuristicDecision(ctx, repoDir, "sess-sec-ui", "payload-hash-2", "Approve heuristic secret in src/other.ts:9", ev)
	if err != nil {
		t.Fatal(err)
	}
	rejectArgs, _ := json.Marshal(map[string]any{
		"decision_id":             card2.DecisionID,
		"verdict":                 "rejected",
		"expected_diff_tree_hash": "payload-hash-2",
		"note":                    "real token detected",
		"repo_root":               repoDir,
	})
	rejResps := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"coord_app_resolve_decision","arguments":` + string(rejectArgs) + `}}`,
	})
	rejTR := decodeToolResult(t, rejResps[0])
	if rejTR.IsError {
		t.Fatalf("expected reject to succeed, got error: %s", rejTR.Content[0].Text)
	}
	var snapRej boardSnapshot
	rawRej, _ := json.Marshal(rejTR.StructuredContent)
	if err := json.Unmarshal(rawRej, &snapRej); err != nil {
		t.Fatal(err)
	}
	if snapRej.LastActionWakeup == nil || snapRej.LastActionWakeup.Status != "queued" {
		t.Fatalf("expected reject to queue wakeup, got %+v", snapRej.LastActionWakeup)
	}
	injsRej, err := daemon.PopPendingInjections(ctx, st, "sess-sec-ui", true)
	if err != nil || len(injsRej) != 1 || injsRej[0].Source != "control-room" || injsRej[0].Priority != "urgent" || !strings.Contains(injsRej[0].Body, card2.DecisionID) {
		t.Fatalf("expected 1 urgent control-room injection on reject, got len=%d err=%v injs=%+v", len(injsRej), err, injsRej)
	}
	var wkRejCount int
	if err := st.DB().QueryRow(`SELECT COUNT(1) FROM wakeup_events WHERE thread_id = ? AND recipient_session = 'sess-sec-ui'`, "control-room:dec:"+card2.DecisionID+":rejected").Scan(&wkRejCount); err != nil || wkRejCount != 1 {
		t.Fatalf("expected 1 wakeup event for rejected secret heuristic card, got count=%d err=%v", wkRejCount, err)
	}
}

func TestRegisterSessionDoneRefreshesLiveHeadAndBlocksStaleGoalSupersede(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()

	repoDir := t.TempDir()
	runGit := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", repoDir}, args...)...)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v (%s)", args, err, string(out))
		}
		return strings.TrimSpace(string(out))
	}
	runGit("init", "-b", "main")
	runGit("config", "user.email", "test@example.com")
	runGit("config", "user.name", "Test")
	if err := os.WriteFile(filepath.Join(repoDir, "app.go"), []byte("package app\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit("add", ".")
	runGit("commit", "-m", "init")
	sha1 := runGit("rev-parse", "HEAD")

	// Register session at SHA1 and verify a locked goal PASS at SHA1.
	reg1, _ := json.Marshal(map[string]any{
		"session_id":    "sess-done-head",
		"repo_root":     repoDir,
		"worktree_path": repoDir,
		"branch":        "main",
		"status":        "implementing",
	})
	r1 := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"coord_register_session","arguments":` + string(reg1) + `}}`,
	})
	if decodeToolResult(t, r1[0]).IsError {
		t.Fatalf("register implementing failed")
	}

	g, err := traceknot.LockGoal(ctx, st, traceknot.GoalContract{
		GoalID:       "goal-done-head",
		SessionID:    "sess-done-head",
		RepoRoot:     repoDir,
		WorktreePath: repoDir,
		Branch:       "main",
		Summary:      "Verify at SHA1",
		Assurance:    traceknot.AssuranceLocal,
		Basis:        []traceknot.BasisItem{{ID: "B-1", Text: "app.go exists"}},
		Obligations: []traceknot.Obligation{{
			ID:             "OBL-1",
			BasisIDs:       []string{"B-1"},
			Summary:        "Check app.go",
			ExpectedResult: "package app present",
			RiskLevel:      traceknot.RiskR1,
			Mandatory:      true,
			ExecKind:       traceknot.ExecKindCommand,
			Executable:     "grep",
			Argv:           []string{"-q", "package app", "app.go"},
		}},
	})
	if err != nil {
		t.Fatalf("LockGoal: %v", err)
	}
	runRes, err := traceknot.RunVerification(ctx, st, g.GoalID, repoDir, traceknot.EvaluateRunOptions{})
	if err != nil || runRes.QAVerdict != traceknot.VerdictPass {
		t.Fatalf("RunVerification: verdict=%q err=%v", runRes.QAVerdict, err)
	}

	// Commit unverified SHA2 on the branch.
	if err := os.WriteFile(filepath.Join(repoDir, "app.go"), []byte("package app\nfunc Unverified() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit("add", "app.go")
	runGit("commit", "-m", "unverified sha2")
	sha2 := runGit("rev-parse", "HEAD")
	if sha2 == sha1 {
		t.Fatalf("expected distinct sha2")
	}

	// Attempt bypass 1: omit worktree_path when marking done.
	doneOmit, _ := json.Marshal(map[string]any{
		"session_id": "sess-done-head",
		"status":     "done",
	})
	r2 := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"coord_register_session","arguments":` + string(doneOmit) + `}}`,
	})
	if decodeToolResult(t, r2[0]).IsError {
		t.Fatalf("register done (omit wt) failed")
	}
	reloaded1, err := traceknot.GetGoalByID(ctx, st, g.GoalID)
	if err != nil || reloaded1.State != traceknot.GoalStateLocked {
		t.Fatalf("expected stale PASS goal to stay locked after omitted-worktree done, got state=%q err=%v", reloaded1.State, err)
	}

	// Attempt bypass 2: pass spoofed stale base_commit_sha = SHA1 when marking done.
	doneSpoof, _ := json.Marshal(map[string]any{
		"session_id":      "sess-done-head",
		"worktree_path":   repoDir,
		"base_commit_sha": sha1,
		"status":          "done",
	})
	r3 := runRPC(t, st, []string{
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"coord_register_session","arguments":` + string(doneSpoof) + `}}`,
	})
	if decodeToolResult(t, r3[0]).IsError {
		t.Fatalf("register done (spoof sha) failed")
	}
	reloaded2, err := traceknot.GetGoalByID(ctx, st, g.GoalID)
	if err != nil || reloaded2.State != traceknot.GoalStateLocked {
		t.Fatalf("expected stale PASS goal to stay locked after spoofed-SHA done, got state=%q err=%v", reloaded2.State, err)
	}
	sessAfter, err := st.GetSession("sess-done-head")
	if err != nil || sessAfter.BaseCommitSHA != sha2 {
		t.Fatalf("expected authoritative live HEAD %s stored on done session, got %q err=%v", sha2, sessAfter.BaseCommitSHA, err)
	}
}
