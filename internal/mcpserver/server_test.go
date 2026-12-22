package mcpserver

import (
	"bytes"
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/policy"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

func runRPC(t *testing.T, st *store.Store, requests []string) []rpcResponse {
	t.Helper()
	input := strings.Join(requests, "\n") + "\n"
	var out bytes.Buffer
	if err := Serve(context.Background(), st, strings.NewReader(input), &out); err != nil {
		t.Fatalf("Serve failed: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if strings.TrimSpace(out.String()) == "" {
		return nil
	}
	resps := make([]rpcResponse, 0, len(lines))
	for _, line := range lines {
		var r rpcResponse
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatalf("invalid json-rpc output %q: %v", line, err)
		}
		resps = append(resps, r)
	}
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
	if len(listRes.Tools) != 21 {
		t.Fatalf("expected 21 tools (9 model + 1 open_board + 11 app-only), got %d", len(listRes.Tools))
	}
	for _, tool := range listRes.Tools {
		if tool.InputSchema.AdditionalProperties {
			t.Fatalf("tool %s must have additionalProperties=false", tool.Name)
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
	})
	if len(resps) != 6 {
		t.Fatalf("expected 6 responses, got %d", len(resps))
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
	if tr := decodeToolResult(t, resps[4]); tr.IsError || !strings.Contains(tr.Content[0].Text, `"level":1`) {
		t.Fatalf("coord_app_budget_status unexpected: %+v", tr)
	}
	if tr := decodeToolResult(t, resps[5]); tr.IsError {
		t.Fatalf("coord_app_diff_timeline failed: %+v", tr)
	}
}
