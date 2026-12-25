package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

func captureStdout(t *testing.T, fn func() error) (string, error) {
	t.Helper()
	orig := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	os.Stdout = w
	runErr := fn()
	_ = w.Close()
	os.Stdout = orig

	var buf bytes.Buffer
	if _, err := io.Copy(&buf, r); err != nil {
		t.Fatalf("read captured stdout: %v", err)
	}
	_ = r.Close()
	return buf.String(), runErr
}

func TestParseSinceDuration(t *testing.T) {
	tests := []struct {
		raw     string
		want    time.Duration
		wantErr bool
	}{
		{raw: "24h", want: 24 * time.Hour},
		{raw: "30m", want: 30 * time.Minute},
		{raw: "7d", want: 7 * 24 * time.Hour},
		{raw: "1D", want: 24 * time.Hour},
		{raw: "2d12h", want: 60 * time.Hour},
		{raw: "", wantErr: true},
		{raw: "0d", wantErr: true},
		{raw: "-5h", wantErr: true},
		{raw: "2d-1h", wantErr: true},
		{raw: "notaduration", wantErr: true},
	}
	for _, tc := range tests {
		got, err := parseSinceDuration(tc.raw)
		if tc.wantErr {
			if err == nil {
				t.Errorf("parseSinceDuration(%q): expected error, got %v", tc.raw, got)
			}
			continue
		}
		if err != nil {
			t.Errorf("parseSinceDuration(%q): unexpected error: %v", tc.raw, err)
			continue
		}
		if got != tc.want {
			t.Errorf("parseSinceDuration(%q) = %v, want %v", tc.raw, got, tc.want)
		}
	}
}

func TestRunStatusFrictionReadOnlyDB(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "broker.db")

	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}

	now := time.Now().UTC()
	repoA := filepath.Join(t.TempDir(), "repo-a")
	if err := os.MkdirAll(repoA, 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := st.UpsertSession(model.SessionRecord{
		SessionID: "sess-1",
		RepoRoot:  repoA,
		Branch:    "main",
		Status:    model.StatusImplementing,
	}); err != nil {
		t.Fatal(err)
	}

	// Populate recent denials (within 24h) and one older denial (3 days ago).
	denials := []model.HookDenialRecord{
		{
			SessionID: "sess-1",
			RepoRoot:  repoA,
			HookEvent: "PreToolUse",
			Rule:      "zero_secret_exfil_heuristic",
			Target:    "config.go",
			Reason:    "ZERO_SECRET_EXFIL [heuristic]: detected secret_pattern in config.go:12",
			CreatedAt: now.Add(-10 * time.Minute),
		},
		{
			SessionID: "sess-1",
			RepoRoot:  repoA,
			HookEvent: "PreToolUse",
			Rule:      "zero_secret_exfil_heuristic",
			Target:    "auth.go",
			Reason:    "ZERO_SECRET_EXFIL [heuristic]: detected secret_pattern in auth.go:7",
			CreatedAt: now.Add(-5 * time.Minute),
		},
		{
			SessionID: "sess-1",
			RepoRoot:  repoA,
			HookEvent: "Stop",
			Rule:      "stop_guard",
			Target:    "stop",
			Reason:    "pending external wait",
			CreatedAt: now.Add(-2 * time.Minute),
		},
		{
			SessionID: "sess-1",
			RepoRoot:  repoA,
			HookEvent: "PreToolUse",
			Rule:      "blind_timer",
			Target:    "schedule",
			Reason:    "avoid unconditional >60s schedule timers",
			CreatedAt: now.Add(-72 * time.Hour),
		},
	}
	for _, rec := range denials {
		if err := st.RecordHookDenial(ctx, rec); err != nil {
			t.Fatalf("RecordHookDenial(%s): %v", rec.Rule, err)
		}
	}
	if err := st.Close(); err != nil {
		t.Fatalf("st.Close: %v", err)
	}

	// Make DB file read-only to prove `status --friction` works cleanly in read-only mode.
	if err := os.Chmod(dbPath, 0o444); err != nil {
		t.Fatalf("chmod 0444: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(dbPath, 0o644) })

	// 1. Default status without --friction omits friction field.
	rawNoFriction, err := captureStdout(t, func() error {
		return runStatus(ctx, []string{"--db", dbPath})
	})
	if err != nil {
		t.Fatalf("runStatus without --friction: %v", err)
	}
	if strings.Contains(rawNoFriction, `"friction"`) {
		t.Fatalf("expected friction omitted when --friction=false, got:\n%s", rawNoFriction)
	}

	// 2. status --friction --since 24h returns the 3 recent denials on read-only DB.
	raw24h, err := captureStdout(t, func() error {
		return runStatus(ctx, []string{"--db", dbPath, "--friction", "--since", "24h"})
	})
	if err != nil {
		t.Fatalf("runStatus --friction --since 24h: %v", err)
	}
	var out24h statusOutput
	if err := json.Unmarshal([]byte(raw24h), &out24h); err != nil {
		t.Fatalf("unmarshal status 24h output: %v\n%s", err, raw24h)
	}
	if out24h.Friction == nil {
		t.Fatalf("expected non-nil Friction in statusOutput")
	}
	if out24h.Friction.Total != 3 {
		t.Fatalf("expected 3 denials in 24h window, got %d: %+v", out24h.Friction.Total, out24h.Friction)
	}
	if len(out24h.Friction.ByRule) != 2 ||
		out24h.Friction.ByRule[0].Rule != "zero_secret_exfil_heuristic" ||
		out24h.Friction.ByRule[0].Count != 2 ||
		out24h.Friction.ByRule[1].Rule != "stop_guard" ||
		out24h.Friction.ByRule[1].Count != 1 {
		t.Fatalf("unexpected ByRule breakdown: %+v", out24h.Friction.ByRule)
	}
	if len(out24h.Friction.Recent) != 3 {
		t.Fatalf("expected 3 recent denials, got %d", len(out24h.Friction.Recent))
	}

	// 3. status --friction --since 7d includes the 72h-old blind_timer denial as well.
	raw7d, err := captureStdout(t, func() error {
		return runStatus(ctx, []string{"--db", dbPath, "--friction", "--since", "7d"})
	})
	if err != nil {
		t.Fatalf("runStatus --friction --since 7d: %v", err)
	}
	var out7d statusOutput
	if err := json.Unmarshal([]byte(raw7d), &out7d); err != nil {
		t.Fatalf("unmarshal status 7d output: %v\n%s", err, raw7d)
	}
	if out7d.Friction == nil || out7d.Friction.Total != 4 {
		t.Fatalf("expected 4 denials in 7d window, got %+v", out7d.Friction)
	}

	// 4. Invalid --since returns an error.
	if _, err := captureStdout(t, func() error {
		return runStatus(ctx, []string{"--db", dbPath, "--friction", "--since", "bad"})
	}); err == nil {
		t.Fatalf("expected error for invalid --since")
	}
}
