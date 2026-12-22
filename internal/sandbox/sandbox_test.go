package sandbox

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

func skipIfLinuxSandboxUnavailable(t *testing.T, err error) {
	t.Helper()
	if runtime.GOOS == "linux" && errors.Is(err, ErrSandboxUnavailable) {
		t.Skipf("bubblewrap unavailable in this Linux environment: %v", err)
	}
}

func TestModeVerifyROAndRegenRW(t *testing.T) {
	wt := t.TempDir()
	outside := t.TempDir()
	target := filepath.Join(wt, "data.txt")
	if err := os.WriteFile(target, []byte("original"), 0o644); err != nil {
		t.Fatal(err)
	}

	roRunner := NewRunner(Config{
		Mode:            ModeVerifyRO,
		WorkDir:         wt,
		RequireEnforced: true,
	})
	res, err := roRunner.Run(context.Background(), "/bin/sh", "-c", "cat data.txt && echo hi > \"$TMPDIR/ok.txt\" && cat \"$TMPDIR/ok.txt\" && echo cache > \"$GOCACHE/c.txt\"")
	skipIfLinuxSandboxUnavailable(t, err)
	if err != nil {
		t.Fatalf("RO allowed ops failed: %v (stderr=%s)", err, res.Stderr)
	}
	if res.ExitCode != 0 || !res.SandboxEnforced || res.StdoutDigest == "" || res.CmdHash == "" {
		t.Fatalf("unexpected RO result: code=%d enforced=%v stdout=%q stderr=%q", res.ExitCode, res.SandboxEnforced, res.Stdout, res.Stderr)
	}

	// Writing inside WorkDir MUST fail under ModeVerifyRO.
	resW, err := roRunner.Run(context.Background(), "/bin/sh", "-c", "echo pwn > data.txt")
	if err != nil {
		t.Fatalf("unexpected runner err: %v", err)
	}
	if resW.ExitCode == 0 {
		t.Fatalf("ModeVerifyRO allowed writing to WorkDir!")
	}
	got, _ := os.ReadFile(target)
	if string(got) != "original" {
		t.Fatalf("WorkDir file modified under RO: %q", got)
	}

	// Writing inside WorkDir succeeds under ModeRegenRW, writing outside MUST fail.
	rwRunner := NewRunner(Config{
		Mode:            ModeRegenRW,
		WorkDir:         wt,
		RequireEnforced: true,
	})
	resRW, err := rwRunner.Run(context.Background(), "/bin/sh", "-c", "echo updated > data.txt")
	if err != nil || resRW.ExitCode != 0 {
		t.Fatalf("ModeRegenRW failed to write inside WorkDir: code=%d err=%v stderr=%s", resRW.ExitCode, err, resRW.Stderr)
	}
	outsideFile := filepath.Join(outside, "escape.txt")
	resOut, err := rwRunner.Run(context.Background(), "/bin/sh", "-c", "echo nope > "+strconv.Quote(outsideFile))
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if resOut.ExitCode == 0 {
		t.Fatalf("ModeRegenRW allowed writing outside WorkDir!")
	}
}

func TestEnvIsolationZeroSecrets(t *testing.T) {
	t.Setenv("COORD_SUPER_SECRET_TOKEN", "top-secret-value-12345")
	wt := t.TempDir()
	r := NewRunner(Config{
		Mode:            ModeVerifyRO,
		WorkDir:         wt,
		RequireEnforced: true,
	})
	res, err := r.Run(context.Background(), "/bin/sh", "-c", "env")
	if err != nil || res.ExitCode != 0 {
		t.Fatalf("env failed: code=%d err=%v stderr=%s", res.ExitCode, err, res.Stderr)
	}
	if strings.Contains(string(res.Stdout), "top-secret-value-12345") || strings.Contains(string(res.Stdout), "COORD_SUPER_SECRET_TOKEN") {
		t.Fatalf("host secret leaked into sandbox env: %s", res.Stdout)
	}
}

func TestDeniedPathsAndUnixSocket(t *testing.T) {
	wt := t.TempDir()
	secretDir := t.TempDir()
	dbFile := filepath.Join(secretDir, "broker.db")
	keyFile := filepath.Join(secretDir, "broker.key")
	sshDir := filepath.Join(secretDir, ".ssh")
	if err := os.MkdirAll(sshDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dbFile, []byte("secret-db"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dbFile+"-wal", []byte("secret-wal"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, []byte("secret-key"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sshDir, "id_ed25519"), []byte("privkey"), 0o600); err != nil {
		t.Fatal(err)
	}

	sockDir, err := os.MkdirTemp("/tmp", "cbsock-*")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(sockDir) }()
	sockPath := filepath.Join(sockDir, "brokerd.sock")
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	go func() {
		for {
			c, aErr := ln.Accept()
			if aErr != nil {
				return
			}
			_, _ = c.Write([]byte("PWNED"))
			_ = c.Close()
		}
	}()

	r := NewRunner(Config{
		Mode:              ModeVerifyRO,
		WorkDir:           wt,
		DeniedPaths:       []string{dbFile, keyFile, sshDir},
		DeniedUnixSockets: []string{sockPath},
		RequireEnforced:   true,
	})

	for _, p := range []string{dbFile, dbFile + "-wal", keyFile, filepath.Join(sshDir, "id_ed25519")} {
		res, err := r.Run(context.Background(), "/bin/cat", p)
		skipIfLinuxSandboxUnavailable(t, err)
		if err != nil {
			t.Fatalf("unexpected err reading %s: %v", p, err)
		}
		if res.ExitCode == 0 {
			t.Fatalf("sandbox allowed reading denied path %s: stdout=%q", p, res.Stdout)
		}
	}

	// Unix socket connect MUST be blocked (use python3 if available, else perl).
	pyCmd := fmt.Sprintf("import socket; s=socket.socket(socket.AF_UNIX); s.connect(%q); print(s.recv(16))", sockPath)
	res, err := r.Run(context.Background(), "/usr/bin/python3", "-c", pyCmd)
	if err != nil {
		t.Fatalf("unexpected err testing unix socket: %v", err)
	}
	if res.ExitCode == 0 {
		t.Fatalf("sandbox allowed connecting to denied unix socket %s: stdout=%q", sockPath, res.Stdout)
	}
}

func TestNetworkPolicies(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("hello-loopback"))
	}))
	defer srv.Close()

	u, _ := url.Parse(srv.URL)
	allowedPort, _ := strconv.Atoi(u.Port())

	// Also start a server on a second loopback port to simulate a blocked LS port.
	blockedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("blocked-ls"))
	}))
	defer blockedSrv.Close()
	bu, _ := url.Parse(blockedSrv.URL)
	blockedPort, _ := strconv.Atoi(bu.Port())

	wt := t.TempDir()
	// NetworkDeny blocks allowedSrv.
	denyRunner := NewRunner(Config{
		Mode:            ModeVerifyRO,
		WorkDir:         wt,
		NetworkPolicy:   NetworkDeny,
		RequireEnforced: true,
	})
	probe := fmt.Sprintf("import urllib.request; print(urllib.request.urlopen(%q, timeout=2).read().decode())", srv.URL)
	res, err := denyRunner.Run(context.Background(), "/usr/bin/python3", "-c", probe)
	skipIfLinuxSandboxUnavailable(t, err)
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if res.ExitCode == 0 {
		t.Fatalf("NetworkDeny allowed loopback HTTP request: %s", res.Stdout)
	}

	// NetworkLoopbackOnly allows ONLY AllowedLoopbackPorts and blocks blockedPort.
	loopRunner := NewRunner(Config{
		Mode:                 ModeVerifyRO,
		WorkDir:              wt,
		NetworkPolicy:        NetworkLoopbackOnly,
		AllowedLoopbackPorts: []int{allowedPort},
		BlockedLoopbackPorts: []int{blockedPort},
		RequireEnforced:      true,
	})
	blockedProbe := fmt.Sprintf("import urllib.request; print(urllib.request.urlopen(%q, timeout=2).read().decode())", blockedSrv.URL)
	if runtime.GOOS == "linux" {
		if _, err := loopRunner.Run(context.Background(), "/usr/bin/python3", "-c", blockedProbe); !errors.Is(err, ErrSandboxUnavailable) {
			t.Fatalf("expected ErrSandboxUnavailable for non-empty NetworkLoopbackOnly allowlist on Linux, got %v", err)
		}
	} else {
		resOK, err := loopRunner.Run(context.Background(), "/usr/bin/python3", "-c", probe)
		if err != nil || resOK.ExitCode != 0 || !strings.Contains(string(resOK.Stdout), "hello-loopback") {
			t.Fatalf("NetworkLoopbackOnly blocked allowed port %d: code=%d err=%v stdout=%q stderr=%s",
				allowedPort, resOK.ExitCode, err, resOK.Stdout, resOK.Stderr)
		}

		resBlk, err := loopRunner.Run(context.Background(), "/usr/bin/python3", "-c", blockedProbe)
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}
		if resBlk.ExitCode == 0 {
			t.Fatalf("NetworkLoopbackOnly allowed blocked port %d: %s", blockedPort, resBlk.Stdout)
		}
	}

	// Even if blockedPort (or default blocked ports 8200/8300) are accidentally listed in
	// AllowedLoopbackPorts, effectiveAllowedLoopbackPorts strips them fail-closed.
	accidentRunner := NewRunner(Config{
		Mode:                 ModeVerifyRO,
		WorkDir:              wt,
		NetworkPolicy:        NetworkLoopbackOnly,
		AllowedLoopbackPorts: []int{blockedPort, 8200, 8300},
		BlockedLoopbackPorts: []int{blockedPort},
		RequireEnforced:      true,
	})
	if got := accidentRunner.effectiveAllowedLoopbackPorts(); len(got) != 0 {
		t.Fatalf("expected all blocked ports stripped from allowlist, got %v", got)
	}
	resAcc, err := accidentRunner.Run(context.Background(), "/usr/bin/python3", "-c", blockedProbe)
	if err != nil || resAcc.ExitCode == 0 {
		t.Fatalf("NetworkLoopbackOnly allowed blocked port %d despite being in AllowedLoopbackPorts: code=%d err=%v stdout=%q",
			blockedPort, resAcc.ExitCode, err, resAcc.Stdout)
	}

	// Empty AllowedLoopbackPorts under NetworkLoopbackOnly fails closed.
	emptyRunner := NewRunner(Config{
		Mode:            ModeVerifyRO,
		WorkDir:         wt,
		NetworkPolicy:   NetworkLoopbackOnly,
		RequireEnforced: true,
	})
	resEmpty, err := emptyRunner.Run(context.Background(), "/usr/bin/python3", "-c", probe)
	if err != nil || resEmpty.ExitCode == 0 {
		t.Fatalf("NetworkLoopbackOnly with empty allowlist allowed port %d: code=%d err=%v stdout=%q",
			allowedPort, resEmpty.ExitCode, err, resEmpty.Stdout)
	}
}

func TestProcessGroupKillOnTimeout(t *testing.T) {
	wt := t.TempDir()
	pidFile := filepath.Join(wt, "child.pid")
	r := NewRunner(Config{
		Mode:            ModeRegenRW,
		WorkDir:         wt,
		Timeout:         300 * time.Millisecond,
		RequireEnforced: true,
	})
	_, err := r.Run(context.Background(), "/bin/sh", "-c", fmt.Sprintf("sleep 30 & echo $! > %q; wait", pidFile))
	skipIfLinuxSandboxUnavailable(t, err)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded, got %v", err)
	}
	raw, rErr := os.ReadFile(pidFile)
	if rErr != nil {
		t.Fatalf("pid file not written: %v", rErr)
	}
	pid, _ := strconv.Atoi(strings.TrimSpace(string(raw)))
	if pid <= 0 {
		t.Fatalf("invalid child pid %q", raw)
	}
	// Give kernel a brief moment to reap SIGKILL.
	time.Sleep(100 * time.Millisecond)
	if err := syscall.Kill(pid, 0); err == nil {
		_ = syscall.Kill(pid, syscall.SIGKILL)
		t.Fatalf("background child process %d survived timeout SIGKILL", pid)
	}
}

func TestRequireEnforcedRefusesUnsandboxed(t *testing.T) {
	wt := t.TempDir()
	marker := filepath.Join(wt, "ran.txt")
	r := NewRunner(Config{
		Mode:            ModeRegenRW,
		WorkDir:         wt,
		RequireEnforced: true,
		SandboxBinary:   "/nonexistent/sandbox-exec-missing",
	})
	_, err := r.Run(context.Background(), "/bin/sh", "-c", "touch "+marker)
	if !errors.Is(err, ErrSandboxUnavailable) {
		t.Fatalf("expected ErrSandboxUnavailable, got %v", err)
	}
	if _, sErr := os.Stat(marker); !errors.Is(sErr, os.ErrNotExist) {
		t.Fatalf("command executed unsandboxed!")
	}
}
