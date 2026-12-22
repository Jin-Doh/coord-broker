//go:build darwin

package sandbox

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"time"
)

func quoteSBPL(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `"`, `\"`)
	return `"` + s + `"`
}

func (r *Runner) buildSeatbeltProfile(workDir, tmpDir, goCacheDir string) string {
	var b strings.Builder
	b.WriteString("(version 1)\n")
	b.WriteString("(deny default)\n")

	// Core execution primitives for CLI tools (go, git, sh, python3, etc.).
	b.WriteString("(allow process*)\n")
	b.WriteString("(allow signal (target same-sandbox))\n")
	b.WriteString("(allow sysctl-read)\n")
	b.WriteString("(allow file-ioctl)\n")
	b.WriteString("(allow mach-lookup)\n")
	b.WriteString("(allow ipc-posix-shm-read-data)\n")
	b.WriteString("(allow file-read-metadata)\n")
	b.WriteString("(allow file-read*)\n")

	// Write isolation: default deny, allow only explicit sandbox-owned paths.
	b.WriteString("(deny file-write*)\n")
	b.WriteString("(allow file-write* (literal \"/dev/null\") (literal \"/dev/zero\") (literal \"/dev/stdout\") (literal \"/dev/stderr\") (literal \"/dev/dtracehelper\"))\n")
	fmt.Fprintf(&b, "(allow file-write* (subpath %s))\n", quoteSBPL(tmpDir))
	fmt.Fprintf(&b, "(allow file-write* (subpath %s))\n", quoteSBPL(goCacheDir))
	if r.cfg.Mode == ModeRegenRW {
		fmt.Fprintf(&b, "(allow file-write* (subpath %s))\n", quoteSBPL(workDir))
	}

	// Network policy: fail-closed default deny. Under NetworkLoopbackOnly, only explicit
	// allowlisted ports (strictly excluding DefaultBlockedLoopbackPorts and BlockedLoopbackPorts)
	// are emitted. Wildcard `localhost:*` + per-port `(deny ...)` is NOT used because macOS
	// libsandbox deterministically lets certain port numbers bypass port-specific deny rules.
	b.WriteString("(deny network*)\n")
	if r.cfg.NetworkPolicy == NetworkLoopbackOnly {
		for _, port := range r.effectiveAllowedLoopbackPorts() {
			p := strconv.Itoa(port)
			fmt.Fprintf(&b, "(allow network-outbound (remote ip \"localhost:%s\"))\n", p)
			fmt.Fprintf(&b, "(allow network-inbound (local ip \"localhost:%s\"))\n", p)
			fmt.Fprintf(&b, "(allow network-bind (local ip \"localhost:%s\"))\n", p)
		}
	}

	// Explicit path denies (placed LAST so they override all prior allows).
	denied := append([]string(nil), r.cfg.DeniedPaths...)
	for _, p := range r.cfg.DeniedPaths {
		if strings.HasSuffix(p, ".db") {
			denied = append(denied, p+"-wal", p+"-shm")
		}
	}
	for _, p := range expandPaths(denied) {
		q := quoteSBPL(p)
		fmt.Fprintf(&b, "(deny file-read* file-write* (subpath %s) (literal %s))\n", q, q)
	}

	// Explicit unix-domain socket denies (e.g. brokerd.sock).
	for _, sock := range expandPaths(r.cfg.DeniedUnixSockets) {
		q := quoteSBPL(sock)
		fmt.Fprintf(&b, "(deny file-read* file-write* (literal %s))\n", q)
		fmt.Fprintf(&b, "(deny network-outbound (remote unix-socket (path-literal %s)))\n", q)
		fmt.Fprintf(&b, "(deny network-inbound (local unix-socket (path-literal %s)))\n", q)
	}

	return b.String()
}

func resolveSandboxExec(override string) (string, error) {
	if override != "" {
		fi, err := os.Stat(override)
		if err != nil || fi.IsDir() {
			return "", fmt.Errorf("%w: %s", ErrSandboxUnavailable, override)
		}
		return override, nil
	}
	p, err := exec.LookPath("sandbox-exec")
	if err != nil {
		return "", fmt.Errorf("%w: sandbox-exec not found", ErrSandboxUnavailable)
	}
	return p, nil
}

// Run executes name/args inside a macOS sandbox-exec Seatbelt profile with env -i isolation
// and process-group SIGKILL teardown on timeout or cancellation.
func (r *Runner) Run(ctx context.Context, name string, args ...string) (RunResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	res := RunResult{
		ExitCode: -1,
		CmdHash:  CanonicalCmdHash(name, args),
	}
	if strings.TrimSpace(name) == "" {
		return res, errors.New("sandbox: empty command")
	}

	sbBin, sbErr := resolveSandboxExec(r.cfg.SandboxBinary)
	if sbErr != nil {
		if r.cfg.RequireEnforced {
			return res, sbErr
		}
	}

	workDir, tmpDir, goCacheDir, cleanup, err := r.prepareDirs()
	if err != nil {
		return res, err
	}
	defer cleanup()

	runCtx, cancel := context.WithTimeout(ctx, r.cfg.Timeout)
	defer cancel()

	var cmd *exec.Cmd
	if sbErr == nil {
		profile := r.buildSeatbeltProfile(workDir, tmpDir, goCacheDir)
		sbArgs := make([]string, 0, len(args)+3)
		sbArgs = append(sbArgs, "-p", profile, name)
		sbArgs = append(sbArgs, args...)
		cmd = exec.CommandContext(runCtx, sbBin, sbArgs...)
		res.SandboxEnforced = true
	} else {
		// Only reachable when RequireEnforced == false.
		cmd = exec.CommandContext(runCtx, name, args...)
		res.SandboxEnforced = false
	}

	cmd.Dir = workDir
	cmd.Env = buildCleanEnv(tmpDir, goCacheDir, r.cfg.ExtraEnv)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return nil
		}
		return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	}
	cmd.WaitDelay = 500 * time.Millisecond

	outBuf := &limitedBuffer{limit: r.cfg.MaxOutputBytes}
	errBuf := &limitedBuffer{limit: r.cfg.MaxOutputBytes}
	cmd.Stdout = outBuf
	cmd.Stderr = errBuf

	start := time.Now()
	runErr := cmd.Run()
	res.Duration = time.Since(start)
	res.Stdout = outBuf.Bytes()
	res.Stderr = errBuf.Bytes()
	res.StdoutDigest = digestBytes(res.Stdout)

	if runErr == nil {
		res.ExitCode = 0
		return res, nil
	}
	var exitErr *exec.ExitError
	if errors.As(runErr, &exitErr) {
		res.ExitCode = exitErr.ExitCode()
		if runCtx.Err() != nil {
			return res, runCtx.Err()
		}
		return res, nil
	}
	return res, fmt.Errorf("sandbox run %q: %w", name, runErr)
}
