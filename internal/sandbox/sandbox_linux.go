//go:build linux

package sandbox

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"time"
)

func resolveBwrap(override string) (string, error) {
	if override != "" {
		fi, err := os.Stat(override)
		if err != nil || fi.IsDir() {
			return "", fmt.Errorf("%w: %s", ErrSandboxUnavailable, override)
		}
		return override, nil
	}
	p, err := exec.LookPath("bwrap")
	if err != nil {
		return "", fmt.Errorf("%w: bwrap not found", ErrSandboxUnavailable)
	}
	return p, nil
}

// Run executes name/args inside bubblewrap isolation on Linux.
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

	bwrap, bErr := resolveBwrap(r.cfg.SandboxBinary)
	if bErr != nil && r.cfg.RequireEnforced {
		return res, bErr
	}
	if r.cfg.NetworkPolicy == NetworkLoopbackOnly && len(r.effectiveAllowedLoopbackPorts()) > 0 {
		if r.cfg.RequireEnforced {
			return res, fmt.Errorf("%w: linux bubblewrap cannot enforce per-port NetworkLoopbackOnly allowlist", ErrSandboxUnavailable)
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
	if bErr == nil {
		bArgs := []string{
			"--die-with-parent",
			"--unshare-pid",
			"--unshare-ipc",
			"--unshare-uts",
			"--unshare-net",
			"--clearenv",
			"--ro-bind", "/", "/",
			"--dev", "/dev",
			"--proc", "/proc",
			"--bind", tmpDir, tmpDir,
			"--bind", goCacheDir, goCacheDir,
		}
		if r.cfg.Mode == ModeRegenRW {
			bArgs = append(bArgs, "--bind", workDir, workDir)
		} else {
			bArgs = append(bArgs, "--ro-bind", workDir, workDir)
		}
		denied := append(expandDeniedPaths(r.cfg.DeniedPaths), expandPaths(r.cfg.DeniedUnixSockets)...)
		for _, p := range expandPaths(denied) {
			if fi, sErr := os.Stat(p); sErr == nil {
				if fi.IsDir() {
					bArgs = append(bArgs, "--tmpfs", p)
				} else {
					bArgs = append(bArgs, "--ro-bind", "/dev/null", p)
				}
			}
		}
		for _, kv := range buildCleanEnv(tmpDir, goCacheDir, r.cfg.ExtraEnv) {
			k, v, ok := strings.Cut(kv, "=")
			if ok {
				bArgs = append(bArgs, "--setenv", k, v)
			}
		}
		bArgs = append(bArgs, "--chdir", workDir, "--", name)
		bArgs = append(bArgs, args...)
		cmd = exec.CommandContext(runCtx, bwrap, bArgs...)
		res.SandboxEnforced = true
	} else {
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
