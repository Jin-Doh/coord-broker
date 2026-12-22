package sandbox

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// ErrSandboxUnavailable is returned when OS-level sandboxing cannot be enforced.
var ErrSandboxUnavailable = errors.New("SANDBOX_UNAVAILABLE: OS sandbox unavailable or refused")

// Mode selects read-only verification vs scoped read-write regeneration.
type Mode string

const (
	// ModeVerifyRO mounts/exposes the worktree read-only; only TMPDIR and isolated GOCACHE are writable.
	ModeVerifyRO Mode = "verify_ro"
	// ModeRegenRW allows writes inside WorkDir plus TMPDIR and isolated GOCACHE.
	ModeRegenRW Mode = "regen_rw"
)

// NetworkPolicy controls outbound/inbound networking inside the sandbox.
type NetworkPolicy string

const (
	// NetworkDeny blocks all network access.
	NetworkDeny NetworkPolicy = "deny"
	// NetworkLoopbackOnly permits only explicit AllowedLoopbackPorts (excluding blocked control-plane ports).
	NetworkLoopbackOnly NetworkPolicy = "loopback_only"
)

const (
	// DefaultTimeout is the default execution timeout for sandboxed commands.
	DefaultTimeout = 60 * time.Second
	// DefaultMaxOutputBytes caps captured stdout/stderr per stream.
	DefaultMaxOutputBytes = 4 << 20 // 4 MiB
)

// DefaultBlockedLoopbackPorts lists daemon/broker loopback ports always denied under loopback_only.
var DefaultBlockedLoopbackPorts = []int{8200, 8300}

// Config configures a sandboxed Runner.
type Config struct {
	Mode                 Mode
	WorkDir              string
	TempDir              string
	GoCacheDir           string
	DeniedPaths          []string
	DeniedUnixSockets    []string
	NetworkPolicy        NetworkPolicy
	// AllowedLoopbackPorts lists explicit loopback ports permitted under NetworkLoopbackOnly (fail-closed allowlist).
	// Ports in DefaultBlockedLoopbackPorts or BlockedLoopbackPorts are always stripped even if listed here.
	AllowedLoopbackPorts []int
	BlockedLoopbackPorts []int
	// ExtraEnv adds explicit allowlisted KEY=VAL pairs on top of the clean env-i baseline.
	ExtraEnv        []string
	Timeout         time.Duration
	RequireEnforced bool
	MaxOutputBytes  int
	// SandboxBinary optionally overrides the platform sandbox executable path (e.g. for testing).
	SandboxBinary string
}

// RunResult captures the outcome of a sandboxed command execution, ready for SignedProof.
type RunResult struct {
	ExitCode        int           `json:"exit_code"`
	Stdout          []byte        `json:"stdout,omitempty"`
	Stderr          []byte        `json:"stderr,omitempty"`
	StdoutDigest    string        `json:"stdout_digest"`
	CmdHash         string        `json:"cmd_hash"`
	SandboxEnforced bool          `json:"sandbox_enforced"`
	Duration        time.Duration `json:"duration"`
}

// Runner executes commands inside OS-level isolation.
type Runner struct {
	cfg Config
}

// NewRunner constructs a Runner with sensible fail-closed defaults.
func NewRunner(cfg Config) *Runner {
	if cfg.Mode == "" {
		cfg.Mode = ModeVerifyRO
	}
	if cfg.NetworkPolicy == "" {
		cfg.NetworkPolicy = NetworkDeny
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = DefaultTimeout
	}
	if cfg.MaxOutputBytes <= 0 {
		cfg.MaxOutputBytes = DefaultMaxOutputBytes
	}
	return &Runner{cfg: cfg}
}

// CanonicalCmdHash returns the lowercase hex SHA-256 of command and args.
func CanonicalCmdHash(cmd string, args []string) string {
	h := sha256.New()
	h.Write([]byte(cmd))
	for _, a := range args {
		h.Write([]byte{0})
		h.Write([]byte(a))
	}
	return hex.EncodeToString(h.Sum(nil))
}

func digestBytes(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func buildCleanEnv(tmpDir, goCacheDir string, extra []string) []string {
	home := filepath.Join(tmpDir, "home")
	_ = os.MkdirAll(home, 0o700)
	env := []string{
		"PATH=/usr/local/go/bin:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin",
		"HOME=" + home,
		"TMPDIR=" + tmpDir,
		"GOCACHE=" + goCacheDir,
		"LC_ALL=C",
		"TZ=UTC",
	}
	for _, kv := range extra {
		if strings.Contains(kv, "=") && !strings.ContainsRune(kv, 0) {
			env = append(env, kv)
		}
	}
	return env
}

func expandPaths(paths []string) []string {
	seen := make(map[string]struct{}, len(paths)*2)
	out := make([]string, 0, len(paths)*2)
	add := func(p string) {
		p = filepath.Clean(p)
		if p == "" || p == "." {
			return
		}
		if _, ok := seen[p]; !ok {
			seen[p] = struct{}{}
			out = append(out, p)
		}
	}
	for _, raw := range paths {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		if strings.HasPrefix(raw, "~/") {
			if home, err := os.UserHomeDir(); err == nil && home != "" {
				raw = filepath.Join(home, raw[2:])
			}
		}
		abs, err := filepath.Abs(raw)
		if err != nil {
			abs = raw
		}
		add(abs)
		if resolved, err := filepath.EvalSymlinks(abs); err == nil {
			add(resolved)
		} else {
			// Resolve parent dir so /var/... -> /private/var/... works even for non-existent files.
			dir := filepath.Dir(abs)
			if rDir, rErr := filepath.EvalSymlinks(dir); rErr == nil {
				add(filepath.Join(rDir, filepath.Base(abs)))
			}
		}
	}
	return out
}

func expandDeniedPaths(paths []string) []string {
	raw := make([]string, 0, len(paths)*2)
	for _, p := range paths {
		raw = append(raw, p)
		if strings.HasSuffix(p, ".db") {
			raw = append(raw, p+"-wal", p+"-shm")
		}
	}
	return expandPaths(raw)
}

func (r *Runner) effectiveBlockedPorts() []int {
	seen := make(map[int]struct{})
	out := make([]int, 0, len(DefaultBlockedLoopbackPorts)+len(r.cfg.BlockedLoopbackPorts))
	for _, p := range DefaultBlockedLoopbackPorts {
		if p > 0 {
			seen[p] = struct{}{}
			out = append(out, p)
		}
	}
	for _, p := range r.cfg.BlockedLoopbackPorts {
		if p > 0 {
			if _, ok := seen[p]; !ok {
				seen[p] = struct{}{}
				out = append(out, p)
			}
		}
	}
	return out
}

func (r *Runner) effectiveAllowedLoopbackPorts() []int {
	blocked := make(map[int]struct{})
	for _, p := range r.effectiveBlockedPorts() {
		blocked[p] = struct{}{}
	}
	seen := make(map[int]struct{}, len(r.cfg.AllowedLoopbackPorts))
	out := make([]int, 0, len(r.cfg.AllowedLoopbackPorts))
	for _, p := range r.cfg.AllowedLoopbackPorts {
		if p <= 0 || p > 65535 {
			continue
		}
		if _, isBlocked := blocked[p]; isBlocked {
			continue
		}
		if _, ok := seen[p]; !ok {
			seen[p] = struct{}{}
			out = append(out, p)
		}
	}
	return out
}

func (r *Runner) prepareDirs() (workDir, tmpDir, goCacheDir string, cleanup func(), err error) {
	if r.cfg.WorkDir == "" {
		return "", "", "", func() {}, errors.New("sandbox: WorkDir is required")
	}
	workAbs, err := filepath.Abs(r.cfg.WorkDir)
	if err != nil {
		return "", "", "", func() {}, fmt.Errorf("sandbox: abs WorkDir %q: %w", r.cfg.WorkDir, err)
	}
	if rw, rErr := filepath.EvalSymlinks(workAbs); rErr == nil {
		workAbs = rw
	}

	var toRemove []string
	cleanup = func() {
		for _, d := range toRemove {
			_ = os.RemoveAll(d)
		}
	}

	tmpDir = r.cfg.TempDir
	if tmpDir == "" {
		td, tdErr := os.MkdirTemp("", "coord-sb-tmp-*")
		if tdErr != nil {
			return "", "", "", func() {}, fmt.Errorf("sandbox: create TempDir: %w", tdErr)
		}
		tmpDir = td
		toRemove = append(toRemove, td)
	} else {
		if mkErr := os.MkdirAll(tmpDir, 0o700); mkErr != nil {
			cleanup()
			return "", "", "", func() {}, fmt.Errorf("sandbox: mkdir TempDir %q: %w", tmpDir, mkErr)
		}
	}
	if rt, rErr := filepath.EvalSymlinks(tmpDir); rErr == nil {
		tmpDir = rt
	}

	goCacheDir = r.cfg.GoCacheDir
	if goCacheDir == "" {
		gc := filepath.Join(tmpDir, "sandbox-gocache")
		if mkErr := os.MkdirAll(gc, 0o700); mkErr != nil {
			cleanup()
			return "", "", "", func() {}, fmt.Errorf("sandbox: mkdir sandbox-gocache: %w", mkErr)
		}
		goCacheDir = gc
	} else {
		if mkErr := os.MkdirAll(goCacheDir, 0o700); mkErr != nil {
			cleanup()
			return "", "", "", func() {}, fmt.Errorf("sandbox: mkdir GoCacheDir %q: %w", goCacheDir, mkErr)
		}
	}
	if rg, rErr := filepath.EvalSymlinks(goCacheDir); rErr == nil {
		goCacheDir = rg
	}
	return workAbs, tmpDir, goCacheDir, cleanup, nil
}

type limitedBuffer struct {
	buf   bytes.Buffer
	limit int
}

func (l *limitedBuffer) Write(p []byte) (int, error) {
	if l.limit <= 0 {
		return l.buf.Write(p)
	}
	rem := l.limit - l.buf.Len()
	if rem > 0 {
		if len(p) > rem {
			l.buf.Write(p[:rem])
		} else {
			l.buf.Write(p)
		}
	}
	// Report full len(p) so child writes don't fail with short write.
	return len(p), nil
}

func (l *limitedBuffer) Bytes() []byte {
	return l.buf.Bytes()
}
