package qa_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/crypto"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

var (
	buildOnce sync.Once
	builtBin  string
	buildErr  error
)

// brokerBinary compiles the real coord-broker binary once per test process.
func brokerBinary(t *testing.T) string {
	t.Helper()
	buildOnce.Do(func() {
		dir, err := os.MkdirTemp("", "coord-qa-bin-*")
		if err != nil {
			buildErr = err
			return
		}
		out := filepath.Join(dir, "coord-broker")
		cmd := exec.Command("go", "build", "-o", out, "../cmd/coord-broker")
		if b, err := cmd.CombinedOutput(); err != nil {
			buildErr = &buildFailure{err: err, out: string(b)}
			return
		}
		builtBin = out
	})
	if buildErr != nil {
		t.Fatalf("build coord-broker binary: %v", buildErr)
	}
	return builtBin
}

type buildFailure struct {
	err error
	out string
}

func (f *buildFailure) Error() string { return f.err.Error() + "\n" + f.out }

func openQAStore(t *testing.T) (*store.Store, string) {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "broker.db")
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatalf("store.Open(%s): %v", dbPath, err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st, dbPath
}

func mustKeyPair(t *testing.T) crypto.KeyPair {
	t.Helper()
	kp, err := crypto.GenerateKeyPair()
	if err != nil {
		t.Fatalf("crypto.GenerateKeyPair: %v", err)
	}
	return kp
}

func mustSignCanonical(t *testing.T, priv ed25519.PrivateKey, v any) string {
	t.Helper()
	sig, err := crypto.SignCanonical(priv, v)
	if err != nil {
		t.Fatalf("crypto.SignCanonical: %v", err)
	}
	return sig
}

func runGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	if dir != "" {
		cmd.Dir = dir
	}
	cmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=QA",
		"GIT_AUTHOR_EMAIL=qa@example.com",
		"GIT_COMMITTER_NAME=QA",
		"GIT_COMMITTER_EMAIL=qa@example.com",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %s (dir=%s): %v\n%s", strings.Join(args, " "), dir, err, out)
	}
	return strings.TrimSpace(string(out))
}

func initTempGitRepo(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	runGit(t, root, "init", "-b", "main")
	if err := os.WriteFile(filepath.Join(root, "README.md"), []byte("hello qa\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(t, root, "add", "-A")
	runGit(t, root, "commit", "-m", "initial")
	return root
}

// initBareAndClone creates a bare origin remote and one working clone with an initial commit on main.
func initBareAndClone(t *testing.T) (bareDir, workDir, initialSHA string) {
	t.Helper()
	root := t.TempDir()
	bareDir = filepath.Join(root, "origin.git")
	workDir = filepath.Join(root, "main")

	runGit(t, "", "init", "--bare", "-b", "main", bareDir)
	runGit(t, "", "clone", bareDir, workDir)
	runGit(t, workDir, "checkout", "-B", "main")
	if err := os.WriteFile(filepath.Join(workDir, "go.mod"), []byte("module example.com/qarepo\n\ngo 1.24\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(workDir, "README.md"), []byte("hello qa\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(t, workDir, "add", "-A")
	runGit(t, workDir, "commit", "-m", "initial")
	runGit(t, workDir, "push", "-u", "origin", "main")
	initialSHA = runGit(t, workDir, "rev-parse", "HEAD")
	return bareDir, workDir, initialSHA
}

func runCLI(ctx context.Context, bin string, env []string, stdin string, args ...string) (stdout, stderr string, exitCode int) {
	cmd := exec.CommandContext(ctx, bin, args...)
	if len(env) > 0 {
		cmd.Env = append(os.Environ(), env...)
	}
	if stdin != "" {
		cmd.Stdin = strings.NewReader(stdin)
	}
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	err := cmd.Run()
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok {
			exitCode = ee.ExitCode()
		} else {
			exitCode = -1
		}
	}
	return outBuf.String(), errBuf.String(), exitCode
}

func mustJSON(t *testing.T, v any) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	return b
}

func waitTime() time.Time { return time.Now().UTC() }

func waitForFile(t *testing.T, path string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(path); err == nil {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for file %s", path)
}
