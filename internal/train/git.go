package train

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
)

func runGit(ctx context.Context, dir string, extraEnv []string, args ...string) (string, string, error) {
	cmdArgs := make([]string, 0, len(args)+2)
	cmdArgs = append(cmdArgs, "-C", dir)
	cmdArgs = append(cmdArgs, args...)
	cmd := exec.CommandContext(ctx, "git", cmdArgs...)
	if len(extraEnv) > 0 {
		cmd.Env = append(os.Environ(), extraEnv...)
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	if err != nil {
		return stdout.String(), stderr.String(), fmt.Errorf("git %s: %w (%s)", strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}
	return stdout.String(), stderr.String(), nil
}

func resolveRefSHA(ctx context.Context, repoRoot, ref string) (string, error) {
	out, _, err := runGit(ctx, repoRoot, nil, "rev-parse", "--verify", ref+"^{commit}")
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(out), nil
}

func updateRef(ctx context.Context, repoRoot, ref, newSHA string) error {
	_, _, err := runGit(ctx, repoRoot, nil, "update-ref", ref, newSHA)
	return err
}

func lsRemoteMainSHA(ctx context.Context, repoRoot, remote string) (string, error) {
	out, _, err := runGit(ctx, repoRoot, nil, "ls-remote", remote, "refs/heads/main")
	if err != nil {
		return "", err
	}
	line := strings.TrimSpace(out)
	if line == "" {
		return "", fmt.Errorf("remote %s has no refs/heads/main", remote)
	}
	fields := strings.Fields(line)
	if len(fields) < 1 {
		return "", fmt.Errorf("unexpected ls-remote output: %q", line)
	}
	return fields[0], nil
}

func fetchMainRef(ctx context.Context, repoRoot, remote string) (string, error) {
	if _, _, err := runGit(ctx, repoRoot, nil, "fetch", remote, "refs/heads/main"); err != nil {
		return "", err
	}
	return resolveRefSHA(ctx, repoRoot, "FETCH_HEAD")
}

func gitTreeOID(ctx context.Context, dir, ref string) (string, error) {
	out, _, err := runGit(ctx, dir, nil, "rev-parse", ref+"^{tree}")
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(out), nil
}
