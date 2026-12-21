package hooks

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/Jin-Doh/coord-broker/internal/model"
	"github.com/Jin-Doh/coord-broker/internal/reconcile"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

// GuardConflict describes one sibling session claim blocking staged files.
type GuardConflict struct {
	OtherSessionID string   `json:"other_session_id"`
	Branch         string   `json:"branch,omitempty"`
	OverlapPaths   []string `json:"overlap_paths"`
}

// GuardPreCommitResult is the structured result returned by CheckPreCommitGuard.
type GuardPreCommitResult struct {
	Allowed      bool            `json:"allowed"`
	SessionID    string          `json:"session_id,omitempty"`
	RepoRoot     string          `json:"repo_root,omitempty"`
	WorktreePath string          `json:"worktree_path,omitempty"`
	StagedFiles  []string        `json:"staged_files,omitempty"`
	Blocked      []GuardConflict `json:"blocked,omitempty"`
	Note         string          `json:"note,omitempty"`
}

func canonicalWT(p string) string {
	p = strings.TrimSpace(p)
	if p == "" {
		return ""
	}
	if abs, err := filepath.Abs(p); err == nil {
		p = abs
	}
	if real, err := filepath.EvalSymlinks(p); err == nil {
		p = real
	}
	return filepath.Clean(p)
}

func listStagedFiles(ctx context.Context, wtPath string) ([]string, error) {
	gctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	cmd := exec.CommandContext(gctx, "git", "-C", wtPath, "diff", "--cached", "--name-only", "--diff-filter=ACMRD")
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("git diff --cached failed: %w (%s)", err, strings.TrimSpace(stderr.String()))
	}
	seen := make(map[string]struct{})
	var files []string
	for _, line := range strings.Split(stdout.String(), "\n") {
		p := normalizeClaimPath(line)
		if p == "" {
			continue
		}
		if _, dup := seen[p]; !dup {
			seen[p] = struct{}{}
			files = append(files, p)
		}
	}
	sort.Strings(files)
	return files, nil
}

// CheckPreCommitGuard checks whether staged files in cwd overlap any active sibling session's claimed paths.
// It does not install or alter any git core.hooksPath configuration.
func CheckPreCommitGuard(ctx context.Context, st *store.Store, cwd, explicitSessionID string) (GuardPreCommitResult, error) {
	if strings.TrimSpace(cwd) == "" {
		cwd, _ = os.Getwd()
	}
	repoRoot, wtPath, _, _, _, ok := reconcile.ResolveGitInfo(ctx, cwd)
	if !ok || repoRoot == "" || wtPath == "" {
		return GuardPreCommitResult{Allowed: true, Note: "not inside a git repository"}, nil
	}

	staged, err := listStagedFiles(ctx, wtPath)
	if err != nil {
		return GuardPreCommitResult{}, err
	}
	if len(staged) == 0 {
		return GuardPreCommitResult{
			Allowed:      true,
			RepoRoot:     repoRoot,
			WorktreePath: wtPath,
			Note:         "no staged files",
		}, nil
	}

	active, err := st.ListActiveSessions("", false)
	if err != nil {
		return GuardPreCommitResult{}, err
	}

	canonRoot := canonicalWT(repoRoot)
	canonWT := canonicalWT(wtPath)

	selfID := strings.TrimSpace(explicitSessionID)
	if selfID == "" {
		selfID = strings.TrimSpace(os.Getenv("COORD_SESSION_ID"))
	}
	if selfID == "" {
		for _, s := range active {
			if canonicalWT(s.RepoRoot) == canonRoot && canonicalWT(s.WorktreePath) == canonWT {
				selfID = s.SessionID
				break
			}
		}
	}

	var blocked []GuardConflict
	for _, sib := range active {
		if sib.Status == model.StatusDone {
			continue
		}
		if canonicalWT(sib.RepoRoot) != canonRoot {
			continue
		}
		if selfID != "" && sib.SessionID == selfID {
			continue
		}
		if selfID == "" && canonicalWT(sib.WorktreePath) == canonWT {
			continue
		}
		ov := findPathOverlaps(staged, sib.ClaimedPaths)
		if len(ov) > 0 {
			blocked = append(blocked, GuardConflict{
				OtherSessionID: sib.SessionID,
				Branch:         sib.Branch,
				OverlapPaths:   ov,
			})
		}
	}

	return GuardPreCommitResult{
		Allowed:      len(blocked) == 0,
		SessionID:    selfID,
		RepoRoot:     repoRoot,
		WorktreePath: wtPath,
		StagedFiles:  staged,
		Blocked:      blocked,
	}, nil
}
