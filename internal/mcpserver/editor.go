package mcpserver

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/Jin-Doh/coord-broker/internal/store"
)

const (
	rscodeCLIBin  = "/Applications/RSCode.app/Contents/Resources/app/bin/code"
	rscodeAppPath = "/Applications/RSCode.app"
)

func canonDir(p string) string {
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

type editorLauncher struct {
	name       string
	bin        string
	argsPrefix []string
	isMacOpen  bool
}

func findEditorLauncher(preferred string) (editorLauncher, bool) {
	pref := strings.ToLower(strings.TrimSpace(preferred))
	if pref == "" {
		pref = strings.ToLower(strings.TrimSpace(os.Getenv("COORD_EDITOR")))
	}

	candidates := []editorLauncher{}
	if fi, err := os.Stat(rscodeCLIBin); err == nil && !fi.IsDir() {
		candidates = append(candidates, editorLauncher{name: "rscode", bin: rscodeCLIBin, argsPrefix: []string{"-r"}})
	}
	if p, err := exec.LookPath("rscode"); err == nil && p != "" {
		candidates = append(candidates, editorLauncher{name: "rscode", bin: p, argsPrefix: []string{"-r"}})
	}
	if fi, err := os.Stat(rscodeAppPath); err == nil && fi.IsDir() {
		candidates = append(candidates, editorLauncher{name: "rscode", bin: "/usr/bin/open", argsPrefix: []string{"-a", rscodeAppPath}, isMacOpen: true})
	}
	for _, spec := range []struct {
		name string
		cli  string
		flag string
	}{
		{"vscode", "code", "-r"},
		{"cursor", "cursor", "-r"},
		{"windsurf", "windsurf", "-r"},
		{"zed", "zed", ""},
	} {
		if p, err := exec.LookPath(spec.cli); err == nil && p != "" {
			var prefix []string
			if spec.flag != "" {
				prefix = []string{spec.flag}
			}
			candidates = append(candidates, editorLauncher{name: spec.name, bin: p, argsPrefix: prefix})
		}
	}

	if len(candidates) == 0 {
		return editorLauncher{}, false
	}
	if pref != "" {
		for _, c := range candidates {
			if c.name == pref {
				return c, true
			}
		}
		if p, err := exec.LookPath(pref); err == nil && p != "" {
			return editorLauncher{name: pref, bin: p}, true
		}
	}
	return candidates[0], true
}

// resolveAllowedEditorPath ensures the editor can only open paths within a repo or worktree registered in coord-broker.
func resolveAllowedEditorPath(st *store.Store, repoRoot, worktreePath, relPath string) (workspaceDir, targetPath string, err error) {
	rawWS := strings.TrimSpace(worktreePath)
	if rawWS == "" {
		rawWS = strings.TrimSpace(repoRoot)
	}
	if rawWS == "" {
		return "", "", errors.New("repo_root or worktree_path is required")
	}
	ws := canonDir(rawWS)
	fi, statErr := os.Stat(ws)
	if statErr != nil || !fi.IsDir() {
		return "", "", fmt.Errorf("workspace directory not found: %s", ws)
	}

	sessions, err := st.ListActiveSessions("", true)
	if err != nil {
		return "", "", err
	}
	allowed := false
	for _, s := range sessions {
		if ws == canonDir(s.WorktreePath) || ws == canonDir(s.RepoRoot) {
			allowed = true
			break
		}
	}
	if !allowed {
		return "", "", fmt.Errorf("workspace is not registered in coord-broker: %s", ws)
	}

	rel := strings.TrimSpace(relPath)
	if rel == "" {
		return ws, ws, nil
	}
	joined := filepath.Join(ws, filepath.FromSlash(rel))
	relCheck, relErr := filepath.Rel(ws, joined)
	if relErr != nil || relCheck == ".." || strings.HasPrefix(relCheck, ".."+string(filepath.Separator)) || filepath.IsAbs(relCheck) {
		return "", "", fmt.Errorf("path escapes workspace boundary: %s", rel)
	}
	absTarget := canonDir(joined)
	if realRel, rErr := filepath.Rel(ws, absTarget); rErr != nil || realRel == ".." || strings.HasPrefix(realRel, ".."+string(filepath.Separator)) {
		return "", "", fmt.Errorf("symlink escapes workspace boundary: %s", rel)
	}
	if _, tErr := os.Stat(absTarget); tErr != nil {
		return "", "", fmt.Errorf("target file not found: %s", rel)
	}
	return ws, absTarget, nil
}

func launchEditor(preferred, workspaceDir, targetPath string) (string, error) {
	launcher, ok := findEditorLauncher(preferred)
	if !ok {
		return "", errors.New("no supported editor CLI found (set COORD_EDITOR or install RSCode / VS Code / Cursor / Zed)")
	}
	args := append([]string(nil), launcher.argsPrefix...)
	if launcher.isMacOpen {
		args = append(args, targetPath)
	} else if targetPath != "" && targetPath != workspaceDir {
		args = append(args, workspaceDir, targetPath)
	} else {
		args = append(args, workspaceDir)
	}
	cmd := exec.Command(launcher.bin, args...)
	if err := cmd.Start(); err != nil {
		return "", fmt.Errorf("launch %s failed: %w", launcher.name, err)
	}
	go func() {
		_ = cmd.Wait()
	}()
	return launcher.name, nil
}
