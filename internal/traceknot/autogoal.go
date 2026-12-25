package traceknot

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/Jin-Doh/coord-broker/internal/reconcile"
	"github.com/Jin-Doh/coord-broker/internal/store"
)

// BasisIDAutoSession identifies the synthesized test basis item for an auto-locked goal.
const BasisIDAutoSession = "B-AUTO-SESSION"

const (
	autoGoalConfigFilename = ".coord-goal.json"
	maxAutoPromptRunes     = 200
)

// AutoGoalRequest describes the context needed to idempotently lock a heuristic GoalContract.
type AutoGoalRequest struct {
	SessionID         string
	RepoRoot          string
	WorktreePath      string
	Branch            string
	TouchedFiles      []string
	UserPromptSummary string
}

type repoAutoGoalConfig struct {
	Summary     string       `json:"summary,omitempty"`
	Assurance   string       `json:"assurance,omitempty"`
	Basis       []BasisItem  `json:"basis,omitempty"`
	Obligations []Obligation `json:"obligations,omitempty"`
}

type packageJSON struct {
	Scripts map[string]string `json:"scripts"`
}

// EnsureAutoGoal idempotently ensures req.SessionID has an active locked GoalContract.
// If a locked goal already exists, it returns (existing, false, nil).
// Otherwise it loads <repoRoot>/.coord-goal.json when present or synthesizes lightweight local
// command obligations from the repo stack and req.TouchedFiles, always enabling AutoFinalAudit.
func EnsureAutoGoal(ctx context.Context, st *store.Store, req AutoGoalRequest) (GoalContract, bool, error) {
	if st == nil || st.DB() == nil {
		return GoalContract{}, false, errors.New("store is required")
	}
	req.SessionID = strings.TrimSpace(req.SessionID)
	if req.SessionID == "" {
		return GoalContract{}, false, errors.New("session_id is required")
	}

	// Confirmed subagents must never auto-lock phantom goals that could interfere with their parent session.
	if sess, sErr := st.GetSession(req.SessionID); sErr == nil && strings.TrimSpace(sess.ParentConversationID) != "" {
		return GoalContract{}, false, nil
	}

	existing, err := GetActiveGoalForSession(ctx, st, req.SessionID)
	if err == nil && existing != nil {
		return *existing, false, nil
	}
	if err != nil && !errors.Is(err, ErrNoLockedGoal) && !errors.Is(err, store.ErrNotFound) {
		return GoalContract{}, false, err
	}

	repoRoot := strings.TrimSpace(req.RepoRoot)
	wtPath := strings.TrimSpace(req.WorktreePath)
	branch := strings.TrimSpace(req.Branch)
	probeDir := wtPath
	if probeDir == "" {
		probeDir = repoRoot
	}
	if probeDir != "" && (repoRoot == "" || branch == "" || wtPath == "") {
		gitCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		rr, resolvedWT, br, _, _, ok := reconcile.ResolveGitInfo(gitCtx, probeDir)
		cancel()
		if ok {
			if repoRoot == "" {
				repoRoot = rr
			}
			if wtPath == "" && resolvedWT != "" {
				wtPath = resolvedWT
			}
			if branch == "" {
				branch = br
			}
		}
	}
	if wtPath == "" {
		wtPath = repoRoot
	}
	if probeDir == "" {
		probeDir = wtPath
	}

	touched := normalizeTouchedFiles(req.TouchedFiles, repoRoot, wtPath)
	promptText := truncateRunes(strings.TrimSpace(req.UserPromptSummary), maxAutoPromptRunes)
	if promptText == "" {
		promptText = fallbackAutoGoalSummary(touched)
	}

	var goal GoalContract
	if cfg, ok := loadRepoAutoGoalConfig(wtPath, repoRoot); ok {
		goal = buildGoalFromConfig(req.SessionID, repoRoot, wtPath, branch, promptText, cfg)
	} else {
		goal = synthesizeHeuristicGoal(req.SessionID, repoRoot, wtPath, branch, probeDir, touched, promptText)
	}

	locked, lockErr := LockGoal(ctx, st, goal)
	if lockErr != nil {
		if errors.Is(lockErr, ErrRatchetViolation) {
			// Concurrent auto-lock race: return the winner idempotently.
			if cur, gErr := GetActiveGoalForSession(ctx, st, req.SessionID); gErr == nil && cur != nil {
				return *cur, false, nil
			}
		}
		return GoalContract{}, false, lockErr
	}
	return locked, true, nil
}

func loadRepoAutoGoalConfig(worktreePath, repoRoot string) (repoAutoGoalConfig, bool) {
	candidates := make([]string, 0, 2)
	if strings.TrimSpace(worktreePath) != "" {
		candidates = append(candidates, filepath.Join(worktreePath, autoGoalConfigFilename))
	}
	if strings.TrimSpace(repoRoot) != "" && canonicalRepoPath(repoRoot) != canonicalRepoPath(worktreePath) {
		candidates = append(candidates, filepath.Join(repoRoot, autoGoalConfigFilename))
	}
	for _, p := range candidates {
		raw, err := os.ReadFile(p)
		if err != nil {
			continue
		}
		var cfg repoAutoGoalConfig
		if err := json.Unmarshal(raw, &cfg); err != nil {
			continue
		}
		if len(cfg.Obligations) == 0 && len(cfg.Basis) == 0 {
			continue
		}
		return cfg, true
	}
	return repoAutoGoalConfig{}, false
}

func buildGoalFromConfig(sessionID, repoRoot, wtPath, branch, promptText string, cfg repoAutoGoalConfig) GoalContract {
	assurance := strings.ToLower(strings.TrimSpace(cfg.Assurance))
	if assurance == "" {
		assurance = AssuranceLocal
	}
	summary := strings.TrimSpace(cfg.Summary)
	if summary == "" {
		summary = promptText
	}
	basis := append([]BasisItem(nil), cfg.Basis...)
	if !hasBasisID(basis, BasisIDAutoSession) {
		basis = append(basis, BasisItem{
			ID:     BasisIDAutoSession,
			Kind:   "request",
			Origin: "explicit",
			Text:   promptText,
		})
	}
	obs := append([]Obligation(nil), cfg.Obligations...)
	return GoalContract{
		SessionID:      sessionID,
		RepoRoot:       repoRoot,
		WorktreePath:   wtPath,
		Branch:         branch,
		Summary:        summary,
		Assurance:      assurance,
		AutoFinalAudit: true,
		Basis:          basis,
		Obligations:    obs,
	}
}

func synthesizeHeuristicGoal(sessionID, repoRoot, wtPath, branch, probeDir string, touched []string, promptText string) GoalContract {
	basis := []BasisItem{
		{
			ID:     BasisIDAutoSession,
			Kind:   "request",
			Origin: "explicit",
			Text:   promptText,
		},
	}

	var obligations []Obligation
	if probeDir != "" {
		// Go stack detection.
		if fileExists(filepath.Join(probeDir, "go.mod")) && shouldIncludeGoObligations(touched) {
			testArgs := []string{"test", "-count=1"}
			pkgs := goTestPackagesForTouched(probeDir, touched)
			testArgs = append(testArgs, pkgs...)

			obligations = append(obligations,
				Obligation{
					ID:              "OBL-AUTO-GO-VET",
					BasisIDs:        []string{BasisIDAutoSession},
					Summary:         "Run go vet on repository",
					ExpectedResult:  "go vet exits 0 with no issues",
					RiskLevel:       RiskR2,
					Mandatory:       true,
					ExecKind:        ExecKindCommand,
					MinIndependence: IndSeparateContext,
					Executable:      "go",
					Argv:            []string{"vet", "./..."},
					TimeoutSeconds:  120,
				},
				Obligation{
					ID:              "OBL-AUTO-GO-TEST",
					BasisIDs:        []string{BasisIDAutoSession},
					Summary:         fmt.Sprintf("Run go test for %s", strings.Join(pkgs, " ")),
					ExpectedResult:  "go test exits 0 with all tests passing",
					RiskLevel:       RiskR2,
					Mandatory:       true,
					ExecKind:        ExecKindCommand,
					MinIndependence: IndSeparateContext,
					Executable:      "go",
					Argv:            testArgs,
					TimeoutSeconds:  180,
				},
			)
		}

		// JS/TS stack detection at repo root and web/.
		if shouldIncludePackageJSON(touched, "") {
			obligations = append(obligations, synthesizeJSObligations(probeDir, "", "OBL-AUTO-JS")...)
		}
		if shouldIncludePackageJSON(touched, "web") {
			obligations = append(obligations, synthesizeJSObligations(probeDir, "web", "OBL-AUTO-WEB")...)
		}
	}

	return GoalContract{
		SessionID:      sessionID,
		RepoRoot:       repoRoot,
		WorktreePath:   wtPath,
		Branch:         branch,
		Summary:        promptText,
		Assurance:      AssuranceLocal,
		AutoFinalAudit: true,
		Basis:          basis,
		Obligations:    obligations,
	}
}

func shouldIncludeGoObligations(touched []string) bool {
	if len(touched) == 0 {
		return true
	}
	for _, f := range touched {
		ext := strings.ToLower(filepath.Ext(f))
		base := strings.ToLower(filepath.Base(f))
		if ext == ".go" || base == "go.mod" || base == "go.sum" {
			return true
		}
	}
	return false
}

func goTestPackagesForTouched(probeDir string, touched []string) []string {
	if len(touched) == 0 {
		return []string{"./..."}
	}
	dirSet := make(map[string]struct{})
	for _, f := range touched {
		if strings.ToLower(filepath.Ext(f)) != ".go" {
			continue
		}
		dir := filepath.ToSlash(filepath.Dir(f))
		if dir == "." || dir == "" {
			dirSet["."] = struct{}{}
			continue
		}
		fullDir := filepath.Join(probeDir, filepath.FromSlash(dir))
		if info, err := os.Stat(fullDir); err == nil && info.IsDir() {
			dirSet["./"+strings.TrimPrefix(dir, "./")] = struct{}{}
		}
	}
	if len(dirSet) == 0 {
		return []string{"./..."}
	}
	pkgs := make([]string, 0, len(dirSet))
	for p := range dirSet {
		pkgs = append(pkgs, p)
	}
	sort.Strings(pkgs)
	return pkgs
}

func shouldIncludePackageJSON(touched []string, subdir string) bool {
	if len(touched) == 0 {
		return true
	}
	for _, f := range touched {
		isWeb := f == "web" || strings.HasPrefix(f, "web/")
		if subdir == "web" && !isWeb {
			continue
		}
		if subdir == "" && isWeb {
			continue
		}
		ext := strings.ToLower(filepath.Ext(f))
		base := strings.ToLower(filepath.Base(f))
		switch ext {
		case ".ts", ".tsx", ".js", ".jsx", ".mjs", ".cjs", ".css", ".html", ".svelte", ".vue":
			return true
		}
		if base == "package.json" || base == "tsconfig.json" || strings.HasPrefix(base, "vite.config") {
			return true
		}
	}
	return false
}

func synthesizeJSObligations(probeDir, subdir, idPrefix string) []Obligation {
	pkgDir := probeDir
	if subdir != "" {
		pkgDir = filepath.Join(probeDir, subdir)
	}
	raw, err := os.ReadFile(filepath.Join(pkgDir, "package.json"))
	if err != nil {
		return nil
	}
	var pkg packageJSON
	if err := json.Unmarshal(raw, &pkg); err != nil || len(pkg.Scripts) == 0 {
		return nil
	}

	runner := "npm"
	if fileExists(filepath.Join(pkgDir, "bun.lock")) ||
		fileExists(filepath.Join(pkgDir, "bun.lockb")) ||
		fileExists(filepath.Join(probeDir, "bun.lock")) ||
		fileExists(filepath.Join(probeDir, "bun.lockb")) {
		runner = "bun"
	}

	var out []Obligation
	for _, scriptName := range []string{"typecheck", "test", "build"} {
		scriptBody, exists := pkg.Scripts[scriptName]
		if !exists || strings.TrimSpace(scriptBody) == "" {
			continue
		}
		if scriptName == "test" && strings.Contains(strings.ToLower(scriptBody), "no test specified") {
			continue
		}
		out = append(out, Obligation{
			ID:              fmt.Sprintf("%s-%s", idPrefix, strings.ToUpper(scriptName)),
			BasisIDs:        []string{BasisIDAutoSession},
			Summary:         fmt.Sprintf("Run %s run %s%s", runner, scriptName, workdirLabel(subdir)),
			ExpectedResult:  fmt.Sprintf("%s run %s exits 0", runner, scriptName),
			RiskLevel:       RiskR2,
			Mandatory:       true,
			ExecKind:        ExecKindCommand,
			MinIndependence: IndSeparateContext,
			Executable:      runner,
			Argv:            []string{"run", scriptName},
			Workdir:         subdir,
			TimeoutSeconds:  180,
		})
	}
	return out
}

func workdirLabel(subdir string) string {
	if subdir == "" {
		return ""
	}
	return " in " + subdir
}

func normalizeTouchedFiles(files []string, repoRoot, wtPath string) []string {
	if len(files) == 0 {
		return nil
	}
	roots := make([]string, 0, 2)
	if r := canonicalRepoPath(wtPath); r != "" {
		roots = append(roots, r)
	}
	if r := canonicalRepoPath(repoRoot); r != "" {
		roots = append(roots, r)
	}
	seen := make(map[string]struct{}, len(files))
	out := make([]string, 0, len(files))
	for _, raw := range files {
		p := strings.TrimSpace(raw)
		if p == "" {
			continue
		}
		if filepath.IsAbs(p) {
			cp := canonicalRepoPath(p)
			for _, root := range roots {
				if rel, err := filepath.Rel(root, cp); err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
					p = rel
					break
				}
			}
		}
		norm := normalizeScopePath(p)
		if norm == "" || norm == "." {
			continue
		}
		if _, dup := seen[norm]; dup {
			continue
		}
		seen[norm] = struct{}{}
		out = append(out, norm)
	}
	sort.Strings(out)
	return out
}

func fallbackAutoGoalSummary(touched []string) string {
	if len(touched) == 0 {
		return "Verify session changes against repository checks and final hardcoding audit"
	}
	dirSet := make(map[string]struct{})
	for _, f := range touched {
		d := filepath.ToSlash(filepath.Dir(f))
		if d == "." || d == "" {
			dirSet[f] = struct{}{}
		} else {
			dirSet[d] = struct{}{}
		}
	}
	areas := make([]string, 0, len(dirSet))
	for a := range dirSet {
		areas = append(areas, a)
	}
	sort.Strings(areas)
	if len(areas) > 3 {
		areas = append(areas[:3], fmt.Sprintf("(+%d more)", len(areas)-3))
	}
	return truncateRunes("Verify changes in "+strings.Join(areas, ", "), maxAutoPromptRunes)
}

func truncateRunes(s string, maxRunes int) string {
	if maxRunes <= 0 || utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	runes := []rune(s)
	return string(runes[:maxRunes-3]) + "..."
}

func fileExists(path string) bool {
	info, err := os.Stat(path)
	return err == nil && !info.IsDir()
}
