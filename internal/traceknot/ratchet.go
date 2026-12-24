package traceknot

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	"mvdan.cc/sh/v3/syntax"
)

var (
	// ErrRatchetViolation signals an agent attempted to weaken, delete, or downgrade a locked goal contract.
	ErrRatchetViolation = errors.New("goal contract ratchet violation")
	// ErrTrivialVerifier signals an anti-theater violation (no-op / fake pass command).
	ErrTrivialVerifier = errors.New("trivial or non-verifying command rejected")
	// ErrUnauthorizedAuthority signals a model-facing caller attempted an operator-only action.
	ErrUnauthorizedAuthority = errors.New("operator authority required")
)

var (
	pyCommentRe = regexp.MustCompile(`(?m)#.*$`)
	jsLineComRe = regexp.MustCompile(`(?m)//.*$`)
	jsBlkComRe  = regexp.MustCompile(`(?s)/\*.*?\*/`)
	envAssignRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*=`)
)

var independenceRank = map[string]int{
	IndSelfCheck:          1,
	IndSeparateContext:    2,
	IndIndependentProduce: 3,
	IndExternalApproval:   4,
}

// IndependenceRank returns the numeric trust level for an independence tier (0 if unknown).
func IndependenceRank(ind string) int {
	return independenceRank[strings.TrimSpace(ind)]
}

// DefaultIndependenceForRisk returns Traceknot's normative minimum independence for riskLevel.
func DefaultIndependenceForRisk(riskLevel string) string {
	switch strings.ToUpper(strings.TrimSpace(riskLevel)) {
	case RiskR0:
		return IndSelfCheck
	case RiskR1, RiskR2:
		return IndSeparateContext
	case RiskR3:
		return IndIndependentProduce
	default:
		// Unknown scope resolves upward (R2/R3 safe default).
		return IndSeparateContext
	}
}

// NormalizeAndValidateGoal normalizes defaults and enforces structural & anti-theater invariants.
func NormalizeAndValidateGoal(g *GoalContract) error {
	if g == nil {
		return errors.New("goal contract is nil")
	}
	g.SessionID = strings.TrimSpace(g.SessionID)
	g.Summary = strings.TrimSpace(g.Summary)
	if g.SessionID == "" {
		return errors.New("session_id is required")
	}
	if g.Summary == "" {
		return errors.New("summary is required")
	}

	g.Assurance = strings.ToLower(strings.TrimSpace(g.Assurance))
	if g.Assurance == "" {
		g.Assurance = AssuranceLocal
	}
	if g.Assurance != AssuranceLocal && g.Assurance != AssuranceRelease {
		return fmt.Errorf("invalid assurance %q (expected %q or %q)", g.Assurance, AssuranceLocal, AssuranceRelease)
	}

	if len(g.Basis) == 0 {
		return errors.New("at least one test basis item is required")
	}
	basisSet := make(map[string]struct{}, len(g.Basis))
	for i := range g.Basis {
		b := &g.Basis[i]
		b.ID = strings.TrimSpace(b.ID)
		b.Text = strings.TrimSpace(b.Text)
		b.Kind = strings.TrimSpace(b.Kind)
		b.Origin = strings.TrimSpace(b.Origin)
		if b.ID == "" || b.Text == "" {
			return fmt.Errorf("basis[%d]: id and text are required", i)
		}
		if _, dup := basisSet[b.ID]; dup {
			return fmt.Errorf("duplicate basis id %q", b.ID)
		}
		basisSet[b.ID] = struct{}{}
		if b.Kind == "" {
			b.Kind = "requirement"
		}
		if b.Origin == "" {
			b.Origin = "explicit"
		}
	}

	if len(g.Obligations) == 0 {
		return errors.New("at least one verification obligation is required")
	}
	oblSet := make(map[string]struct{}, len(g.Obligations))
	mandatoryCount := 0
	for i := range g.Obligations {
		ob := &g.Obligations[i]
		ob.ID = strings.TrimSpace(ob.ID)
		ob.Summary = strings.TrimSpace(ob.Summary)
		ob.ExpectedResult = strings.TrimSpace(ob.ExpectedResult)
		if ob.ID == "" {
			return fmt.Errorf("obligation[%d]: id is required", i)
		}
		if _, dup := oblSet[ob.ID]; dup {
			return fmt.Errorf("duplicate obligation id %q", ob.ID)
		}
		oblSet[ob.ID] = struct{}{}
		if ob.Summary == "" {
			return fmt.Errorf("obligation %q: summary is required", ob.ID)
		}
		if ob.ExpectedResult == "" {
			ob.ExpectedResult = ob.Summary
		}
		if len(ob.BasisIDs) == 0 {
			return fmt.Errorf("obligation %q: at least one linked basis_id is required", ob.ID)
		}
		for _, bid := range ob.BasisIDs {
			if _, ok := basisSet[strings.TrimSpace(bid)]; !ok {
				return fmt.Errorf("obligation %q references unknown basis_id %q", ob.ID, bid)
			}
		}
		ob.RiskLevel = strings.ToUpper(strings.TrimSpace(ob.RiskLevel))
		if ob.RiskLevel == "" {
			ob.RiskLevel = RiskR2
		}
		switch ob.RiskLevel {
		case RiskR0, RiskR1, RiskR2, RiskR3:
		default:
			return fmt.Errorf("obligation %q: invalid risk_level %q", ob.ID, ob.RiskLevel)
		}

		ob.ExecKind = strings.ToLower(strings.TrimSpace(ob.ExecKind))
		if ob.ExecKind == "" {
			if strings.TrimSpace(ob.Executable) != "" {
				ob.ExecKind = ExecKindCommand
			} else {
				ob.ExecKind = ExecKindReview
			}
		}
		switch ob.ExecKind {
		case ExecKindCommand, ExecKindBrowser, ExecKindReview, ExecKindExperiment, ExecKindApproval:
		default:
			return fmt.Errorf("obligation %q: invalid exec_kind %q", ob.ID, ob.ExecKind)
		}

		ob.MinIndependence = strings.TrimSpace(ob.MinIndependence)
		if ob.MinIndependence == "" {
			ob.MinIndependence = DefaultIndependenceForRisk(ob.RiskLevel)
		}
		if IndependenceRank(ob.MinIndependence) == 0 {
			return fmt.Errorf("obligation %q: invalid min_independence %q", ob.ID, ob.MinIndependence)
		}
		if ob.TimeoutSeconds <= 0 {
			ob.TimeoutSeconds = 120
		}
		if len(ob.ScopePaths) > 0 {
			normalized := make([]string, 0, len(ob.ScopePaths))
			seenScope := make(map[string]struct{}, len(ob.ScopePaths))
			for _, sp := range ob.ScopePaths {
				n := normalizeScopePath(sp)
				if n == "" {
					continue
				}
				if _, dup := seenScope[n]; dup {
					continue
				}
				seenScope[n] = struct{}{}
				normalized = append(normalized, n)
			}
			if len(normalized) > 0 {
				ob.ScopePaths = normalized
			} else {
				ob.ScopePaths = nil
			}
		}

		if ob.ExecKind == ExecKindCommand {
			if err := ValidateCommandNotTrivial(ob.Executable, ob.Argv); err != nil {
				return fmt.Errorf("obligation %q: %w", ob.ID, err)
			}
		}
		if err := validateReservedAutoAuditObligation(*ob, g.Assurance); err != nil {
			return err
		}
		if ob.Mandatory {
			mandatoryCount++
		}
	}
	if mandatoryCount == 0 {
		return errors.New("at least one mandatory obligation is required")
	}

	g.ContractHash = ComputeContractHash(g.Assurance, g.Basis, g.Obligations)
	return nil
}

// ComputeContractHash computes a deterministic SHA-256 hash over the normative contract fields.
func ComputeContractHash(assurance string, basis []BasisItem, obligations []Obligation) string {
	bCopy := make([]BasisItem, len(basis))
	copy(bCopy, basis)
	sort.Slice(bCopy, func(i, j int) bool { return bCopy[i].ID < bCopy[j].ID })

	oCopy := make([]Obligation, len(obligations))
	copy(oCopy, obligations)
	sort.Slice(oCopy, func(i, j int) bool { return oCopy[i].ID < oCopy[j].ID })
	for i := range oCopy {
		ids := append([]string(nil), oCopy[i].BasisIDs...)
		sort.Strings(ids)
		oCopy[i].BasisIDs = ids
		arts := append([]string(nil), oCopy[i].RequiredArtifacts...)
		sort.Strings(arts)
		oCopy[i].RequiredArtifacts = arts
		if len(oCopy[i].ScopePaths) > 0 {
			scopes := make([]string, 0, len(oCopy[i].ScopePaths))
			for _, sp := range oCopy[i].ScopePaths {
				if n := normalizeScopePath(sp); n != "" {
					scopes = append(scopes, n)
				}
			}
			sort.Strings(scopes)
			if len(scopes) > 0 {
				oCopy[i].ScopePaths = scopes
			} else {
				oCopy[i].ScopePaths = nil
			}
		}
	}

	payload := struct {
		Assurance   string       `json:"assurance"`
		Basis       []BasisItem  `json:"basis"`
		Obligations []Obligation `json:"obligations"`
	}{
		Assurance:   assurance,
		Basis:       bCopy,
		Obligations: oCopy,
	}
	raw, _ := json.Marshal(payload)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// ValidateCommandNotTrivial rejects no-op/theater verifier commands using wrapper unwrapping and
// mvdan.cc/sh/v3/syntax AST inspection.
func ValidateCommandNotTrivial(executable string, argv []string) error {
	exe, args := unwrapCommandWrappers(executable, argv)
	if exe == "" {
		return fmt.Errorf("%w: executable is empty", ErrTrivialVerifier)
	}
	base := strings.ToLower(filepath.Base(exe))

	if isTrivialBinary(base) {
		return fmt.Errorf("%w: %q does not verify product behavior", ErrTrivialVerifier, base)
	}
	if base == "test" || base == "[" {
		if isTrivialTestArgs(args) {
			return fmt.Errorf("%w: trivial constant test expression %v", ErrTrivialVerifier, args)
		}
	}
	if base == "git" {
		if isNonVerifyingGitSubcommand(args) {
			return fmt.Errorf("%w: read-only git inspection (%v) does not verify product behavior", ErrTrivialVerifier, args)
		}
	}

	// Inspect inline shell scripts (`sh -c`, `sh -ec`, `bash -lc`, etc.) via real Bash AST parser.
	if isShellExe(base) {
		script, hasInline := extractShellInlineScript(args)
		if !hasInline {
			if len(args) == 0 {
				return fmt.Errorf("%w: shell command has no script or arguments", ErrTrivialVerifier)
			}
			for _, a := range args {
				t := strings.TrimSpace(a)
				if t == "/dev/null" {
					return fmt.Errorf("%w: shell script %q is a no-op", ErrTrivialVerifier, t)
				}
			}
			return nil
		}
		if err := validateShellScriptAST(script); err != nil {
			return err
		}
		return nil
	}

	if base == "python" || base == "python3" {
		if code, ok := extractInterpreterInline(args, []string{"-c"}, nil); ok {
			cleaned := strings.ToLower(strings.TrimSpace(pyCommentRe.ReplaceAllString(code, "")))
			if cleaned == "" || !containsRealPythonCheck(cleaned) {
				return fmt.Errorf("%w: inline python verifier lacks real assertion/exit check", ErrTrivialVerifier)
			}
		}
	}

	if base == "node" || base == "bun" {
		if code, ok := extractInterpreterInline(args, []string{"-e", "-p"}, []string{"--eval", "--print"}); ok {
			noBlk := jsBlkComRe.ReplaceAllString(code, "")
			cleaned := strings.ToLower(strings.TrimSpace(jsLineComRe.ReplaceAllString(noBlk, "")))
			if cleaned == "" || !containsRealJSCheck(cleaned) {
				return fmt.Errorf("%w: inline %s verifier lacks real assertion/throw/exit check", ErrTrivialVerifier, base)
			}
		}
	}
	return nil
}

func unwrapCommandWrappers(exe string, argv []string) (string, []string) {
	curExe := strings.TrimSpace(exe)
	curArgs := append([]string(nil), argv...)
	for depth := 0; depth < 8 && curExe != ""; depth++ {
		base := strings.ToLower(filepath.Base(curExe))
		switch base {
		case "env":
			i := 0
			for i < len(curArgs) {
				a := strings.TrimSpace(curArgs[i])
				if a == "--" {
					i++
					break
				}
				if strings.HasPrefix(a, "-") {
					if a == "-u" || a == "-C" || a == "-S" {
						i += 2
						continue
					}
					i++
					continue
				}
				if envAssignRe.MatchString(a) {
					i++
					continue
				}
				break
			}
			if i >= len(curArgs) {
				return "", nil
			}
			curExe = curArgs[i]
			curArgs = curArgs[i+1:]
		case "command", "nohup", "nice", "time", "exec", "builtin", "xargs":
			i := 0
			for i < len(curArgs) {
				a := strings.TrimSpace(curArgs[i])
				if a == "--" {
					i++
					break
				}
				if strings.HasPrefix(a, "-") {
					if (base == "nice" && a == "-n") ||
						(base == "xargs" && (a == "-n" || a == "-I" || a == "-L" || a == "-P" || a == "-d" || a == "-E" || a == "-s")) {
						i += 2
						continue
					}
					i++
					continue
				}
				break
			}
			if i >= len(curArgs) {
				return "", nil
			}
			curExe = curArgs[i]
			curArgs = curArgs[i+1:]
		default:
			return curExe, curArgs
		}
	}
	return curExe, curArgs
}

func isTrivialBinary(base string) bool {
	switch base {
	case "true", "false", ":", "echo", "printf", "yes", "sleep", "noop", "pwd", "date",
		"whoami", "hostname", "id", "uname", "ls", "cat", "head", "tail", "wc", "stat", "file", "which":
		return true
	default:
		return false
	}
}

func isTrivialTestArgs(args []string) bool {
	cleaned := make([]string, 0, len(args))
	for _, a := range args {
		t := strings.TrimSpace(a)
		if t == "" || t == "]" {
			continue
		}
		cleaned = append(cleaned, t)
	}
	if len(cleaned) == 0 {
		return true
	}
	// Reject constant comparisons like `test 1 = 1`, `test 1 -ne 2`, `test a != b`, `test -n ok`, `test ok`.
	if len(cleaned) == 1 {
		return !strings.HasPrefix(cleaned[0], "-")
	}
	if len(cleaned) == 2 && cleaned[0] == "-n" {
		return true
	}
	if len(cleaned) == 3 {
		op := cleaned[1]
		switch op {
		case "=", "==", "!=", "-eq", "-ne", "-gt", "-lt", "-ge", "-le":
			// Both operands are plain static literals (not dynamic expressions/env vars/file checks).
			if !strings.Contains(cleaned[0], "$") && !strings.Contains(cleaned[2], "$") {
				return true
			}
		}
	}
	return false
}

func isNonVerifyingGitSubcommand(args []string) bool {
	i := 0
	for i < len(args) {
		a := strings.TrimSpace(args[i])
		if a == "-C" || a == "-c" || a == "--git-dir" || a == "--work-tree" || a == "--namespace" {
			i += 2
			continue
		}
		if strings.HasPrefix(a, "-") {
			i++
			continue
		}
		switch strings.ToLower(a) {
		case "status", "branch", "rev-parse", "log", "show", "version", "ls-files":
			return true
		default:
			return false
		}
	}
	return true
}

func isShellExe(base string) bool {
	switch base {
	case "sh", "bash", "zsh", "dash", "ash", "ksh":
		return true
	default:
		return false
	}
}

// extractShellInlineScript detects `-c`, combined short flags (`-ec`, `-lc`, `-xc`), and returns the script string.
func extractShellInlineScript(argv []string) (string, bool) {
	for i := 0; i < len(argv); i++ {
		a := strings.TrimSpace(argv[i])
		if a == "--" {
			return "", false
		}
		if a == "-c" || (strings.HasPrefix(a, "-") && !strings.HasPrefix(a, "--") && strings.ContainsRune(a[1:], 'c')) {
			if i+1 < len(argv) {
				return argv[i+1], true
			}
			return "", true
		}
	}
	return "", false
}

func extractInterpreterInline(argv []string, shortFlags, longFlags []string) (string, bool) {
	shortChars := make(map[rune]bool, len(shortFlags))
	for _, f := range shortFlags {
		if len(f) == 2 && f[0] == '-' {
			shortChars[rune(f[1])] = true
		}
	}
	longSet := make(map[string]bool, len(longFlags))
	for _, f := range longFlags {
		longSet[f] = true
	}
	for i := 0; i < len(argv); i++ {
		a := strings.TrimSpace(argv[i])
		if a == "--" {
			return "", false
		}
		if longSet[a] {
			if i+1 < len(argv) {
				return argv[i+1], true
			}
			return "", true
		}
		for lf := range longSet {
			if strings.HasPrefix(a, lf+"=") {
				return strings.TrimPrefix(a, lf+"="), true
			}
		}
		// Match exact `-c`/`-e` AND combined short flags like `python3 -uc "..."` or `python3 -Bc "..."`.
		if strings.HasPrefix(a, "-") && !strings.HasPrefix(a, "--") && len(a) >= 2 {
			for _, r := range a[1:] {
				if shortChars[r] {
					if i+1 < len(argv) {
						return argv[i+1], true
					}
					return "", true
				}
			}
		}
	}
	return "", false
}

var (
	pyTautologyRe = regexp.MustCompile(`(?i)^(?:assert\s+(?:true|1|"[^"]+"|'[^']+')\s*|if\s+(?:true|1)\s*:\s*pass\s*)$`)
	jsTautologyRe = regexp.MustCompile(`(?i)^(?:if\s*\(\s*(?:true|1)\s*\)\s*\{\s*\}|(?:const|let|var)\s+assert\s*=.*)$`)
)

func containsRealPythonCheck(cleaned string) bool {
	if cleaned == "pass" || cleaned == "exit(0)" || cleaned == "sys.exit(0)" || cleaned == "import sys; sys.exit(0)" {
		return false
	}
	if pyTautologyRe.MatchString(cleaned) {
		return false
	}
	for _, kw := range []string{"assert ", "assert(", "raise ", "unittest", "pytest", "sys.exit(1)", "exit(1)"} {
		if strings.Contains(cleaned, kw) {
			return true
		}
	}
	// Require `if ` branches to actually raise/exit/assert rather than `if True: pass`.
	if strings.Contains(cleaned, "if ") && (strings.Contains(cleaned, "exit") || strings.Contains(cleaned, "raise") || strings.Contains(cleaned, "assert")) {
		return true
	}
	return false
}

func containsRealJSCheck(cleaned string) bool {
	if cleaned == "process.exit(0)" || jsTautologyRe.MatchString(cleaned) {
		return false
	}
	// Reject variable declarations like `const assert=1` that don't actually call assert/throw/exit.
	if strings.Contains(cleaned, "assert.") || strings.Contains(cleaned, "assert(") ||
		strings.Contains(cleaned, "throw ") || strings.Contains(cleaned, "expect(") ||
		strings.Contains(cleaned, "process.exit(1)") || strings.Contains(cleaned, "process.exitcode") {
		return true
	}
	return false
}

func validateShellScriptAST(script string) error {
	s := strings.TrimSpace(script)
	if s == "" {
		return fmt.Errorf("%w: inline shell script is empty", ErrTrivialVerifier)
	}
	parser := syntax.NewParser(syntax.Variant(syntax.LangBash))
	file, err := parser.Parse(strings.NewReader(s), "verifier")
	if err != nil {
		return fmt.Errorf("%w: unparseable inline shell verifier: %v", ErrTrivialVerifier, err)
	}

	nonTrivialCalls := 0
	var maskErr error

	syntax.Walk(file, func(n syntax.Node) bool {
		if maskErr != nil || n == nil {
			return false
		}
		switch node := n.(type) {
		case *syntax.BinaryCmd:
			// Reject tautological failure masking (`... || true`, `... || :`, `... || echo ok`, `... || exit 0`).
			if node.Op == syntax.OrStmt && node.Y != nil {
				if stmtIsTrivialSuccess(node.Y) {
					maskErr = fmt.Errorf("%w: shell command masks failures with '|| <trivial>'", ErrTrivialVerifier)
					return false
				}
			}
		case *syntax.CallExpr:
			if len(node.Args) == 0 {
				return true
			}
			words := make([]string, 0, len(node.Args))
			for _, w := range node.Args {
				words = append(words, literalWordString(w))
			}
			exe, rest := unwrapCommandWrappers(words[0], words[1:])
			if exe == "" {
				return true
			}
			base := strings.ToLower(filepath.Base(exe))
			if base == "set" || base == "export" || base == "unset" || base == "cd" {
				return true
			}
			if base == "exit" {
				if len(rest) == 0 || rest[0] == "0" {
					return true
				}
				nonTrivialCalls++
				return true
			}
			if ValidateCommandNotTrivial(exe, rest) == nil {
				nonTrivialCalls++
			}
		}
		return true
	})

	if maskErr != nil {
		return maskErr
	}
	// Reject scripts whose final top-level statement is a trivial no-op (`failing_cmd; true`, `cmd; exit 0`)
	// because in shell the final command's exit code masks earlier failures.
	if len(file.Stmts) > 0 && stmtIsTrivialSuccess(file.Stmts[len(file.Stmts)-1]) {
		return fmt.Errorf("%w: inline shell script ends with a trivial no-op that masks exit status", ErrTrivialVerifier)
	}
	if nonTrivialCalls == 0 {
		return fmt.Errorf("%w: inline shell script %q contains no real verification command", ErrTrivialVerifier, s)
	}
	return nil
}

func stmtIsTrivialSuccess(stmt *syntax.Stmt) bool {
	if stmt == nil || stmt.Cmd == nil {
		return false
	}
	switch c := stmt.Cmd.(type) {
	case *syntax.CallExpr:
		if len(c.Args) == 0 {
			return false
		}
		words := make([]string, 0, len(c.Args))
		for _, w := range c.Args {
			words = append(words, literalWordString(w))
		}
		exe, rest := unwrapCommandWrappers(words[0], words[1:])
		if exe == "" {
			return false
		}
		base := strings.ToLower(filepath.Base(exe))
		if base == "exit" {
			return len(rest) == 0 || rest[0] == "0"
		}
		return ValidateCommandNotTrivial(exe, rest) != nil
	case *syntax.Subshell:
		return len(c.Stmts) == 1 && stmtIsTrivialSuccess(c.Stmts[0])
	case *syntax.Block:
		return len(c.Stmts) == 1 && stmtIsTrivialSuccess(c.Stmts[0])
	default:
		return false
	}
}

func literalWordString(w *syntax.Word) string {
	if w == nil {
		return ""
	}
	var b strings.Builder
	for _, part := range w.Parts {
		switch p := part.(type) {
		case *syntax.Lit:
			b.WriteString(p.Value)
		case *syntax.SglQuoted:
			b.WriteString(p.Value)
		case *syntax.DblQuoted:
			for _, dp := range p.Parts {
				if lit, ok := dp.(*syntax.Lit); ok {
					b.WriteString(lit.Value)
				}
			}
		}
	}
	return b.String()
}

// MergeRatchetAdditions merges new basis items, new obligations, or stricter assurance into an existing locked goal.
// Any attempt to delete, weaken, or alter existing locked obligations or lower assurance returns ErrRatchetViolation.
func MergeRatchetAdditions(existing GoalContract, addedBasis []BasisItem, addedObligations []Obligation, requestedAssurance string) (GoalContract, error) {
	if existing.State != GoalStateLocked {
		return GoalContract{}, fmt.Errorf("goal %q has state %q (expected locked)", existing.GoalID, existing.State)
	}

	next := existing
	next.Basis = append([]BasisItem(nil), existing.Basis...)
	next.Obligations = append([]Obligation(nil), existing.Obligations...)

	if reqAssurance := strings.ToLower(strings.TrimSpace(requestedAssurance)); reqAssurance != "" {
		if existing.Assurance == AssuranceRelease && reqAssurance == AssuranceLocal {
			return GoalContract{}, fmt.Errorf("%w: cannot downgrade assurance from release to local without operator unlock", ErrRatchetViolation)
		}
		next.Assurance = reqAssurance
	}

	existingBasis := make(map[string]BasisItem, len(existing.Basis))
	for _, b := range existing.Basis {
		existingBasis[b.ID] = b
	}
	for _, ab := range addedBasis {
		id := strings.TrimSpace(ab.ID)
		if prev, exists := existingBasis[id]; exists {
			if strings.TrimSpace(prev.Text) != strings.TrimSpace(ab.Text) {
				return GoalContract{}, fmt.Errorf("%w: cannot mutate locked basis %q without operator unlock", ErrRatchetViolation, id)
			}
			continue
		}
		next.Basis = append(next.Basis, ab)
		existingBasis[id] = ab
	}

	existingObs := make(map[string]Obligation, len(existing.Obligations))
	for _, ob := range existing.Obligations {
		existingObs[ob.ID] = ob
	}
	for _, ao := range addedObligations {
		id := strings.TrimSpace(ao.ID)
		if _, exists := existingObs[id]; exists {
			return GoalContract{}, fmt.Errorf("%w: cannot overwrite locked obligation %q without operator unlock", ErrRatchetViolation, id)
		}
		next.Obligations = append(next.Obligations, ao)
		existingObs[id] = ao
	}

	if err := NormalizeAndValidateGoal(&next); err != nil {
		return GoalContract{}, err
	}
	return next, nil
}

func autoFinalAuditBasis() BasisItem {
	return BasisItem{
		ID:     BasisIDAutoFinalAudit,
		Kind:   "policy",
		Origin: "derived",
		Text:   "Final post-implementation diff-scoped hardcoding/hygiene and adversarial Zero-Trust QA gate before delivery.",
	}
}

func autoHardcodingAuditObligation(assurance string) Obligation {
	return Obligation{
		ID:              OblIDAutoHardcodingAudit,
		BasisIDs:        []string{BasisIDAutoFinalAudit},
		Summary:         "Final diff-scoped hardcoding, secret, bypass & XSS hygiene audit (coord-broker audit)",
		ExpectedResult:  "coord-broker audit --json passes with zero hardcoding, secret, bypass, or XSS errors",
		RiskLevel:       RiskR2,
		Mandatory:       true,
		ExecKind:        ExecKindCommand,
		MinIndependence: IndSeparateContext,
		Executable:      "coord-broker",
		Argv:            []string{"audit", "--json"},
		TimeoutSeconds:  60,
		RequireCleanWT:  assurance == AssuranceRelease,
	}
}

func autoAdversarialZTQAObligation() Obligation {
	return Obligation{
		ID:              OblIDAutoAdversarialZTQA,
		BasisIDs:        []string{BasisIDAutoFinalAudit},
		Summary:         "Final post-implementation hardcoding & adversarial Zero-Trust QA audit bound to final snapshot",
		ExpectedResult:  "Independent adversarial Zero-Trust QA review confirms zero P0/P1 defects on final clean snapshot",
		RiskLevel:       RiskR3,
		Mandatory:       true,
		ExecKind:        ExecKindReview,
		MinIndependence: IndIndependentProduce,
		TimeoutSeconds:  120,
		RequireCleanWT:  true,
	}
}

func hasBasisID(basis []BasisItem, id string) bool {
	for _, b := range basis {
		if strings.TrimSpace(b.ID) == id {
			return true
		}
	}
	return false
}

func hasObligationID(obs []Obligation, id string) bool {
	for _, ob := range obs {
		if strings.TrimSpace(ob.ID) == id {
			return true
		}
	}
	return false
}

// validateReservedAutoAuditObligation prevents callers from smuggling weakened or fake
// obligations under the reserved built-in auto-final-audit obligation IDs.
func validateReservedAutoAuditObligation(ob Obligation, assurance string) error {
	switch strings.TrimSpace(ob.ID) {
	case OblIDAutoHardcodingAudit:
		if !ob.Mandatory {
			return fmt.Errorf("%w: built-in obligation %q must be mandatory", ErrRatchetViolation, ob.ID)
		}
		if ob.ExecKind != ExecKindCommand {
			return fmt.Errorf("%w: built-in obligation %q must have exec_kind=%q", ErrRatchetViolation, ob.ID, ExecKindCommand)
		}
		if strings.ToLower(filepath.Base(strings.TrimSpace(ob.Executable))) != "coord-broker" ||
			len(ob.Argv) == 0 || strings.TrimSpace(ob.Argv[0]) != "audit" {
			return fmt.Errorf("%w: built-in obligation %q must execute 'coord-broker audit'", ErrRatchetViolation, ob.ID)
		}
		if IndependenceRank(ob.MinIndependence) < IndependenceRank(IndSeparateContext) {
			return fmt.Errorf("%w: built-in obligation %q requires min_independence >= %q", ErrRatchetViolation, ob.ID, IndSeparateContext)
		}
		if assurance == AssuranceRelease && !ob.RequireCleanWT {
			return fmt.Errorf("%w: built-in obligation %q requires require_clean_wt=true under release assurance", ErrRatchetViolation, ob.ID)
		}
	case OblIDAutoAdversarialZTQA:
		if !ob.Mandatory {
			return fmt.Errorf("%w: built-in obligation %q must be mandatory", ErrRatchetViolation, ob.ID)
		}
		if ob.ExecKind != ExecKindReview {
			return fmt.Errorf("%w: built-in obligation %q must have exec_kind=%q", ErrRatchetViolation, ob.ID, ExecKindReview)
		}
		if IndependenceRank(ob.MinIndependence) < IndependenceRank(IndIndependentProduce) {
			return fmt.Errorf("%w: built-in obligation %q requires min_independence >= %q", ErrRatchetViolation, ob.ID, IndIndependentProduce)
		}
		if !ob.RequireCleanWT {
			return fmt.Errorf("%w: built-in obligation %q requires require_clean_wt=true", ErrRatchetViolation, ob.ID)
		}
	}
	return nil
}

func upsertBasisByID(basis []BasisItem, item BasisItem) []BasisItem {
	for i := range basis {
		if strings.TrimSpace(basis[i].ID) == item.ID {
			basis[i] = item
			return basis
		}
	}
	return append(basis, item)
}

func upsertObligationByID(obs []Obligation, item Obligation) []Obligation {
	for i := range obs {
		if strings.TrimSpace(obs[i].ID) == item.ID {
			obs[i] = item
			return obs
		}
	}
	return append(obs, item)
}

// ApplyAutoFinalAudit idempotently enforces the canonical built-in diff-scoped hardcoding/hygiene
// audit obligation (and, for release assurance, the final adversarial Zero-Trust QA review
// obligation), overwriting any caller-supplied entry with the same reserved ID.
func ApplyAutoFinalAudit(g *GoalContract) {
	if g == nil {
		return
	}
	assurance := strings.ToLower(strings.TrimSpace(g.Assurance))
	if assurance == "" {
		assurance = AssuranceLocal
	}
	g.Basis = upsertBasisByID(g.Basis, autoFinalAuditBasis())
	g.Obligations = upsertObligationByID(g.Obligations, autoHardcodingAuditObligation(assurance))
	if assurance == AssuranceRelease {
		g.Obligations = upsertObligationByID(g.Obligations, autoAdversarialZTQAObligation())
	}
}

func normalizeScopePath(p string) string {
	s := strings.TrimSpace(p)
	if s == "" {
		return ""
	}
	s = filepath.ToSlash(s)
	for strings.HasPrefix(s, "./") {
		s = strings.TrimPrefix(s, "./")
	}
	s = strings.TrimSuffix(s, "/")
	if s == "" || s == "." {
		return "."
	}
	return s
}
