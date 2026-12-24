package hypervisor

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"mvdan.cc/sh/v3/syntax"
)

// RiskTier classifies the blast radius and reversibility of a command.
type RiskTier int

const (
	TierReadOnly                   RiskTier = 0
	TierLocalReversible            RiskTier = 1
	TierLocalDestructiveReversible RiskTier = 2
	TierIrreversibleRemote         RiskTier = 3
)

const (
	maxUnwrapDepth    = 8
	maxScriptScanSize = 256 * 1024 // 256 KiB
	internalDeadline  = 2 * time.Second
)

// Locality constants.
const (
	LocalityLocalWT   = "local_wt"
	LocalityOutsideWT = "outside_wt"
	LocalityRemote    = "remote"
	LocalityOpaque    = "opaque"
)

// Classification flags.
const (
	FlagOpaqueBypass     = "OPAQUE_BYPASS"
	FlagRemoteHost       = "REMOTE_HOST"
	FlagOutsideWT        = "OUTSIDE_WT"
	FlagTOCTOUScript     = "TOCTOU_SCRIPT"
	FlagRedirection      = "REDIRECTION"
	FlagEvalExec         = "EVAL_EXEC"
	FlagPipeToShell      = "PIPE_TO_SHELL"
	FlagInterpreterSink  = "INTERPRETER_SINK"
	FlagDeadlineExceeded = "DEADLINE_EXCEEDED"
	FlagPanicRecovered   = "PANIC_RECOVERED"
	FlagParseError       = "PARSE_ERROR"
)

// Classification holds the full hypervisor AST analysis for a shell command.
type Classification struct {
	RawCommand         string   `json:"raw_command"`
	CanonicalAST       string   `json:"canonical_ast"`
	CanonicalASTHash   string   `json:"canonical_ast_hash"`
	RiskTier           RiskTier `json:"risk_tier"`
	Locality           string   `json:"locality"`
	Flags              []string `json:"flags,omitempty"`
	IrreversibleOps    []string `json:"irreversible_ops,omitempty"`
	UnwrappedCmds      []string `json:"unwrapped_cmds,omitempty"`
	RemoteHosts        []string `json:"remote_hosts,omitempty"`
	TouchedPaths       []string `json:"touched_paths,omitempty"`
	SuggestedPreflight string   `json:"suggested_preflight,omitempty"`
}

type analyzer struct {
	cwd          string
	cwdReal      string
	deadline     time.Time
	flags        map[string]struct{}
	irrevOps     map[string]struct{}
	remoteHosts  map[string]struct{}
	unwrapped    []string
	canonical    []string
	touchedPaths map[string]struct{}
	tier         RiskTier
	locality     string
	aborted      bool
	privileged   bool
}

func newAnalyzer(cwd string, touched []string, deadline time.Time) *analyzer {
	cwdClean := ""
	cwdReal := ""
	if strings.TrimSpace(cwd) != "" {
		if abs, err := filepath.Abs(cwd); err == nil {
			cwdClean = abs
			if r, rErr := filepath.EvalSymlinks(abs); rErr == nil {
				cwdReal = r
			} else {
				cwdReal = abs
			}
		}
	}
	tp := make(map[string]struct{}, len(touched))
	for _, p := range touched {
		if strings.TrimSpace(p) != "" {
			tp[p] = struct{}{}
		}
	}
	return &analyzer{
		cwd:          cwdClean,
		cwdReal:      cwdReal,
		deadline:     deadline,
		flags:        make(map[string]struct{}),
		irrevOps:     make(map[string]struct{}),
		remoteHosts:  make(map[string]struct{}),
		touchedPaths: tp,
		tier:         TierReadOnly,
		locality:     LocalityLocalWT,
	}
}

func (a *analyzer) checkDeadline() bool {
	if a.aborted {
		return true
	}
	if time.Now().After(a.deadline) {
		a.aborted = true
		a.addFlag(FlagDeadlineExceeded)
		a.addFlag(FlagOpaqueBypass)
		a.raiseTier(TierIrreversibleRemote)
		a.locality = LocalityOpaque
		return true
	}
	return false
}

func (a *analyzer) addFlag(f string) {
	a.flags[f] = struct{}{}
}

func (a *analyzer) addIrrev(op string) {
	if op != "" {
		a.irrevOps[op] = struct{}{}
	}
}

func (a *analyzer) raiseTier(t RiskTier) {
	if t > a.tier {
		a.tier = t
	}
}

func (a *analyzer) setLocality(loc string) {
	rank := map[string]int{
		LocalityLocalWT:   0,
		LocalityOutsideWT: 1,
		LocalityRemote:    2,
		LocalityOpaque:    3,
	}
	if rank[loc] > rank[a.locality] {
		a.locality = loc
	}
}

// ClassifyCommand parses and recursively unwraps raw via mvdan.cc/sh/v3/syntax,
// failing closed to Tier 3 (OPAQUE_BYPASS) on parse errors, depth overflow,
// deadline expiration, or panics.
func ClassifyCommand(raw, cwd string, touchedPaths []string) (out Classification) {
	out = Classification{
		RawCommand: raw,
		RiskTier:   TierIrreversibleRemote,
		Locality:   LocalityOpaque,
	}
	defer func() {
		if recover() != nil {
			out.RiskTier = TierIrreversibleRemote
			out.Locality = LocalityOpaque
			out.Flags = mergeSorted(out.Flags, FlagPanicRecovered, FlagOpaqueBypass)
			out.CanonicalASTHash = sha256Hex(raw)
		}
	}()

	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		out.RiskTier = TierReadOnly
		out.Locality = LocalityLocalWT
		out.CanonicalAST = ""
		out.CanonicalASTHash = sha256Hex("")
		return out
	}

	a := newAnalyzer(cwd, touchedPaths, time.Now().Add(internalDeadline))
	a.parseAndWalk(trimmed, 0)

	// Scan any explicitly passed touched scripts for TOCTOU bypasses.
	for _, tp := range touchedPaths {
		if a.checkDeadline() {
			break
		}
		if looksLikeScriptPath(tp) {
			a.scanLocalScript(tp)
		}
	}

	canon := strings.Join(a.canonical, ";")
	if canon == "" {
		canon = normalizeRawFallback(trimmed)
	}
	out.CanonicalAST = canon
	out.CanonicalASTHash = sha256Hex(canon)
	out.RiskTier = a.tier
	out.Locality = a.locality
	out.Flags = sortedKeys(a.flags)
	out.IrreversibleOps = sortedKeys(a.irrevOps)
	out.UnwrappedCmds = a.unwrapped
	out.RemoteHosts = sortedKeys(a.remoteHosts)
	out.TouchedPaths = sortedKeys(a.touchedPaths)
	out.SuggestedPreflight = suggestPreflight(out)
	return out
}

// CanonicalASTHash returns the SHA-256 hex digest of the canonical unwrapped AST of raw.
func CanonicalASTHash(raw string) (string, error) {
	c := ClassifyCommand(raw, "", nil)
	return c.CanonicalASTHash, nil
}

func (a *analyzer) parseAndWalk(src string, depth int) {
	if a.checkDeadline() {
		return
	}
	if depth > maxUnwrapDepth {
		a.addFlag(FlagOpaqueBypass)
		a.addIrrev("max_unwrap_depth_exceeded")
		a.raiseTier(TierIrreversibleRemote)
		a.setLocality(LocalityOpaque)
		return
	}

	parser := syntax.NewParser(syntax.Variant(syntax.LangBash))
	file, err := parser.Parse(strings.NewReader(src), "cmd")
	if err != nil {
		a.addFlag(FlagParseError)
		a.addFlag(FlagOpaqueBypass)
		a.addIrrev("parse_error")
		a.raiseTier(TierIrreversibleRemote)
		a.setLocality(LocalityOpaque)
		return
	}

	if depth == 0 {
		a.canonical = append(a.canonical, printMinified(file))
	}

	a.walkFile(file, depth)
}

func (a *analyzer) walkFile(file *syntax.File, depth int) {
	syntax.Walk(file, func(n syntax.Node) bool {
		if a.checkDeadline() || n == nil {
			return false
		}
		switch node := n.(type) {
		case *syntax.CmdSubst:
			if depth+1 > maxUnwrapDepth {
				a.addFlag(FlagOpaqueBypass)
				a.addIrrev("max_unwrap_depth_exceeded")
				a.raiseTier(TierIrreversibleRemote)
				a.setLocality(LocalityOpaque)
				return false
			}
			if len(node.Stmts) == 0 {
				return false
			}
			a.walkFile(&syntax.File{Stmts: node.Stmts}, depth+1)
			return false
		case *syntax.ProcSubst:
			a.addFlag(FlagOpaqueBypass)
			a.addIrrev("process_substitution")
			a.raiseTier(TierIrreversibleRemote)
			a.setLocality(LocalityOpaque)
			return true
		case *syntax.BinaryCmd:
			if node.Op == syntax.Pipe || node.Op == syntax.PipeAll {
				a.checkPipeToShell(node)
			}
			return true
		case *syntax.Redirect:
			a.checkRedirect(node)
			return true
		case *syntax.CallExpr:
			a.inspectCall(node, depth)
			// Return true so any nested CmdSubst in args is also inspected.
			return true
		}
		return true
	})
}

func (a *analyzer) checkPipeToShell(bin *syntax.BinaryCmd) {
	right := bin.Y
	if right == nil || right.Cmd == nil {
		return
	}
	if call, ok := right.Cmd.(*syntax.CallExpr); ok && len(call.Args) > 0 {
		cmdName := strings.ToLower(filepath.Base(wordLiteral(call.Args[0])))
		switch cmdName {
		case "sh", "bash", "zsh", "dash", "ksh", "ash", "fish", "eval":
			a.addFlag(FlagPipeToShell)
			a.addFlag(FlagOpaqueBypass)
			a.addIrrev("pipe_to_" + cmdName)
			a.raiseTier(TierIrreversibleRemote)
			a.setLocality(LocalityOpaque)
		case "python", "python3", "node", "perl", "ruby":
			a.addFlag(FlagPipeToShell)
			a.addFlag(FlagOpaqueBypass)
			a.addIrrev("pipe_to_" + cmdName)
			a.raiseTier(TierIrreversibleRemote)
			a.setLocality(LocalityOpaque)
		}
	}
}

func (a *analyzer) checkRedirect(r *syntax.Redirect) {
	switch r.Op {
	case syntax.RdrOut, syntax.AppOut, syntax.ClbOut, syntax.RdrAll, syntax.AppAll, syntax.RdrInOut:
		if r.Word == nil {
			return
		}
		target, ok := staticWord(r.Word)
		if !ok {
			a.addFlag(FlagRedirection)
			a.addFlag(FlagOpaqueBypass)
			a.raiseTier(TierIrreversibleRemote)
			a.setLocality(LocalityOpaque)
			return
		}
		if target == "/dev/null" || target == "/dev/stdout" || target == "/dev/stderr" {
			return
		}
		a.addFlag(FlagRedirection)
		a.raiseTier(TierLocalReversible)
		if a.isOutsideCwd(target) {
			a.addFlag(FlagOutsideWT)
			a.addIrrev("redirect_outside_wt:" + target)
			a.raiseTier(TierIrreversibleRemote)
			a.setLocality(LocalityOutsideWT)
		}
		a.touchedPaths[target] = struct{}{}
	}
}

func (a *analyzer) inspectCall(call *syntax.CallExpr, depth int) {
	if len(call.Args) == 0 {
		return
	}
	if depth > maxUnwrapDepth {
		a.addFlag(FlagOpaqueBypass)
		a.addIrrev("max_unwrap_depth_exceeded")
		a.raiseTier(TierIrreversibleRemote)
		a.setLocality(LocalityOpaque)
		return
	}

	args := make([]string, len(call.Args))
	dynamicCmd := false
	for i, w := range call.Args {
		s, isStatic := staticWord(w)
		args[i] = s
		if i == 0 && (!isStatic || strings.Contains(s, "$") || strings.Contains(s, "`")) {
			dynamicCmd = true
		}
	}
	if dynamicCmd {
		a.addFlag(FlagOpaqueBypass)
		a.addIrrev("dynamic_command")
		a.raiseTier(TierIrreversibleRemote)
		a.setLocality(LocalityOpaque)
		return
	}

	a.classifyArgs(args, call.Args, depth)
}

func (a *analyzer) classifyArgs(args []string, rawWords []*syntax.Word, depth int) {
	if a.checkDeadline() || len(args) == 0 {
		return
	}
	if depth > maxUnwrapDepth {
		a.addFlag(FlagOpaqueBypass)
		a.addIrrev("max_unwrap_depth_exceeded")
		a.raiseTier(TierIrreversibleRemote)
		a.setLocality(LocalityOpaque)
		return
	}

	base := strings.ToLower(filepath.Base(args[0]))
	rest := args[1:]
	var rawRest []*syntax.Word
	if len(rawWords) > 1 {
		rawRest = rawWords[1:]
	}

	// Peel wrappers.
	switch base {
	case "env":
		i := 0
		for i < len(rest) {
			tok := rest[i]
			if tok == "--" {
				i++
				break
			}
			if strings.HasPrefix(tok, "-") {
				if tok == "-u" || tok == "-C" || tok == "-S" {
					i += 2
					continue
				}
				i++
				continue
			}
			if strings.Contains(tok, "=") && !strings.HasPrefix(tok, "=") {
				i++
				continue
			}
			break
		}
		if i < len(rest) {
			a.classifyArgs(rest[i:], sliceWords(rawRest, i), depth+1)
		}
		return
	case "sudo", "doas", "nice", "nohup", "command", "exec", "time":
		i := 0
		for i < len(rest) {
			tok := rest[i]
			if tok == "--" {
				i++
				break
			}
			if strings.HasPrefix(tok, "-") {
				if base == "nice" && tok == "-n" ||
					base == "sudo" && (tok == "-u" || tok == "-g" || tok == "-C") ||
					base == "doas" && tok == "-u" {
					i += 2
					continue
				}
				i++
				continue
			}
			break
		}
		if i < len(rest) {
			if base == "sudo" || base == "doas" {
				a.raiseTier(TierLocalDestructiveReversible)
				prev := a.privileged
				a.privileged = true
				a.classifyArgs(rest[i:], sliceWords(rawRest, i), depth+1)
				a.privileged = prev
				return
			}
			a.classifyArgs(rest[i:], sliceWords(rawRest, i), depth+1)
		}
		return
	case "timeout":
		i := 0
		for i < len(rest) {
			tok := rest[i]
			if tok == "--" {
				i++
				break
			}
			if strings.HasPrefix(tok, "-") {
				if tok == "-s" || tok == "-k" {
					i += 2
					continue
				}
				i++
				continue
			}
			// First positional arg is duration.
			i++
			break
		}
		if i < len(rest) {
			a.classifyArgs(rest[i:], sliceWords(rawRest, i), depth+1)
		}
		return
	case "kv":
		if len(rest) >= 2 && (rest[0] == "run" || rest[0] == "agent") {
			for i := 1; i < len(rest); i++ {
				if rest[i] == "--" && i+1 < len(rest) {
					a.classifyArgs(rest[i+1:], sliceWords(rawRest, i+1), depth+1)
					return
				}
			}
		}
	}

	// Unwrap eval.
	if base == "eval" {
		a.addFlag(FlagEvalExec)
		if len(rawRest) == 0 {
			return
		}
		var parts []string
		for _, rw := range rawRest {
			s, ok := staticWord(rw)
			if !ok {
				a.addFlag(FlagOpaqueBypass)
				a.addIrrev("dynamic_eval")
				a.raiseTier(TierIrreversibleRemote)
				a.setLocality(LocalityOpaque)
				return
			}
			parts = append(parts, s)
		}
		inner := strings.Join(parts, " ")
		a.unwrapped = append(a.unwrapped, inner)
		a.parseAndWalk(inner, depth+1)
		return
	}

	// Unwrap static bash/sh/zsh -c "...".
	if base == "sh" || base == "bash" || base == "zsh" || base == "dash" || base == "ksh" {
		for i := 0; i < len(rest); i++ {
			tok := rest[i]
			if tok == "-c" || (strings.HasPrefix(tok, "-") && !strings.HasPrefix(tok, "--") && strings.ContainsRune(tok[1:], 'c')) {
				if i+1 >= len(rest) {
					a.addFlag(FlagOpaqueBypass)
					a.raiseTier(TierIrreversibleRemote)
					a.setLocality(LocalityOpaque)
					return
				}
				if rw := wordAt(rawRest, i+1); rw != nil {
					inner, ok := staticWord(rw)
					if !ok {
						a.addFlag(FlagOpaqueBypass)
						a.addIrrev("dynamic_shell_c")
						a.raiseTier(TierIrreversibleRemote)
						a.setLocality(LocalityOpaque)
						return
					}
					a.unwrapped = append(a.unwrapped, inner)
					a.parseAndWalk(inner, depth+1)
					return
				}
				inner := rest[i+1]
				a.unwrapped = append(a.unwrapped, inner)
				a.parseAndWalk(inner, depth+1)
				return
			}
			if !strings.HasPrefix(tok, "-") {
				// Script invocation: bash script.sh
				a.scanLocalScript(tok)
				return
			}
		}
		return
	}

	// Inspect interpreter inline sinks: python3 -c, node -e, perl -e.
	if base == "python" || base == "python3" || base == "node" || base == "perl" {
		a.inspectInterpreter(base, rest, rawRest)
		return
	}

	// Remote / container execution boundaries.
	switch base {
	case "ssh":
		a.inspectSSH(rest, depth)
		return
	case "kubectl":
		if hasSubcmd(rest, "exec") {
			a.addFlag(FlagRemoteHost)
			a.setLocality(LocalityRemote)
			a.raiseTier(TierIrreversibleRemote)
			a.addIrrev("kubectl_exec")
			if pod, inner := splitKubectlExec(rest); pod != "" {
				a.remoteHosts["k8s:"+pod] = struct{}{}
				if len(inner) > 0 {
					a.unwrapped = append(a.unwrapped, strings.Join(inner, " "))
					a.classifyArgs(inner, nil, depth+1)
				}
			}
			return
		}
	case "docker", "podman":
		if len(rest) >= 1 && rest[0] == "exec" {
			if hasFlag(rest, "--privileged") {
				a.addFlag(FlagRemoteHost)
				a.setLocality(LocalityRemote)
				a.raiseTier(TierIrreversibleRemote)
				a.addIrrev(base + "_exec_privileged")
			} else {
				a.raiseTier(TierLocalDestructiveReversible)
			}
			if ctr, inner := splitContainerExec(rest[1:]); ctr != "" {
				a.remoteHosts[base+":"+ctr] = struct{}{}
				if len(inner) > 0 {
					a.unwrapped = append(a.unwrapped, strings.Join(inner, " "))
					a.classifyArgs(inner, nil, depth+1)
				}
			}
			return
		}
	}

	// Record unwrapped leaf command.
	a.unwrapped = append(a.unwrapped, strings.Join(args, " "))

	// xargs unwrapping.
	if base == "xargs" {
		i := 0
		for i < len(rest) {
			tok := rest[i]
			if tok == "--" {
				i++
				break
			}
			if strings.HasPrefix(tok, "-") {
				if tok == "-I" || tok == "-n" || tok == "-P" || tok == "-d" || tok == "-L" || tok == "-s" {
					i += 2
					continue
				}
				i++
				continue
			}
			break
		}
		a.raiseTier(TierLocalReversible)
		if i < len(rest) {
			a.classifyArgs(rest[i:], sliceWords(rawRest, i), depth+1)
		}
		return
	}

	// find -delete / -exec.
	if base == "find" {
		a.inspectFind(rest, depth)
		return
	}

	// Direct script invocation (e.g. ./scripts/deploy.sh).
	if strings.Contains(args[0], "/") && looksLikeScriptPath(args[0]) {
		a.scanLocalScript(args[0])
	}

	a.classifyLeafCommand(base, rest)
}

var (
	interpreterDestructiveRE = regexp.MustCompile(`(?i)(subprocess|os\.system|os\.popen|os\.remove|os\.unlink|shutil\.rmtree|child_process|fs\.rm|fs\.unlink|exec\(|eval\(|system\()`)
	interpreterNetworkRE     = regexp.MustCompile(`(?i)(urllib|http\.client|requests\.|socket\.|fetch\()`)
	interpreterWriteRE       = regexp.MustCompile(`(?i)open\([^)]*['"][wa]`)
	embeddedURLRE            = regexp.MustCompile(`(?i)https?://[^\s'"\)\],;]+`)
)

func (a *analyzer) inspectInterpreter(base string, rest []string, rawRest []*syntax.Word) {
	flag := "-c"
	if base == "node" || base == "perl" {
		flag = "-e"
	}
	for i := 0; i < len(rest); i++ {
		if rest[i] == flag {
			if i+1 >= len(rest) {
				a.addFlag(FlagInterpreterSink)
				a.addFlag(FlagOpaqueBypass)
				a.raiseTier(TierIrreversibleRemote)
				return
			}
			rw := wordAt(rawRest, i+1)
			code := rest[i+1]
			if rw != nil {
				staticCode, ok := staticWord(rw)
				if !ok {
					a.addFlag(FlagInterpreterSink)
					a.addFlag(FlagOpaqueBypass)
					a.addIrrev("dynamic_" + base)
					a.raiseTier(TierIrreversibleRemote)
					a.setLocality(LocalityOpaque)
					return
				}
				code = staticCode
			}
			a.unwrapped = append(a.unwrapped, base+" "+flag+" "+code)
			a.addFlag(FlagInterpreterSink)
			if interpreterDestructiveRE.MatchString(code) {
				a.addIrrev(base + "_sink")
				a.raiseTier(TierIrreversibleRemote)
				a.setLocality(LocalityOpaque)
				return
			}
			if interpreterNetworkRE.MatchString(code) {
				urls := embeddedURLRE.FindAllString(code, -1)
				if len(urls) > 0 && allURLsLoopback(urls) {
					a.raiseTier(TierLocalReversible)
				} else {
					a.addIrrev(base + "_sink")
					a.raiseTier(TierIrreversibleRemote)
					a.setLocality(LocalityOpaque)
				}
				return
			}
			if interpreterWriteRE.MatchString(code) {
				a.raiseTier(TierLocalDestructiveReversible)
				return
			}
			a.raiseTier(TierLocalReversible)
			return
		}
		if !strings.HasPrefix(rest[i], "-") {
			a.scanLocalScript(rest[i])
			a.raiseTier(TierLocalReversible)
			return
		}
	}
	a.raiseTier(TierLocalReversible)
}

func (a *analyzer) inspectSSH(rest []string, depth int) {
	a.addFlag(FlagRemoteHost)
	a.setLocality(LocalityRemote)

	i := 0
	for i < len(rest) {
		tok := rest[i]
		if tok == "--" {
			i++
			break
		}
		if strings.HasPrefix(tok, "-") {
			if len(tok) == 2 && strings.ContainsRune("bcDEeFIiJLlmOopQRSWw", rune(tok[1])) {
				i += 2
				continue
			}
			i++
			continue
		}
		break
	}
	if i >= len(rest) {
		a.raiseTier(TierIrreversibleRemote)
		a.addIrrev("ssh_interactive")
		return
	}
	a.remoteHosts[rest[i]] = struct{}{}
	if i+1 >= len(rest) {
		// Interactive SSH shell with no explicit remote command fails closed.
		a.raiseTier(TierIrreversibleRemote)
		a.addIrrev("ssh_interactive")
		return
	}

	inner := strings.Join(rest[i+1:], " ")
	a.unwrapped = append(a.unwrapped, inner)
	// Use empty cwd so remote paths (/etc/hosts, /var/log/...) are not falsely tagged OUTSIDE_WT.
	sub := newAnalyzer("", nil, a.deadline)
	sub.parseAndWalk(inner, depth+1)
	a.unwrapped = append(a.unwrapped, sub.unwrapped...)
	for h := range sub.remoteHosts {
		a.remoteHosts[h] = struct{}{}
	}

	if isStrictReadOnlySubAnalysis(sub) {
		// Matches kubectl get/describe/logs: Tier 1 read-only inspection, not blocked.
		a.raiseTier(TierLocalReversible)
		return
	}

	a.raiseTier(TierIrreversibleRemote)
	a.addIrrev("ssh_remote_exec")
	for fl := range sub.flags {
		a.addFlag(fl)
	}
	for op := range sub.irrevOps {
		a.addIrrev(op)
	}
}

func isStrictReadOnlySubAnalysis(sub *analyzer) bool {
	if sub == nil || sub.tier != TierReadOnly || len(sub.irrevOps) > 0 {
		return false
	}
	for _, fl := range []string{
		FlagOpaqueBypass,
		FlagRedirection,
		FlagEvalExec,
		FlagPipeToShell,
		FlagInterpreterSink,
		FlagParseError,
		FlagDeadlineExceeded,
		FlagTOCTOUScript,
	} {
		if _, has := sub.flags[fl]; has {
			return false
		}
	}
	return true
}

func (a *analyzer) inspectFind(rest []string, depth int) {
	for i := 0; i < len(rest); i++ {
		switch rest[i] {
		case "-delete":
			a.raiseTier(TierLocalDestructiveReversible)
			a.addIrrev("find_delete")
			// Check search roots before first flag.
			for j := 0; j < i && !strings.HasPrefix(rest[j], "-"); j++ {
				if a.isOutsideCwd(rest[j]) {
					a.addFlag(FlagOutsideWT)
					a.raiseTier(TierIrreversibleRemote)
					a.setLocality(LocalityOutsideWT)
				}
			}
		case "-exec", "-execdir", "-ok":
			var sub []string
			for j := i + 1; j < len(rest); j++ {
				if rest[j] == ";" || rest[j] == "+" {
					break
				}
				sub = append(sub, rest[j])
			}
			if len(sub) > 0 {
				a.classifyArgs(sub, nil, depth+1)
			}
		}
	}
}

func (a *analyzer) classifyLeafCommand(base string, rest []string) {
	joined := strings.Join(rest, " ")
	switch base {
	// Tier 0: Read-only
	case "ls", "cat", "head", "tail", "grep", "rg", "egrep", "fgrep", "pwd",
		"echo", "printf", "which", "whereis", "stat", "wc", "sort", "uniq",
		"diff", "jq", "basename", "dirname", "realpath", "date", "uname", "id",
		"whoami", "true", "false", "test", "[", "readlink", "file", "du", "df",
		"ps", "ss", "netstat", "lsof", "uptime", "free", "nproc", "hostname",
		"timedatectl", "journalctl", "dig", "nslookup", "host", "ping",
		"printenv", "lsblk", "sw_vers", "cut", "tr", "nl", "column":
		return
	case "systemctl":
		sub := firstSystemctlSubcmd(rest)
		switch sub {
		case "status", "is-active", "is-enabled", "is-failed",
			"list-units", "list-unit-files", "list-timers", "list-sockets",
			"cat", "show":
			return
		default:
			a.raiseTier(TierIrreversibleRemote)
			if sub == "" {
				a.addIrrev("systemctl")
			} else {
				a.addIrrev("systemctl_" + sub)
			}
		}
		return
	case "tailscale":
		if len(rest) > 0 {
			switch rest[0] {
			case "status", "ip", "version", "ping", "whois", "netcheck":
				return
			}
		}
		a.raiseTier(TierIrreversibleRemote)
		a.addIrrev("tailscale_" + firstOrEmpty(rest))
		return
	case "sysctl":
		for _, tok := range rest {
			if tok == "-w" || strings.Contains(tok, "=") {
				a.raiseTier(TierIrreversibleRemote)
				a.addIrrev("sysctl_write")
				return
			}
		}
		return
	case "sed":
		if hasFlag(rest, "-i") || strings.Contains(joined, " -i") {
			a.raiseTier(TierLocalDestructiveReversible)
			a.checkPathArgsOutside(rest)
		}
		return
	case "awk":
		if strings.Contains(joined, "system(") {
			a.addFlag(FlagOpaqueBypass)
			a.raiseTier(TierIrreversibleRemote)
		}
		return
	case "go":
		if len(rest) == 0 {
			return
		}
		switch rest[0] {
		case "test", "vet", "list", "version", "env", "doc", "fmt":
			return
		case "build", "mod", "generate", "run":
			a.raiseTier(TierLocalReversible)
			if rest[0] == "run" && len(rest) > 1 {
				a.scanLocalScript(rest[1])
			}
			return
		default:
			a.raiseTier(TierLocalReversible)
		}
		return
	case "git":
		subIdx := skipGitGlobalOpts(rest)
		if subIdx >= len(rest) {
			return
		}
		sub := rest[subIdx]
		subRest := rest[subIdx+1:]
		switch sub {
		case "status", "diff", "log", "show", "rev-parse", "ls-files", "grep", "blame", "describe":
			return
		case "branch":
			if hasFlag(subRest, "-D") {
				a.raiseTier(TierLocalDestructiveReversible)
				a.addIrrev("git_branch_force_delete")
			} else if hasFlag(subRest, "-d") {
				a.raiseTier(TierLocalReversible)
			}
			return
		case "add", "commit", "stash", "tag", "fetch":
			a.raiseTier(TierLocalReversible)
			return
		case "checkout", "switch":
			if hasFlag(subRest, "--") || hasFlag(subRest, "-f") {
				a.raiseTier(TierLocalDestructiveReversible)
			} else {
				a.raiseTier(TierLocalReversible)
			}
			return
		case "reset", "clean", "restore", "rebase":
			a.raiseTier(TierLocalDestructiveReversible)
			if hasFlag(subRest, "--hard") || hasFlag(subRest, "-fd") || hasFlag(subRest, "-fdx") {
				a.addIrrev("git_" + sub)
			}
			return
		case "push":
			a.addFlag(FlagRemoteHost)
			a.setLocality(LocalityRemote)
			if isSafeOriginFeatureBranchPush(rest[:subIdx], subRest) {
				// Non-bare-force, non-delete push (including --force-with-lease) of an explicit
				// non-protected feature branch to `origin` is reversible on a review branch (Tier 2).
				a.raiseTier(TierLocalDestructiveReversible)
				return
			}
			a.raiseTier(TierIrreversibleRemote)
			a.addIrrev("git_push")
			if hasFlag(subRest, "--force") || hasFlag(subRest, "-f") || hasFlag(subRest, "--force-with-lease") {
				a.addIrrev("git_force_push")
			}
			return
		default:
			a.raiseTier(TierLocalReversible)
		}
		return

	// Tier 1: Local reversible
	case "touch", "mkdir", "cp", "ln", "npm", "pnpm", "yarn", "cargo", "make":
		a.raiseTier(TierLocalReversible)
		if base == "cp" || base == "ln" || base == "mkdir" || base == "touch" {
			a.checkPathArgsOutside(rest)
		}
		return

	// Tier 2: Local destructive (potentially reversible)
	case "rm", "mv", "rmdir", "truncate", "chmod", "chown":
		a.raiseTier(TierLocalDestructiveReversible)
		if base == "rm" {
			for _, tok := range rest {
				if tok == "/" || tok == "/*" || tok == "~" || tok == "~/" {
					a.addFlag(FlagOutsideWT)
					a.addIrrev("rm_root_or_home")
					a.raiseTier(TierIrreversibleRemote)
					a.setLocality(LocalityOutsideWT)
				}
			}
		}
		a.checkPathArgsOutside(rest)
		return

	case "kill", "killall", "pkill":
		if a.privileged || targetsCriticalPID(base, rest) {
			a.raiseTier(TierIrreversibleRemote)
			a.addIrrev(base)
			return
		}
		a.raiseTier(TierLocalDestructiveReversible)
		return

	// Tier 3: Irreversible / remote / system
	case "dd", "mkfs", "fdisk", "shutdown", "reboot", "halt",
		"terraform", "helm", "gcloud", "aws", "oci", "scp", "rsync":
		a.raiseTier(TierIrreversibleRemote)
		a.addIrrev(base)
		if base == "terraform" || base == "helm" || base == "gcloud" || base == "aws" || base == "oci" || base == "scp" || base == "rsync" {
			a.addFlag(FlagRemoteHost)
			a.setLocality(LocalityRemote)
		}
		return
	case "kubectl":
		if len(rest) > 0 && (rest[0] == "get" || rest[0] == "describe" || rest[0] == "logs") {
			a.addFlag(FlagRemoteHost)
			a.setLocality(LocalityRemote)
			a.raiseTier(TierLocalReversible)
			return
		}
		a.addFlag(FlagRemoteHost)
		a.setLocality(LocalityRemote)
		a.raiseTier(TierIrreversibleRemote)
		a.addIrrev("kubectl_" + firstOrEmpty(rest))
		return
	case "docker", "podman":
		sub := firstOrEmpty(rest)
		switch sub {
		case "ps", "images", "logs", "inspect", "version", "info":
			return
		case "build", "run", "start", "stop", "restart", "rm", "rmi",
			"compose", "exec", "cp", "network", "volume", "pull", "create", "tag":
			if hasFlag(rest, "--privileged") {
				a.raiseTier(TierIrreversibleRemote)
				a.addIrrev(base + "_privileged")
				return
			}
			a.raiseTier(TierLocalDestructiveReversible)
			return
		default:
			a.raiseTier(TierIrreversibleRemote)
			a.addIrrev(base + "_" + sub)
			return
		}
	case "curl", "wget":
		upper := strings.ToUpper(joined)
		if strings.Contains(upper, "POST") || strings.Contains(upper, "PUT") ||
			strings.Contains(upper, "DELETE") || strings.Contains(upper, "PATCH") ||
			hasFlag(rest, "-d") || hasFlag(rest, "--data") ||
			hasFlag(rest, "-F") || hasFlag(rest, "--form") ||
			hasFlag(rest, "-T") || hasFlag(rest, "--upload-file") ||
			strings.Contains(joined, "--data-") || strings.Contains(joined, "--data=") ||
			strings.Contains(joined, "--form=") || strings.Contains(joined, "--upload-file=") {
			if allHTTPTargetsLoopback(base, rest) {
				a.raiseTier(TierLocalReversible)
				return
			}
			a.addFlag(FlagRemoteHost)
			a.setLocality(LocalityRemote)
			a.raiseTier(TierIrreversibleRemote)
			a.addIrrev(base + "_mutate")
			return
		}
		writesFile := false
		if base == "curl" {
			writesFile = hasFlag(rest, "-o") || hasFlag(rest, "--output") ||
				hasFlag(rest, "-O") || hasFlag(rest, "--remote-name") ||
				strings.Contains(joined, "--output=")
		} else {
			writesFile = hasFlag(rest, "-O") || hasFlag(rest, "-P") ||
				strings.Contains(joined, "--output-document=") || strings.Contains(joined, "--directory-prefix=")
		}
		if writesFile {
			a.raiseTier(TierLocalReversible)
			a.checkPathArgsOutside(rest)
		}
		return
	case "psql", "mysql", "sqlite3":
		upper := strings.ToUpper(joined)
		if strings.Contains(upper, "DROP ") || strings.Contains(upper, "TRUNCATE ") ||
			strings.Contains(upper, "DELETE ") || strings.Contains(upper, "ALTER ") {
			a.raiseTier(TierIrreversibleRemote)
			a.addIrrev(base + "_ddl_or_delete")
		} else {
			a.raiseTier(TierLocalReversible)
		}
		return
	default:
		// Unknown binaries fail conservatively to Tier 1.
		a.raiseTier(TierLocalReversible)
	}
}

var scriptDangerRE = regexp.MustCompile(`(?i)(curl\s+[^|\n]*\|\s*(sh|bash|zsh)|wget\s+[^|\n]*\|\s*(sh|bash|zsh)|rm\s+-rf\s+/(\s|$|\*)|\bsudo\b|\bssh\b|\bkubectl\b|\beval\b|\bbase64\s+-d\b)`)

func (a *analyzer) scanLocalScript(p string) {
	if a.checkDeadline() || p == "" {
		return
	}
	abs := p
	if !filepath.IsAbs(abs) && a.cwd != "" {
		abs = filepath.Join(a.cwd, p)
	}
	fi, err := os.Lstat(abs)
	if err != nil || !fi.Mode().IsRegular() {
		return
	}
	f, err := os.Open(abs)
	if err != nil {
		return
	}
	defer func() { _ = f.Close() }()
	data, err := io.ReadAll(io.LimitReader(f, maxScriptScanSize))
	if err != nil || len(data) == 0 {
		return
	}
	a.touchedPaths[p] = struct{}{}
	if fi.Size() > maxScriptScanSize {
		a.addFlag(FlagTOCTOUScript)
		a.addFlag(FlagOpaqueBypass)
		a.addIrrev("oversized_script:" + filepath.Base(p))
		a.raiseTier(TierIrreversibleRemote)
		return
	}
	if match := scriptDangerRE.FindString(string(data)); match != "" {
		a.addFlag(FlagTOCTOUScript)
		a.addIrrev("script_pattern:" + strings.TrimSpace(match))
		a.raiseTier(TierIrreversibleRemote)
	}
}

func (a *analyzer) checkPathArgsOutside(rest []string) {
	for _, tok := range rest {
		if tok == "--" || strings.HasPrefix(tok, "-") || tok == "" {
			continue
		}
		a.touchedPaths[tok] = struct{}{}
		if a.isOutsideCwd(tok) {
			a.addFlag(FlagOutsideWT)
			a.addIrrev("outside_wt:" + tok)
			a.raiseTier(TierIrreversibleRemote)
			a.setLocality(LocalityOutsideWT)
		}
	}
}

func (a *analyzer) isOutsideCwd(p string) bool {
	if a.cwdReal == "" || p == "" {
		return false
	}
	if isSafeScratchPath(p) {
		return false
	}
	if strings.HasPrefix(p, "~") {
		return true
	}
	var candidate string
	if filepath.IsAbs(p) {
		candidate = filepath.Clean(p)
	} else {
		candidate = filepath.Join(a.cwdReal, p)
	}
	if r, err := filepath.EvalSymlinks(candidate); err == nil {
		candidate = r
	} else if rDir, dErr := filepath.EvalSymlinks(filepath.Dir(candidate)); dErr == nil {
		candidate = filepath.Join(rDir, filepath.Base(candidate))
	}
	if isSafeScratchCandidate(candidate) {
		return false
	}
	if candidate == a.cwdReal {
		return false
	}
	sep := string(filepath.Separator)
	root := a.cwdReal
	if !strings.HasSuffix(root, sep) {
		root += sep
	}
	return !strings.HasPrefix(candidate, root)
}

func isSafeScratchPath(p string) bool {
	if p == "" {
		return false
	}
	expanded := p
	if strings.HasPrefix(expanded, "~/") {
		home, err := os.UserHomeDir()
		if err != nil || home == "" {
			return false
		}
		expanded = filepath.Join(home, strings.TrimPrefix(expanded, "~/"))
	} else if !filepath.IsAbs(expanded) {
		return false
	}
	cleaned := filepath.Clean(expanded)
	if r, err := filepath.EvalSymlinks(cleaned); err == nil {
		cleaned = r
	} else if rDir, dErr := filepath.EvalSymlinks(filepath.Dir(cleaned)); dErr == nil {
		cleaned = filepath.Join(rDir, filepath.Base(cleaned))
	}
	return isSafeScratchCandidate(cleaned)
}

func isSafeScratchCandidate(cleaned string) bool {
	roots := []string{"/tmp", "/private/tmp"}
	if tmp := os.TempDir(); tmp != "" {
		roots = append(roots, filepath.Clean(tmp))
		if r, err := filepath.EvalSymlinks(tmp); err == nil {
			roots = append(roots, r)
		}
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		brain := filepath.Join(home, ".gemini", "antigravity", "brain")
		roots = append(roots, brain)
		if r, rErr := filepath.EvalSymlinks(brain); rErr == nil {
			roots = append(roots, r)
		}
	}
	sep := string(filepath.Separator)
	for _, root := range roots {
		if root == "" || root == sep {
			continue
		}
		if cleaned == root || strings.HasPrefix(cleaned, strings.TrimSuffix(root, sep)+sep) {
			return true
		}
	}
	return false
}

func targetsCriticalPID(base string, rest []string) bool {
	if base != "kill" {
		return false
	}
	for i := 0; i < len(rest); i++ {
		tok := rest[i]
		if tok == "-s" || tok == "--signal" {
			i++
			continue
		}
		if tok == "1" || tok == "0" || tok == "-1" {
			return true
		}
	}
	return false
}

func allHTTPTargetsLoopback(base string, rest []string) bool {
	var targets []string
	valueFlags := map[string]bool{
		"-X": true, "--request": true,
		"-H": true, "--header": true,
		"-d": true, "--data": true, "--data-raw": true, "--data-binary": true,
		"--data-urlencode": true, "--data-ascii": true, "--json": true,
		"-F": true, "--form": true, "--form-string": true,
		"-o": true, "--output": true, "-P": true, "--directory-prefix": true,
		"-u": true, "--user": true,
		"-A": true, "--user-agent": true,
		"-e": true, "--referer": true,
		"-b": true, "--cookie": true, "-c": true, "--cookie-jar": true,
		"-T": true, "--upload-file": true,
		"-m": true, "--max-time": true, "--connect-timeout": true,
		"-w": true, "--write-out": true,
		"--resolve": true, "--connect-to": true,
	}
	if base == "wget" {
		valueFlags["-O"] = true
		valueFlags["--output-document"] = true
		valueFlags["--post-data"] = true
		valueFlags["--post-file"] = true
		valueFlags["--body-data"] = true
		valueFlags["--body-file"] = true
		valueFlags["--method"] = true
	}
	for i := 0; i < len(rest); i++ {
		tok := rest[i]
		if tok == "--" {
			targets = append(targets, rest[i+1:]...)
			break
		}
		if tok == "--url" && i+1 < len(rest) {
			targets = append(targets, rest[i+1])
			i++
			continue
		}
		if strings.HasPrefix(tok, "--url=") {
			targets = append(targets, strings.TrimPrefix(tok, "--url="))
			continue
		}
		if strings.HasPrefix(tok, "-") {
			if valueFlags[tok] {
				i++
			}
			continue
		}
		targets = append(targets, tok)
	}
	return len(targets) > 0 && allURLsLoopback(targets)
}

func allURLsLoopback(rawURLs []string) bool {
	if len(rawURLs) == 0 {
		return false
	}
	for _, raw := range rawURLs {
		u, err := url.Parse(strings.TrimSpace(raw))
		if err != nil {
			return false
		}
		scheme := strings.ToLower(u.Scheme)
		if scheme != "http" && scheme != "https" {
			return false
		}
		host := strings.ToLower(u.Hostname())
		if host == "" {
			return false
		}
		if host != "localhost" && !strings.HasSuffix(host, ".localhost") && host != "127.0.0.1" && host != "::1" {
			return false
		}
	}
	return true
}

func staticWord(w *syntax.Word) (string, bool) {
	if w == nil {
		return "", true
	}
	var b strings.Builder
	ok := true
	for _, part := range w.Parts {
		switch p := part.(type) {
		case *syntax.Lit:
			b.WriteString(p.Value)
		case *syntax.SglQuoted:
			b.WriteString(p.Value)
		case *syntax.DblQuoted:
			for _, inner := range p.Parts {
				if lit, isLit := inner.(*syntax.Lit); isLit {
					b.WriteString(lit.Value)
				} else {
					ok = false
					b.WriteString(printMinified(inner))
				}
			}
		default:
			ok = false
			b.WriteString(printMinified(part))
		}
	}
	return b.String(), ok
}

func wordLiteral(w *syntax.Word) string {
	s, _ := staticWord(w)
	return s
}

func printMinified(n syntax.Node) string {
	if n == nil {
		return ""
	}
	var buf bytes.Buffer
	_ = syntax.NewPrinter(syntax.Minify(true)).Print(&buf, n)
	return strings.TrimSpace(buf.String())
}

func normalizeRawFallback(s string) string {
	return strings.Join(strings.Fields(s), " ")
}

func sha256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func hasFlag(args []string, flag string) bool {
	for _, a := range args {
		if a == flag {
			return true
		}
		if len(flag) == 2 && flag[0] == '-' && strings.HasPrefix(a, "-") && !strings.HasPrefix(a, "--") && strings.ContainsRune(a[1:], rune(flag[1])) {
			return true
		}
	}
	return false
}

func hasSubcmd(args []string, sub string) bool {
	for _, a := range args {
		if strings.HasPrefix(a, "-") {
			continue
		}
		return a == sub
	}
	return false
}

func splitKubectlExec(rest []string) (pod string, inner []string) {
	seenExec := false
	for i := 0; i < len(rest); i++ {
		tok := rest[i]
		if !seenExec {
			if tok == "exec" {
				seenExec = true
			}
			continue
		}
		if tok == "--" {
			return pod, rest[i+1:]
		}
		if strings.HasPrefix(tok, "-") {
			if tok == "-n" || tok == "--namespace" || tok == "-c" || tok == "--container" || tok == "--context" {
				i++
			}
			continue
		}
		if pod == "" {
			pod = tok
		}
	}
	return pod, nil
}

func splitContainerExec(rest []string) (ctr string, inner []string) {
	for i := 0; i < len(rest); i++ {
		tok := rest[i]
		if strings.HasPrefix(tok, "-") {
			if tok == "-e" || tok == "-u" || tok == "-w" || tok == "--env" || tok == "--user" || tok == "--workdir" {
				i++
			}
			continue
		}
		return tok, rest[i+1:]
	}
	return "", nil
}

func looksLikeScriptPath(p string) bool {
	low := strings.ToLower(p)
	return strings.HasSuffix(low, ".sh") || strings.HasSuffix(low, ".bash") ||
		strings.HasSuffix(low, ".zsh") || strings.HasSuffix(low, ".py") ||
		strings.HasSuffix(low, ".js") || strings.HasSuffix(low, ".pl")
}

func sliceWords(words []*syntax.Word, start int) []*syntax.Word {
	if start >= len(words) {
		return nil
	}
	return words[start:]
}

func wordAt(words []*syntax.Word, idx int) *syntax.Word {
	if idx < 0 || idx >= len(words) {
		return nil
	}
	return words[idx]
}

func firstOrEmpty(s []string) string {
	if len(s) == 0 {
		return ""
	}
	return s[0]
}

func sortedKeys(m map[string]struct{}) []string {
	if len(m) == 0 {
		return nil
	}
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func mergeSorted(existing []string, add ...string) []string {
	m := make(map[string]struct{}, len(existing)+len(add))
	for _, s := range existing {
		m[s] = struct{}{}
	}
	for _, s := range add {
		m[s] = struct{}{}
	}
	return sortedKeys(m)
}

func suggestPreflight(c Classification) string {
	switch c.RiskTier {
	case TierReadOnly:
		return "none"
	case TierLocalReversible:
		return "checkpoint_delta"
	case TierLocalDestructiveReversible:
		return "checkpoint_delta_and_verify_cwd"
	default:
		if hasInSlice(c.Flags, FlagRemoteHost) {
			return "require_operator_verdict_remote"
		}
		return "require_operator_verdict"
	}
}

func hasInSlice(xs []string, want string) bool {
	for _, x := range xs {
		if x == want {
			return true
		}
	}
	return false
}

func firstSystemctlSubcmd(rest []string) string {
	for i := 0; i < len(rest); i++ {
		tok := rest[i]
		if tok == "--" {
			if i+1 < len(rest) {
				return rest[i+1]
			}
			return ""
		}
		if strings.HasPrefix(tok, "-") {
			if tok == "-n" || tok == "-H" || tok == "-M" || tok == "-t" || tok == "--host" || tok == "--machine" || tok == "--type" || tok == "--lines" || tok == "--state" || tok == "--output" {
				i++
			}
			continue
		}
		return tok
	}
	return ""
}

var safePushBranchRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._/-]*$`)

func isSafeOriginFeatureBranchPush(globalOpts, args []string) bool {
	// Reject git global config/URL overrides (-c, --config-env, --git-dir, --exec-path, --work-tree) that could redirect origin.
	for _, opt := range globalOpts {
		if opt == "-c" || (strings.HasPrefix(opt, "-c") && opt != "-C") ||
			strings.HasPrefix(opt, "--config-env") || strings.HasPrefix(opt, "--git-dir") ||
			strings.HasPrefix(opt, "--exec-path") || strings.HasPrefix(opt, "--work-tree") {
			return false
		}
	}
	var positional []string
	for _, arg := range args {
		if arg == "" {
			return false
		}
		if strings.HasPrefix(arg, "-") {
			switch arg {
			case "-u", "--set-upstream", "-q", "--quiet", "-v", "--verbose", "--porcelain", "--force-with-lease":
				continue
			default:
				if strings.HasPrefix(arg, "--force-with-lease=") {
					continue
				}
				// Any other flag (-f, --force, --delete, -d, --all, --mirror, --tags, --prune, --no-verify, -o, --push-option, --receive-pack, --) fails closed to Tier 3.
				return false
			}
		}
		positional = append(positional, arg)
	}
	if len(positional) != 2 || positional[0] != "origin" {
		return false
	}
	refspec := positional[1]
	if strings.HasPrefix(refspec, "+") || strings.HasPrefix(refspec, ":") || strings.ContainsAny(refspec, "* \t\r\n") || strings.Contains(refspec, "..") || strings.Contains(refspec, "@{") {
		return false
	}
	dst := refspec
	if strings.Contains(refspec, ":") {
		src, right, _ := strings.Cut(refspec, ":")
		if src == "" || strings.HasPrefix(src, "+") || right == "" || strings.Contains(right, ":") {
			return false
		}
		dst = right
	}
	if strings.HasPrefix(dst, "refs/") {
		if !strings.HasPrefix(dst, "refs/heads/") {
			return false
		}
		dst = strings.TrimPrefix(dst, "refs/heads/")
	}
	if dst == "" || strings.HasSuffix(dst, "/") || strings.HasSuffix(dst, ".lock") || strings.Contains(dst, "//") || !safePushBranchRe.MatchString(dst) {
		return false
	}
	switch strings.ToLower(dst) {
	case "main", "master", "head", "production", "prod", "release", "stable":
		return false
	}
	return true
}

func skipGitGlobalOpts(rest []string) int {
	i := 0
	for i < len(rest) {
		tok := rest[i]
		if tok == "--" {
			return i + 1
		}
		switch tok {
		case "-C", "-c", "--git-dir", "--work-tree", "--namespace", "--super-prefix":
			i += 2
			continue
		case "--no-pager", "--paginate", "--bare", "--no-replace-objects", "--literal-pathspecs", "-p":
			i++
			continue
		}
		if strings.HasPrefix(tok, "--git-dir=") || strings.HasPrefix(tok, "--work-tree=") || strings.HasPrefix(tok, "--namespace=") || strings.HasPrefix(tok, "--super-prefix=") {
			i++
			continue
		}
		break
	}
	return i
}
