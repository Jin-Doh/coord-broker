package invariant

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"net"
	"path"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/Jin-Doh/coord-broker/internal/crypto"
	"github.com/Jin-Doh/coord-broker/internal/model"
)

// Invariant predicate kinds.
const (
	KindASTCallContract  = "ast_call_contract"
	KindSQLRLSContract   = "sql_rls_contract"
	KindRouteACLContract = "route_acl_contract"
	KindPatternGuard     = "pattern_guard"
	KindExecProbe        = "exec_probe"
)

// Invariant lifecycle states.
const (
	StateShadow      = "shadow"
	StateActive      = "active"
	StateQuarantined = "quarantined"
	StateGraduated   = "graduated"
	StateExpired     = "expired"
)

// Invariant severities.
const (
	SeverityAdvisory = "advisory"
	SeverityWarn     = "warn"
	SeverityBlock    = "block"
)

// Invariant tiers.
const (
	TierT0 = "T0"
	TierT1 = "T1"
	TierT2 = "T2"
)

// Invariant sources.
const (
	SourceSessionDeclared = "session_declared"
	SourceQAFailure       = "qa_failure"
	SourceProdIncident    = "prod_incident"
	SourceRepoContract    = "repo_contract"
)

// Subject polarities for O(1) assumption clash detection.
const (
	PolarityRequire = "require"
	PolarityForbid  = "forbid"
)

// Allowlisted exec_probe runner kinds.
const (
	RunnerGoTest       = "go_test"
	RunnerSQLRLSDryRun = "sql_rls_dryrun"
	RunnerHTTPContract = "http_contract"
)

var (
	testNameRe     = regexp.MustCompile(`^Test[A-Za-z0-9_]+$`)
	safePackageRe  = regexp.MustCompile(`^[A-Za-z0-9_./\-]+$`)
	safeTargetRe   = regexp.MustCompile(`^[A-Za-z0-9_./:\-=]+$`)
	sqlIdentStrip  = strings.NewReplacer("\"", "", "`", "", "'", "")
	sqlInsertRe    = regexp.MustCompile(`(?is)\binsert\s+(?:or\s+[a-z]+\s+)?into\s+([a-z0-9_."` + "`" + `']+)\s*(?:\(([^)]*)\))?`)
	sqlUpdateRe    = regexp.MustCompile(`(?is)\bupdate\s+(?:or\s+[a-z]+\s+)?([a-z0-9_."` + "`" + `']+)\s+set\b`)
	sqlDeleteRe    = regexp.MustCompile(`(?is)\bdelete\s+from\s+([a-z0-9_."` + "`" + `']+)\b`)
	sqlBlockCommRe = regexp.MustCompile(`(?s)/\*.*?\*/`)
	sqlLineCommRe  = regexp.MustCompile(`(?m)--[^\n]*`)
	cidrTokenRe    = regexp.MustCompile(`\b(?:\d{1,3}\.){3}\d{1,3}/\d{1,2}\b`)

	defaultPrivateBlockPatterns = []string{
		"deny 10.",
		"deny 172.16.",
		"deny 192.168.",
		"deny private",
		"block_private_ip",
		"private_ip_blocked",
		"is_private",
		"rfc1918",
		"remote_ip",
		"geo $is_private",
	}
)

// ASTCallContractSpec constrains arguments passed to a Go function or method call.
type ASTCallContractSpec struct {
	CallTarget          string   `json:"call_target"`
	ArgField            string   `json:"arg_field,omitempty"`
	ForbiddenValues     []string `json:"forbidden_values,omitempty"`
	RequiredValues      []string `json:"required_values,omitempty"`
	RequireFieldPresent bool     `json:"require_field_present,omitempty"`
	Message             string   `json:"message,omitempty"`
}

// SQLRLSContractSpec requires RLS/owner columns (or an enclosing wrapper call) on SQL statements.
type SQLRLSContractSpec struct {
	Tables              []string `json:"tables"`
	Operations          []string `json:"operations,omitempty"`
	RequiredColumns     []string `json:"required_columns"`
	AllowEnclosingCalls []string `json:"allow_enclosing_calls,omitempty"`
	Message             string   `json:"message,omitempty"`
}

// RouteACLContractSpec enforces static route/proxy ACL invariants (e.g. RFC1918 exceptions, auth guards).
type RouteACLContractSpec struct {
	PathPrefix             string   `json:"path_prefix"`
	RequireCIDRExceptions  []string `json:"require_cidr_exceptions,omitempty"`
	PrivateIPBlockPatterns []string `json:"private_ip_block_patterns,omitempty"`
	ForbidPublicAllow      bool     `json:"forbid_public_allow,omitempty"`
	RequireAuthMiddleware  []string `json:"require_auth_middleware,omitempty"`
	Message                string   `json:"message,omitempty"`
}

// PatternGuardSpec enforces an RE2 regex with optional context gating.
type PatternGuardSpec struct {
	Pattern            string `json:"pattern"`
	Mode               string `json:"mode,omitempty"` // forbid (default) | require
	ContextPattern     string `json:"context_pattern,omitempty"`
	ContextWindowLines int    `json:"context_window_lines,omitempty"`
	Message            string `json:"message,omitempty"`
}

// ExecProbeSpec defines an allowlisted sandboxed execution probe. Arbitrary shell commands are forbidden.
type ExecProbeSpec struct {
	RunnerKind string `json:"runner_kind"` // go_test | sql_rls_dryrun | http_contract
	Package    string `json:"package,omitempty"`
	TestName   string `json:"test_name,omitempty"`
	Target     string `json:"target,omitempty"`
	Message    string `json:"message,omitempty"`
}

// WitnessSpec holds paired must_fail / must_pass fixtures proving a predicate fires cleanly.
type WitnessSpec struct {
	MustFail string `json:"must_fail"`
	MustPass string `json:"must_pass"`
	FilePath string `json:"file_path,omitempty"`
}

// EvalResult reports the outcome of evaluating one predicate against a single file.
type EvalResult struct {
	Violated    bool           `json:"violated"`
	InvariantID string         `json:"invariant_id,omitempty"`
	Kind        string         `json:"kind"`
	FilePath    string         `json:"file_path,omitempty"`
	Line        int            `json:"line,omitempty"`
	Reason      string         `json:"reason,omitempty"`
	Detail      map[string]any `json:"detail,omitempty"`
}

func decodeStrict(raw json.RawMessage, dst any) error {
	if len(bytes.TrimSpace(raw)) == 0 {
		return errors.New("empty json spec")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return errors.New("unexpected trailing json tokens")
	}
	return nil
}

// ComputePredicateHash computes a deterministic SHA-256 hash over canonicalized predicate spec JSON.
func ComputePredicateHash(spec json.RawMessage) (string, error) {
	if len(bytes.TrimSpace(spec)) == 0 {
		return "", errors.New("predicate spec is empty")
	}
	var generic any
	if err := json.Unmarshal(spec, &generic); err != nil {
		return "", fmt.Errorf("parse predicate spec for hash: %w", err)
	}
	return crypto.CanonicalSHA256(generic)
}

// ParseAndValidateSpec decodes and validates a typed predicate spec by kind.
func ParseAndValidateSpec(kind string, raw json.RawMessage) (any, error) {
	switch kind {
	case KindASTCallContract:
		var s ASTCallContractSpec
		if err := decodeStrict(raw, &s); err != nil {
			return nil, fmt.Errorf("invalid %s spec: %w", kind, err)
		}
		if strings.TrimSpace(s.CallTarget) == "" {
			return nil, errors.New("ast_call_contract requires call_target")
		}
		if len(s.ForbiddenValues) == 0 && len(s.RequiredValues) == 0 && !s.RequireFieldPresent {
			return nil, errors.New("ast_call_contract requires forbidden_values, required_values, or require_field_present")
		}
		return s, nil

	case KindSQLRLSContract:
		var s SQLRLSContractSpec
		if err := decodeStrict(raw, &s); err != nil {
			return nil, fmt.Errorf("invalid %s spec: %w", kind, err)
		}
		if len(s.Tables) == 0 {
			return nil, errors.New("sql_rls_contract requires at least one table")
		}
		if len(s.RequiredColumns) == 0 {
			return nil, errors.New("sql_rls_contract requires at least one required_column")
		}
		if len(s.Operations) == 0 {
			s.Operations = []string{"INSERT", "UPDATE"}
		}
		for i, op := range s.Operations {
			norm := strings.ToUpper(strings.TrimSpace(op))
			switch norm {
			case "INSERT", "UPDATE", "DELETE":
				s.Operations[i] = norm
			default:
				return nil, fmt.Errorf("unsupported sql operation %q (want INSERT|UPDATE|DELETE)", op)
			}
		}
		return s, nil

	case KindRouteACLContract:
		var s RouteACLContractSpec
		if err := decodeStrict(raw, &s); err != nil {
			return nil, fmt.Errorf("invalid %s spec: %w", kind, err)
		}
		if strings.TrimSpace(s.PathPrefix) == "" {
			return nil, errors.New("route_acl_contract requires path_prefix")
		}
		if len(s.RequireCIDRExceptions) == 0 && !s.ForbidPublicAllow && len(s.RequireAuthMiddleware) == 0 {
			return nil, errors.New("route_acl_contract requires require_cidr_exceptions, forbid_public_allow, or require_auth_middleware")
		}
		for _, cidr := range s.RequireCIDRExceptions {
			if _, _, err := net.ParseCIDR(strings.TrimSpace(cidr)); err != nil {
				return nil, fmt.Errorf("invalid CIDR %q in route_acl_contract: %w", cidr, err)
			}
		}
		return s, nil

	case KindPatternGuard:
		var s PatternGuardSpec
		if err := decodeStrict(raw, &s); err != nil {
			return nil, fmt.Errorf("invalid %s spec: %w", kind, err)
		}
		if s.Pattern == "" {
			return nil, errors.New("pattern_guard requires pattern")
		}
		if _, err := regexp.Compile(s.Pattern); err != nil {
			return nil, fmt.Errorf("invalid RE2 pattern %q: %w", s.Pattern, err)
		}
		if s.Mode == "" {
			s.Mode = PolarityForbid
		}
		if s.Mode != PolarityForbid && s.Mode != PolarityRequire {
			return nil, fmt.Errorf("invalid pattern_guard mode %q (want forbid|require)", s.Mode)
		}
		if s.ContextPattern != "" {
			if _, err := regexp.Compile(s.ContextPattern); err != nil {
				return nil, fmt.Errorf("invalid RE2 context_pattern %q: %w", s.ContextPattern, err)
			}
		}
		return s, nil

	case KindExecProbe:
		var s ExecProbeSpec
		if err := decodeStrict(raw, &s); err != nil {
			return nil, fmt.Errorf("invalid %s spec (arbitrary shell commands forbidden): %w", kind, err)
		}
		switch s.RunnerKind {
		case RunnerGoTest:
			if !testNameRe.MatchString(s.TestName) {
				return nil, fmt.Errorf("exec_probe go_test test_name %q must match %s", s.TestName, testNameRe.String())
			}
			if s.Package != "" && !isSafeGoPackage(s.Package) {
				return nil, fmt.Errorf("exec_probe invalid package %q", s.Package)
			}
		case RunnerSQLRLSDryRun, RunnerHTTPContract:
			if s.Target == "" || !safeTargetRe.MatchString(s.Target) || strings.Contains(s.Target, "..") {
				return nil, fmt.Errorf("exec_probe %s requires safe target", s.RunnerKind)
			}
			if s.TestName != "" && !testNameRe.MatchString(s.TestName) {
				return nil, fmt.Errorf("exec_probe test_name %q must match %s", s.TestName, testNameRe.String())
			}
		default:
			return nil, fmt.Errorf("unsupported exec_probe runner_kind %q (allowlist: go_test|sql_rls_dryrun|http_contract)", s.RunnerKind)
		}
		return s, nil

	default:
		return nil, fmt.Errorf("unknown invariant kind %q", kind)
	}
}

// ValidateWitness checks that the invariant spec is valid and that its witness satisfies
// both must_fail (violation detected) and must_pass (clean). If content is empty, inv.Witness is used.
func ValidateWitness(inv model.InvariantRecord, content json.RawMessage) error {
	if _, err := ParseAndValidateSpec(inv.Kind, inv.Spec); err != nil {
		return err
	}
	raw := content
	if len(bytes.TrimSpace(raw)) == 0 {
		raw = inv.Witness
	}
	var w WitnessSpec
	if err := decodeStrict(raw, &w); err != nil {
		return fmt.Errorf("invalid witness: %w", err)
	}
	if strings.TrimSpace(w.MustFail) == "" {
		return errors.New("witness requires non-empty must_fail sample")
	}
	if strings.TrimSpace(w.MustPass) == "" {
		return errors.New("witness requires non-empty must_pass sample")
	}
	if w.MustFail == w.MustPass {
		return errors.New("witness must_fail and must_pass samples must differ")
	}
	// exec_probe is executed out-of-process in the sandboxed Stage 3 runner.
	if inv.Kind == KindExecProbe {
		return nil
	}

	samplePath := w.FilePath
	if samplePath == "" {
		switch inv.Kind {
		case KindASTCallContract:
			samplePath = "witness.go"
		case KindSQLRLSContract:
			samplePath = "witness.sql"
		case KindRouteACLContract:
			samplePath = "witness.conf"
		default:
			samplePath = "witness.txt"
		}
	}

	// Ignore prefilter_tokens during witness validation so a bad prefilter can't hide broken logic.
	probeInv := inv
	probeInv.PrefilterTokens = nil

	failRes, err := EvalStatic(probeInv, samplePath, []byte(w.MustFail))
	if err != nil {
		return fmt.Errorf("witness must_fail evaluation failed: %w", err)
	}
	if !failRes.Violated {
		return fmt.Errorf("witness must_fail was not detected by %s rule", inv.Kind)
	}

	passRes, err := EvalStatic(probeInv, samplePath, []byte(w.MustPass))
	if err != nil {
		return fmt.Errorf("witness must_pass evaluation failed: %w", err)
	}
	if passRes.Violated {
		return fmt.Errorf("witness must_pass unexpectedly triggered %s rule: %s", inv.Kind, passRes.Reason)
	}
	return nil
}

// ExtractSubjects derives indexed semantic subjects from a predicate spec for O(1) clash detection.
func ExtractSubjects(inv model.InvariantRecord) ([]model.InvariantSubject, error) {
	parsed, err := ParseAndValidateSpec(inv.Kind, inv.Spec)
	if err != nil {
		return nil, err
	}
	var subs []model.InvariantSubject
	add := func(subjectKey, polarity, valueKey string) {
		subs = append(subs, model.InvariantSubject{
			InvariantID: inv.ID,
			RepoRoot:    inv.RepoRoot,
			SubjectKey:  subjectKey,
			Polarity:    polarity,
			ValueKey:    valueKey,
		})
	}

	switch s := parsed.(type) {
	case ASTCallContractSpec:
		key := fmt.Sprintf("ast_call:%s:%s", s.CallTarget, s.ArgField)
		for _, v := range s.ForbiddenValues {
			add(key, PolarityForbid, v)
		}
		for _, v := range s.RequiredValues {
			add(key, PolarityRequire, v)
		}
		if s.RequireFieldPresent && len(s.RequiredValues) == 0 {
			add(key, PolarityRequire, "*")
		}
	case SQLRLSContractSpec:
		for _, tbl := range s.Tables {
			t := strings.ToLower(strings.TrimSpace(tbl))
			for _, col := range s.RequiredColumns {
				add(fmt.Sprintf("sql_rls:%s:%s", t, strings.ToLower(strings.TrimSpace(col))), PolarityRequire, "present")
			}
			for _, fn := range s.AllowEnclosingCalls {
				add(fmt.Sprintf("sql_rls:%s:enclosing", t), PolarityRequire, strings.TrimSpace(fn))
			}
		}
	case RouteACLContractSpec:
		for _, cidr := range s.RequireCIDRExceptions {
			add(fmt.Sprintf("route_acl:%s:cidr", s.PathPrefix), PolarityRequire, strings.TrimSpace(cidr))
		}
		if s.ForbidPublicAllow {
			add(fmt.Sprintf("route_acl:%s:public_allow", s.PathPrefix), PolarityForbid, "0.0.0.0/0")
		}
		for _, mw := range s.RequireAuthMiddleware {
			add(fmt.Sprintf("route_acl:%s:auth", s.PathPrefix), PolarityRequire, strings.TrimSpace(mw))
		}
	case PatternGuardSpec:
		add("pattern:"+s.Pattern, s.Mode, s.ContextPattern)
	case ExecProbeSpec:
		val := s.TestName
		if val == "" {
			val = s.Target
		}
		add(fmt.Sprintf("exec_probe:%s:%s", s.RunnerKind, s.Package), PolarityRequire, val)
	}
	return dedupSubjects(subs), nil
}

func dedupSubjects(in []model.InvariantSubject) []model.InvariantSubject {
	seen := make(map[string]struct{}, len(in))
	out := make([]model.InvariantSubject, 0, len(in))
	for _, s := range in {
		k := s.SubjectKey + "\x00" + s.Polarity + "\x00" + s.ValueKey
		if _, ok := seen[k]; ok {
			continue
		}
		seen[k] = struct{}{}
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].SubjectKey != out[j].SubjectKey {
			return out[i].SubjectKey < out[j].SubjectKey
		}
		if out[i].Polarity != out[j].Polarity {
			return out[i].Polarity < out[j].Polarity
		}
		return out[i].ValueKey < out[j].ValueKey
	})
	return out
}

// PrefilterMatches returns true if at least one prefilter token is present in content,
// or if no prefilter tokens are configured.
func PrefilterMatches(tokens []string, content []byte) bool {
	if len(tokens) == 0 {
		return true
	}
	for _, tok := range tokens {
		if tok != "" && bytes.Contains(content, []byte(tok)) {
			return true
		}
	}
	return false
}

// EvalStatic evaluates a static invariant predicate against file content.
// Returns (EvalResult{Violated: false}, nil) for exec_probe (verified via SignedProof).
func EvalStatic(inv model.InvariantRecord, relPath string, content []byte) (EvalResult, error) {
	if inv.Kind == KindExecProbe {
		return EvalResult{InvariantID: inv.ID, Kind: inv.Kind, FilePath: relPath}, nil
	}
	if !PrefilterMatches(inv.PrefilterTokens, content) {
		return EvalResult{InvariantID: inv.ID, Kind: inv.Kind, FilePath: relPath}, nil
	}
	parsed, err := ParseAndValidateSpec(inv.Kind, inv.Spec)
	if err != nil {
		return EvalResult{}, err
	}
	switch s := parsed.(type) {
	case ASTCallContractSpec:
		return evalASTCallContract(inv.ID, s, relPath, content)
	case SQLRLSContractSpec:
		return evalSQLRLSContract(inv.ID, s, relPath, content)
	case RouteACLContractSpec:
		return evalRouteACLContract(inv.ID, s, relPath, content)
	case PatternGuardSpec:
		return evalPatternGuard(inv.ID, s, relPath, content)
	default:
		return EvalResult{}, fmt.Errorf("unsupported static kind %q", inv.Kind)
	}
}

func evalASTCallContract(invID string, spec ASTCallContractSpec, relPath string, content []byte) (EvalResult, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, relPath, content, parser.AllErrors)
	if err != nil {
		return EvalResult{}, fmt.Errorf("parse go file %q: %w", relPath, err)
	}

	// Collect package-level string constants/vars for simple indirection resolution.
	pkgStrings := make(map[string]string)
	for _, decl := range file.Decls {
		gd, ok := decl.(*ast.GenDecl)
		if !ok || (gd.Tok != token.CONST && gd.Tok != token.VAR) {
			continue
		}
		for _, sp := range gd.Specs {
			vs, ok := sp.(*ast.ValueSpec)
			if !ok {
				continue
			}
			for i, name := range vs.Names {
				if i < len(vs.Values) {
					if val, ok := extractStringLiteral(vs.Values[i], nil); ok {
						pkgStrings[name.Name] = val
					}
				}
			}
		}
	}

	forbidden := toSet(spec.ForbiddenValues)
	required := toSet(spec.RequiredValues)
	needField := spec.RequireFieldPresent || len(required) > 0

	var violation *EvalResult
	var checkFunc func(body *ast.BlockStmt, env map[string]string)
	checkFunc = func(body *ast.BlockStmt, env map[string]string) {
		if body == nil || violation != nil {
			return
		}
		ast.Inspect(body, func(n ast.Node) bool {
			if violation != nil || n == nil {
				return false
			}
			switch x := n.(type) {
			case *ast.AssignStmt:
				for i, lhs := range x.Lhs {
					if id, ok := lhs.(*ast.Ident); ok && i < len(x.Rhs) {
						if val, ok := extractStringLiteral(x.Rhs[i], env); ok {
							env[id.Name] = val
						} else if x.Tok == token.ASSIGN {
							delete(env, id.Name)
						}
					}
				}
			case *ast.CallExpr:
				if !matchCallTarget(x.Fun, spec.CallTarget) {
					return true
				}
				line := fset.Position(x.Pos()).Line
				if spec.ArgField == "" {
					// Direct string argument checks.
					foundAny := false
					foundReq := len(required) == 0
					for _, arg := range x.Args {
						val, ok := extractStringLiteral(arg, env)
						if !ok {
							continue
						}
						foundAny = true
						if _, bad := forbidden[val]; bad {
							violation = &EvalResult{
								Violated:    true,
								InvariantID: invID,
								Kind:        KindASTCallContract,
								FilePath:    relPath,
								Line:        line,
								Reason:      firstNonEmpty(spec.Message, fmt.Sprintf("call to %s uses forbidden value %q", spec.CallTarget, val)),
								Detail:      map[string]any{"call_target": spec.CallTarget, "value": val},
							}
							return false
						}
						if _, okReq := required[val]; okReq {
							foundReq = true
						}
					}
					if !foundReq && (needField || foundAny) {
						violation = &EvalResult{
							Violated:    true,
							InvariantID: invID,
							Kind:        KindASTCallContract,
							FilePath:    relPath,
							Line:        line,
							Reason:      firstNonEmpty(spec.Message, fmt.Sprintf("call to %s missing required value in %v", spec.CallTarget, spec.RequiredValues)),
							Detail:      map[string]any{"call_target": spec.CallTarget, "required": spec.RequiredValues},
						}
						return false
					}
					return true
				}

				// Field-level check across composite literal arguments (including &T{...} and direct T{...}).
				fieldFound := false
				for _, arg := range x.Args {
					cl := unwrapCompositeLit(arg)
					if cl == nil {
						continue
					}
					for _, elt := range cl.Elts {
						kv, ok := elt.(*ast.KeyValueExpr)
						if !ok {
							continue
						}
						keyIdent, ok := kv.Key.(*ast.Ident)
						if !ok || keyIdent.Name != spec.ArgField {
							continue
						}
						fieldFound = true
						val, ok := extractStringLiteral(kv.Value, env)
						if !ok {
							// Non-literal value cannot satisfy required literal allowlist.
							if len(required) > 0 {
								violation = &EvalResult{
									Violated:    true,
									InvariantID: invID,
									Kind:        KindASTCallContract,
									FilePath:    relPath,
									Line:        fset.Position(kv.Pos()).Line,
									Reason:      firstNonEmpty(spec.Message, fmt.Sprintf("call to %s field %s must be one of %v", spec.CallTarget, spec.ArgField, spec.RequiredValues)),
									Detail:      map[string]any{"call_target": spec.CallTarget, "field": spec.ArgField, "required": spec.RequiredValues},
								}
								return false
							}
							continue
						}
						if _, bad := forbidden[val]; bad {
							violation = &EvalResult{
								Violated:    true,
								InvariantID: invID,
								Kind:        KindASTCallContract,
								FilePath:    relPath,
								Line:        fset.Position(kv.Pos()).Line,
								Reason:      firstNonEmpty(spec.Message, fmt.Sprintf("call to %s forbids %s: %q", spec.CallTarget, spec.ArgField, val)),
								Detail:      map[string]any{"call_target": spec.CallTarget, "field": spec.ArgField, "value": val},
							}
							return false
						}
						if len(required) > 0 {
							if _, okReq := required[val]; !okReq {
								violation = &EvalResult{
									Violated:    true,
									InvariantID: invID,
									Kind:        KindASTCallContract,
									FilePath:    relPath,
									Line:        fset.Position(kv.Pos()).Line,
									Reason:      firstNonEmpty(spec.Message, fmt.Sprintf("call to %s requires %s in %v (got %q)", spec.CallTarget, spec.ArgField, spec.RequiredValues, val)),
									Detail:      map[string]any{"call_target": spec.CallTarget, "field": spec.ArgField, "value": val, "required": spec.RequiredValues},
								}
								return false
							}
						}
					}
				}
				if needField && !fieldFound {
					violation = &EvalResult{
						Violated:    true,
						InvariantID: invID,
						Kind:        KindASTCallContract,
						FilePath:    relPath,
						Line:        line,
						Reason:      firstNonEmpty(spec.Message, fmt.Sprintf("call to %s missing required field %s", spec.CallTarget, spec.ArgField)),
						Detail:      map[string]any{"call_target": spec.CallTarget, "field": spec.ArgField},
					}
					return false
				}
			}
			return true
		})
	}

	for _, decl := range file.Decls {
		if violation != nil {
			break
		}
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Body == nil {
			continue
		}
		env := copyStringMap(pkgStrings)
		checkFunc(fn.Body, env)
	}
	if violation != nil {
		return *violation, nil
	}
	return EvalResult{InvariantID: invID, Kind: KindASTCallContract, FilePath: relPath}, nil
}

func matchCallTarget(expr ast.Expr, target string) bool {
	switch fn := expr.(type) {
	case *ast.Ident:
		return fn.Name == target
	case *ast.SelectorExpr:
		if fn.Sel.Name == target {
			return true
		}
		if id, ok := fn.X.(*ast.Ident); ok {
			return id.Name+"."+fn.Sel.Name == target
		}
	}
	return false
}

func unwrapCompositeLit(expr ast.Expr) *ast.CompositeLit {
	switch e := expr.(type) {
	case *ast.CompositeLit:
		return e
	case *ast.UnaryExpr:
		if e.Op == token.AND {
			if cl, ok := e.X.(*ast.CompositeLit); ok {
				return cl
			}
		}
	}
	return nil
}

func extractStringLiteral(expr ast.Expr, env map[string]string) (string, bool) {
	switch e := expr.(type) {
	case *ast.BasicLit:
		if e.Kind != token.STRING {
			return "", false
		}
		s, err := strconv.Unquote(e.Value)
		if err != nil {
			return "", false
		}
		return s, true
	case *ast.Ident:
		if env != nil {
			v, ok := env[e.Name]
			return v, ok
		}
	}
	return "", false
}

func evalSQLRLSContract(invID string, spec SQLRLSContractSpec, relPath string, content []byte) (EvalResult, error) {
	tables := make(map[string]struct{}, len(spec.Tables))
	for _, t := range spec.Tables {
		tables[strings.ToLower(strings.TrimSpace(t))] = struct{}{}
	}
	ops := toSet(spec.Operations)
	enclosingAllowed := toSet(spec.AllowEnclosingCalls)

	if strings.HasSuffix(strings.ToLower(relPath), ".go") {
		fset := token.NewFileSet()
		file, err := parser.ParseFile(fset, relPath, content, parser.AllErrors)
		if err != nil {
			return EvalResult{}, fmt.Errorf("parse go file %q for sql_rls_contract: %w", relPath, err)
		}
		var violation *EvalResult
		var walk func(n ast.Node, encloseDepth int)
		walk = func(n ast.Node, encloseDepth int) {
			if n == nil || violation != nil {
				return
			}
			if call, ok := n.(*ast.CallExpr); ok {
				isAllowed := false
				for name := range enclosingAllowed {
					if matchCallTarget(call.Fun, name) {
						isAllowed = true
						break
					}
				}
				if isAllowed {
					encloseDepth++
				}
				for _, arg := range call.Args {
					walk(arg, encloseDepth)
				}
				return
			}
			if lit, ok := n.(*ast.BasicLit); ok && lit.Kind == token.STRING && encloseDepth == 0 {
				s, err := strconv.Unquote(lit.Value)
				if err == nil {
					if res := scanSQLText(invID, spec, tables, ops, s, relPath, fset.Position(lit.Pos()).Line); res.Violated {
						violation = &res
						return
					}
				}
				return
			}
			ast.Inspect(n, func(child ast.Node) bool {
				if child == n || violation != nil {
					return child == n
				}
				walk(child, encloseDepth)
				return false
			})
		}
		walk(file, 0)
		if violation != nil {
			return *violation, nil
		}
		return EvalResult{InvariantID: invID, Kind: KindSQLRLSContract, FilePath: relPath}, nil
	}

	// Non-Go files (.sql, .ts, .js, config): check if enclosing call wraps the file text.
	text := string(content)
	if len(enclosingAllowed) > 0 && hasTextEnclosingCall(text, enclosingAllowed) {
		// Split by non-enclosed occurrences: check per statement where not wrapped.
		lines := strings.Split(text, "\n")
		depth := 0
		var buf strings.Builder
		bufStart := 1
		for i, line := range lines {
			lineStartsAllowed := false
			for fn := range enclosingAllowed {
				if strings.Contains(line, fn+"(") {
					lineStartsAllowed = true
					break
				}
			}
			if lineStartsAllowed || depth > 0 {
				depth += strings.Count(line, "(") - strings.Count(line, ")")
				if depth < 0 {
					depth = 0
				}
				continue
			}
			if buf.Len() == 0 {
				bufStart = i + 1
			}
			buf.WriteString(line)
			buf.WriteByte('\n')
		}
		if res := scanSQLText(invID, spec, tables, ops, buf.String(), relPath, bufStart); res.Violated {
			return res, nil
		}
		return EvalResult{InvariantID: invID, Kind: KindSQLRLSContract, FilePath: relPath}, nil
	}

	if res := scanSQLText(invID, spec, tables, ops, text, relPath, 1); res.Violated {
		return res, nil
	}
	return EvalResult{InvariantID: invID, Kind: KindSQLRLSContract, FilePath: relPath}, nil
}

func hasTextEnclosingCall(text string, allowed map[string]struct{}) bool {
	for fn := range allowed {
		if strings.Contains(text, fn+"(") {
			return true
		}
	}
	return false
}

func normalizeSQLTable(raw string) string {
	cleaned := sqlIdentStrip.Replace(strings.TrimSpace(raw))
	parts := strings.Split(cleaned, ".")
	return strings.ToLower(parts[len(parts)-1])
}

func scanSQLText(invID string, spec SQLRLSContractSpec, tables map[string]struct{}, ops map[string]struct{}, text string, relPath string, baseLine int) EvalResult {
	cleaned := sqlBlockCommRe.ReplaceAllString(text, " ")
	cleaned = sqlLineCommRe.ReplaceAllString(cleaned, " ")
	stmts := strings.Split(cleaned, ";")
	lineOffset := baseLine
	for _, stmt := range stmts {
		st := strings.TrimSpace(stmt)
		curLine := lineOffset
		lineOffset += strings.Count(stmt, "\n")
		if st == "" {
			continue
		}
		lowerStmt := strings.ToLower(st)

		if _, ok := ops["INSERT"]; ok {
			for _, m := range sqlInsertRe.FindAllStringSubmatch(st, -1) {
				tbl := normalizeSQLTable(m[1])
				if _, match := tables[tbl]; !match {
					continue
				}
				checkArea := lowerStmt
				if len(m) > 2 && strings.TrimSpace(m[2]) != "" {
					checkArea = strings.ToLower(m[2])
				}
				for _, col := range spec.RequiredColumns {
					c := strings.ToLower(strings.TrimSpace(col))
					if !containsSQLIdent(checkArea, c) {
						return EvalResult{
							Violated:    true,
							InvariantID: invID,
							Kind:        KindSQLRLSContract,
							FilePath:    relPath,
							Line:        curLine,
							Reason:      firstNonEmpty(spec.Message, fmt.Sprintf("INSERT into %s missing required column %q (or enclosing %v)", tbl, col, spec.AllowEnclosingCalls)),
							Detail:      map[string]any{"table": tbl, "operation": "INSERT", "missing_column": col},
						}
					}
				}
			}
		}

		if _, ok := ops["UPDATE"]; ok {
			for _, m := range sqlUpdateRe.FindAllStringSubmatch(st, -1) {
				tbl := normalizeSQLTable(m[1])
				if _, match := tables[tbl]; !match {
					continue
				}
				for _, col := range spec.RequiredColumns {
					c := strings.ToLower(strings.TrimSpace(col))
					if !containsSQLIdent(lowerStmt, c) {
						return EvalResult{
							Violated:    true,
							InvariantID: invID,
							Kind:        KindSQLRLSContract,
							FilePath:    relPath,
							Line:        curLine,
							Reason:      firstNonEmpty(spec.Message, fmt.Sprintf("UPDATE %s missing required column %q (or enclosing %v)", tbl, col, spec.AllowEnclosingCalls)),
							Detail:      map[string]any{"table": tbl, "operation": "UPDATE", "missing_column": col},
						}
					}
				}
			}
		}

		if _, ok := ops["DELETE"]; ok {
			for _, m := range sqlDeleteRe.FindAllStringSubmatch(st, -1) {
				tbl := normalizeSQLTable(m[1])
				if _, match := tables[tbl]; !match {
					continue
				}
				for _, col := range spec.RequiredColumns {
					c := strings.ToLower(strings.TrimSpace(col))
					if !containsSQLIdent(lowerStmt, c) {
						return EvalResult{
							Violated:    true,
							InvariantID: invID,
							Kind:        KindSQLRLSContract,
							FilePath:    relPath,
							Line:        curLine,
							Reason:      firstNonEmpty(spec.Message, fmt.Sprintf("DELETE from %s missing required column %q (or enclosing %v)", tbl, col, spec.AllowEnclosingCalls)),
							Detail:      map[string]any{"table": tbl, "operation": "DELETE", "missing_column": col},
						}
					}
				}
			}
		}
	}
	return EvalResult{InvariantID: invID, Kind: KindSQLRLSContract, FilePath: relPath}
}

func containsSQLIdent(haystack, ident string) bool {
	re := regexp.MustCompile(`\b` + regexp.QuoteMeta(ident) + `\b`)
	return re.MatchString(haystack)
}

func evalRouteACLContract(invID string, spec RouteACLContractSpec, relPath string, content []byte) (EvalResult, error) {
	text := string(content)
	if !strings.Contains(text, spec.PathPrefix) {
		return EvalResult{InvariantID: invID, Kind: KindRouteACLContract, FilePath: relPath}, nil
	}

	lowerText := strings.ToLower(text)
	blocks := extractRouteBlocks(text, spec.PathPrefix)
	if len(blocks) == 0 {
		blocks = []string{text}
	}

	if spec.ForbidPublicAllow {
		for _, blk := range blocks {
			lb := strings.ToLower(blk)
			if strings.Contains(lb, "allow all") || strings.Contains(lb, "0.0.0.0/0") {
				return EvalResult{
					Violated:    true,
					InvariantID: invID,
					Kind:        KindRouteACLContract,
					FilePath:    relPath,
					Reason:      firstNonEmpty(spec.Message, fmt.Sprintf("route %s forbids public allow (allow all / 0.0.0.0/0)", spec.PathPrefix)),
					Detail:      map[string]any{"path_prefix": spec.PathPrefix},
				}, nil
			}
		}
	}

	for _, mw := range spec.RequireAuthMiddleware {
		found := false
		for _, blk := range blocks {
			if strings.Contains(blk, mw) {
				found = true
				break
			}
		}
		if !found {
			return EvalResult{
				Violated:    true,
				InvariantID: invID,
				Kind:        KindRouteACLContract,
				FilePath:    relPath,
				Reason:      firstNonEmpty(spec.Message, fmt.Sprintf("route %s missing required auth guard %q", spec.PathPrefix, mw)),
				Detail:      map[string]any{"path_prefix": spec.PathPrefix, "missing_middleware": mw},
			}, nil
		}
	}

	if len(spec.RequireCIDRExceptions) > 0 {
		patterns := spec.PrivateIPBlockPatterns
		if len(patterns) == 0 {
			patterns = defaultPrivateBlockPatterns
		}
		hasPrivateBlock := false
		for _, p := range patterns {
			if strings.Contains(lowerText, strings.ToLower(p)) {
				hasPrivateBlock = true
				break
			}
		}
		if hasPrivateBlock {
			presentNets := extractCIDRs(strings.Join(blocks, "\n"))
			if len(presentNets) == 0 {
				presentNets = extractCIDRs(text)
			}
			for _, req := range spec.RequireCIDRExceptions {
				_, reqNet, err := net.ParseCIDR(strings.TrimSpace(req))
				if err != nil {
					continue
				}
				covered := false
				for _, pn := range presentNets {
					if cidrContains(pn, reqNet) {
						covered = true
						break
					}
				}
				if !covered {
					return EvalResult{
						Violated:    true,
						InvariantID: invID,
						Kind:        KindRouteACLContract,
						FilePath:    relPath,
						Reason:      firstNonEmpty(spec.Message, fmt.Sprintf("route %s blocks private IPs without RFC1918 CIDR exception %s", spec.PathPrefix, req)),
						Detail:      map[string]any{"path_prefix": spec.PathPrefix, "missing_cidr": req},
					}, nil
				}
			}
		}
	}

	return EvalResult{InvariantID: invID, Kind: KindRouteACLContract, FilePath: relPath}, nil
}

func extractRouteBlocks(text, prefix string) []string {
	var blocks []string
	idx := 0
	for {
		pos := strings.Index(text[idx:], prefix)
		if pos < 0 {
			break
		}
		abs := idx + pos
		brace := strings.Index(text[abs:], "{")
		if brace < 0 {
			idx = abs + len(prefix)
			continue
		}
		start := abs + brace
		// Only treat as block belonging to this prefix if no newline+blank line separates them excessively.
		header := text[abs:start]
		if strings.Count(header, "\n") > 2 {
			idx = abs + len(prefix)
			continue
		}
		depth := 0
		end := -1
		for i := start; i < len(text); i++ {
			switch text[i] {
			case '{':
				depth++
			case '}':
				depth--
				if depth == 0 {
					end = i + 1
				}
			}
			if end != -1 {
				break
			}
		}
		if end == -1 {
			blocks = append(blocks, text[abs:])
			break
		}
		blocks = append(blocks, text[abs:end])
		idx = end
	}
	return blocks
}

func extractCIDRs(text string) []*net.IPNet {
	matches := cidrTokenRe.FindAllString(text, -1)
	out := make([]*net.IPNet, 0, len(matches))
	for _, m := range matches {
		_, ipnet, err := net.ParseCIDR(m)
		if err == nil {
			out = append(out, ipnet)
		}
	}
	return out
}

func cidrContains(outer, inner *net.IPNet) bool {
	if outer == nil || inner == nil {
		return false
	}
	oOnes, oBits := outer.Mask.Size()
	iOnes, iBits := inner.Mask.Size()
	if oBits != iBits || oOnes > iOnes {
		return false
	}
	return outer.Contains(inner.IP)
}

func evalPatternGuard(invID string, spec PatternGuardSpec, relPath string, content []byte) (EvalResult, error) {
	re, err := regexp.Compile(spec.Pattern)
	if err != nil {
		return EvalResult{}, err
	}
	mode := spec.Mode
	if mode == "" {
		mode = PolarityForbid
	}

	var ctxRe *regexp.Regexp
	if spec.ContextPattern != "" {
		ctxRe, err = regexp.Compile(spec.ContextPattern)
		if err != nil {
			return EvalResult{}, err
		}
		if spec.ContextWindowLines <= 0 && !ctxRe.Match(content) {
			return EvalResult{InvariantID: invID, Kind: KindPatternGuard, FilePath: relPath}, nil
		}
	}

	loc := re.FindIndex(content)
	if mode == PolarityForbid {
		if loc != nil {
			line := 1 + bytes.Count(content[:loc[0]], []byte("\n"))
			if ctxRe != nil && spec.ContextWindowLines > 0 {
				if !contextMatchesWindow(content, line, spec.ContextWindowLines, ctxRe) {
					return EvalResult{InvariantID: invID, Kind: KindPatternGuard, FilePath: relPath}, nil
				}
			}
			return EvalResult{
				Violated:    true,
				InvariantID: invID,
				Kind:        KindPatternGuard,
				FilePath:    relPath,
				Line:        line,
				Reason:      firstNonEmpty(spec.Message, fmt.Sprintf("forbidden pattern %q matched", spec.Pattern)),
				Detail:      map[string]any{"pattern": spec.Pattern, "match": string(content[loc[0]:loc[1]])},
			}, nil
		}
		return EvalResult{InvariantID: invID, Kind: KindPatternGuard, FilePath: relPath}, nil
	}

	// PolarityRequire: must match.
	if loc == nil {
		return EvalResult{
			Violated:    true,
			InvariantID: invID,
			Kind:        KindPatternGuard,
			FilePath:    relPath,
			Reason:      firstNonEmpty(spec.Message, fmt.Sprintf("required pattern %q not found", spec.Pattern)),
			Detail:      map[string]any{"pattern": spec.Pattern},
		}, nil
	}
	return EvalResult{InvariantID: invID, Kind: KindPatternGuard, FilePath: relPath}, nil
}

func contextMatchesWindow(content []byte, matchLine, window int, ctxRe *regexp.Regexp) bool {
	lines := strings.Split(string(content), "\n")
	start := matchLine - 1 - window
	if start < 0 {
		start = 0
	}
	end := matchLine + window
	if end > len(lines) {
		end = len(lines)
	}
	snippet := strings.Join(lines[start:end], "\n")
	return ctxRe.MatchString(snippet)
}

// MatchGlob reports whether relPath matches a glob pattern supporting **, *, and ?.
func MatchGlob(pattern, relPath string) bool {
	pat := strings.TrimPrefix(path.Clean(strings.ReplaceAll(strings.TrimSpace(pattern), "\\", "/")), "./")
	p := strings.TrimPrefix(path.Clean(strings.ReplaceAll(strings.TrimSpace(relPath), "\\", "/")), "./")
	if pat == "" || pat == "**" {
		return true
	}
	re := globToRegexp(pat)
	return re.MatchString(p)
}

// MatchesTarget checks TargetGlobs (must match at least one if non-empty) and ExcludeGlobs.
func MatchesTarget(inv model.InvariantRecord, relPath string) bool {
	for _, ex := range inv.ExcludeGlobs {
		if MatchGlob(ex, relPath) {
			return false
		}
	}
	if len(inv.TargetGlobs) == 0 {
		return true
	}
	for _, tg := range inv.TargetGlobs {
		if MatchGlob(tg, relPath) {
			return true
		}
	}
	return false
}

func globToRegexp(glob string) *regexp.Regexp {
	var b strings.Builder
	b.WriteString("^")
	for i := 0; i < len(glob); i++ {
		c := glob[i]
		if c == '*' {
			if i+1 < len(glob) && glob[i+1] == '*' {
				i++
				if i+1 < len(glob) && glob[i+1] == '/' {
					i++
					b.WriteString("(?:.*/)?")
				} else {
					b.WriteString(".*")
				}
			} else {
				b.WriteString("[^/]*")
			}
			continue
		}
		if c == '?' {
			b.WriteString("[^/]")
			continue
		}
		b.WriteString(regexp.QuoteMeta(string(c)))
	}
	b.WriteString("$")
	return regexp.MustCompile(b.String())
}

func toSet(in []string) map[string]struct{} {
	out := make(map[string]struct{}, len(in))
	for _, v := range in {
		out[v] = struct{}{}
	}
	return out
}

func copyStringMap(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func isSafeGoPackage(pkg string) bool {
	if !safePackageRe.MatchString(pkg) || strings.HasPrefix(pkg, "/") {
		return false
	}
	trimmed := strings.TrimSuffix(pkg, "/...")
	if trimmed == "..." {
		return true
	}
	if strings.Contains(trimmed, "..") {
		return false
	}
	for _, seg := range strings.Split(trimmed, "/") {
		if seg == ".." {
			return false
		}
	}
	return true
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}
