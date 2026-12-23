package mvcc

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"path"
	"regexp"
	"strings"
)

// ErrUntrustedGeneratorMutation is returned when a diff mutates protected generator
// definitions/build inputs or adds/modifies //go:generate directives.
var ErrUntrustedGeneratorMutation = errors.New("ERR_UNTRUSTED_GENERATOR_MUTATION")

// DefaultImmutablePaths are always protected against untrusted generator mutations.
var DefaultImmutablePaths = []string{
	"Makefile",
	"scripts/gen*",
	"tools/gen/**",
	"go.mod",
	"go.sum",
	"package.json",
	"pnpm-lock.yaml",
}

// GeneratorConfig configures generated output globs and immutable generator paths.
type GeneratorConfig struct {
	GeneratedGlobs []string `json:"generated_globs,omitempty"`
	ImmutablePaths []string `json:"immutable_paths,omitempty"`
}

// IsGeneratedOutput reports whether relPath matches any configured generated-output glob.
func IsGeneratedOutput(relPath string, cfg GeneratorConfig) bool {
	rel := NormalizeRelPath(relPath)
	if rel == "" {
		return false
	}
	for _, g := range cfg.GeneratedGlobs {
		if MatchGlob(g, rel) {
			return true
		}
	}
	return false
}

// CheckGeneratorMutation inspects changed paths and diff content for immutable generator
// path mutations or new/modified //go:generate directives.
func CheckGeneratorMutation(diffPaths []string, diffContent []byte, cfg GeneratorConfig) error {
	immutable := make([]string, 0, len(DefaultImmutablePaths)+len(cfg.ImmutablePaths))
	immutable = append(immutable, DefaultImmutablePaths...)
	immutable = append(immutable, cfg.ImmutablePaths...)

	for _, p := range diffPaths {
		rel := NormalizeRelPath(p)
		if rel == "" {
			continue
		}
		for _, pat := range immutable {
			if MatchGlob(pat, rel) {
				return fmt.Errorf("%w: immutable path %q matched rule %q", ErrUntrustedGeneratorMutation, rel, pat)
			}
		}
	}

	if len(diffContent) > 0 {
		if err := checkGoGenerateDiff(diffContent); err != nil {
			return err
		}
	}
	return nil
}

var goGenerateRe = regexp.MustCompile(`//\s*go:generate\b`)

func checkGoGenerateDiff(content []byte) error {
	hasDiffHeader := bytes.Contains(content, []byte("\n@@ ")) || bytes.HasPrefix(content, []byte("diff --git "))
	sc := bufio.NewScanner(bytes.NewReader(content))
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	lineNo := 0
	for sc.Scan() {
		lineNo++
		line := sc.Text()
		if hasDiffHeader {
			if strings.HasPrefix(line, "+++") || strings.HasPrefix(line, "---") {
				continue
			}
			if (strings.HasPrefix(line, "+") || strings.HasPrefix(line, "-")) && goGenerateRe.MatchString(line[1:]) {
				return fmt.Errorf("%w: //go:generate directive mutated at diff line %d", ErrUntrustedGeneratorMutation, lineNo)
			}
			continue
		}
		if goGenerateRe.MatchString(line) {
			return fmt.Errorf("%w: //go:generate directive found at line %d", ErrUntrustedGeneratorMutation, lineNo)
		}
	}
	return sc.Err()
}

// MatchGlob matches a slash-separated relative path against a glob pattern supporting *, ?, and **.
func MatchGlob(pattern, relPath string) bool {
	pat := NormalizeRelPath(pattern)
	rel := NormalizeRelPath(relPath)
	if pat == "" || rel == "" {
		return false
	}
	re, err := globToRegexp(pat)
	if err != nil {
		ok, _ := path.Match(pat, rel)
		return ok
	}
	return re.MatchString(rel)
}

func globToRegexp(pattern string) (*regexp.Regexp, error) {
	var b strings.Builder
	b.WriteByte('^')
	n := len(pattern)
	for i := 0; i < n; i++ {
		c := pattern[i]
		switch c {
		case '*':
			if i+1 < n && pattern[i+1] == '*' {
				i++
				if i+1 < n && pattern[i+1] == '/' {
					i++
					b.WriteString("(?:.*/)?")
				} else {
					b.WriteString(".*")
				}
			} else {
				b.WriteString("[^/]*")
			}
		case '?':
			b.WriteString("[^/]")
		default:
			b.WriteString(regexp.QuoteMeta(string(c)))
		}
	}
	b.WriteByte('$')
	return regexp.Compile(b.String())
}
