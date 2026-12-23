package train

import (
	"regexp"
	"strings"

	"github.com/Jin-Doh/coord-broker/internal/crypto"
	"github.com/Jin-Doh/coord-broker/internal/model"
)

var infraTransientPatterns = []*regexp.Regexp{
	regexp.MustCompile(`(?i)\b(429|too many requests|rate limit)\b`),
	regexp.MustCompile(`(?i)\b(500|502|503|504)\s+(internal server error|bad gateway|service unavailable|gateway timeout)?`),
	regexp.MustCompile(`(?i)\b(runner\s+(lost|system failure|unavailable|disconnected)|no runners? available)\b`),
	regexp.MustCompile(`(?i)\b(oom[- ]?kill(ed)?|out of memory|cannot allocate memory|sigkill)\b`),
	regexp.MustCompile(`(?i)\b(connection reset by peer|broken pipe|eof|i/o timeout|dial tcp .* timeout|tls handshake timeout)\b`),
	regexp.MustCompile(`(?i)\b(context deadline exceeded|job timeout|timed out waiting for runner)\b`),
}

// ClassifyFailure separates infra transients (429/5xx/runner/OOM/timeout) from code regressions.
func ClassifyFailure(exitCode, httpStatus int, stderr string) model.FailureClass {
	if httpStatus == 429 || (httpStatus >= 500 && httpStatus <= 599) {
		return model.FailureInfraTransient
	}
	// Exit code 137 typically indicates SIGKILL / OOM killer in containers.
	if exitCode == 137 {
		return model.FailureInfraTransient
	}
	for _, re := range infraTransientPatterns {
		if re.MatchString(stderr) {
			return model.FailureInfraTransient
		}
	}
	return model.FailureCodeRegression
}

var (
	reTimestamp = regexp.MustCompile(`\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?Z?`)
	reHexAddr   = regexp.MustCompile(`0x[0-9a-fA-F]{4,}`)
	reDuration  = regexp.MustCompile(`\b\d+(?:\.\d+)?(?:ms|µs|ns|s)\b`)
	reLineNum   = regexp.MustCompile(`:\d+:\d+`)
	reSpaces    = regexp.MustCompile(`\s+`)
)

// ComputeFailSig returns a stable normalized SHA-256 fingerprint for a failure trace.
func ComputeFailSig(stderr string) string {
	s := strings.TrimSpace(stderr)
	if s == "" {
		return ""
	}
	s = reTimestamp.ReplaceAllString(s, "<TS>")
	s = reHexAddr.ReplaceAllString(s, "<HEX>")
	s = reDuration.ReplaceAllString(s, "<DUR>")
	s = reLineNum.ReplaceAllString(s, ":<L>:<C>")
	s = reSpaces.ReplaceAllString(s, " ")
	s = strings.ToLower(s)
	return crypto.SHA256Hex([]byte(s))
}
