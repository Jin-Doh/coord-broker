package crypto

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
)

// KeyPair wraps an Ed25519 key pair for either operator_ed25519 or node_ed25519.
type KeyPair struct {
	Public  ed25519.PublicKey
	Private ed25519.PrivateKey
}

// GenerateKeyPair creates a fresh ephemeral Ed25519 key pair in memory.
func GenerateKeyPair() (KeyPair, error) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return KeyPair{}, fmt.Errorf("generate ed25519 keypair: %w", err)
	}
	return KeyPair{Public: pub, Private: priv}, nil
}

// ParsePrivateKeyBase64 parses a standard base64-encoded 64-byte Ed25519 private key or 32-byte seed.
func ParsePrivateKeyBase64(raw string) (KeyPair, error) {
	b, err := base64.StdEncoding.DecodeString(strings.TrimSpace(raw))
	if err != nil {
		return KeyPair{}, fmt.Errorf("decode ed25519 private key: %w", err)
	}
	switch len(b) {
	case ed25519.SeedSize:
		priv := ed25519.NewKeyFromSeed(b)
		return KeyPair{Public: priv.Public().(ed25519.PublicKey), Private: priv}, nil
	case ed25519.PrivateKeySize:
		priv := ed25519.PrivateKey(b)
		return KeyPair{Public: priv.Public().(ed25519.PublicKey), Private: priv}, nil
	default:
		return KeyPair{}, fmt.Errorf("invalid ed25519 private key length %d", len(b))
	}
}

// ParsePublicKeyBase64 parses a standard base64-encoded 32-byte Ed25519 public key.
func ParsePublicKeyBase64(raw string) (ed25519.PublicKey, error) {
	b, err := base64.StdEncoding.DecodeString(strings.TrimSpace(raw))
	if err != nil {
		return nil, fmt.Errorf("decode ed25519 public key: %w", err)
	}
	if len(b) != ed25519.PublicKeySize {
		return nil, fmt.Errorf("invalid ed25519 public key length %d", len(b))
	}
	return ed25519.PublicKey(b), nil
}

// PublicBase64 encodes a public key as standard base64.
func PublicBase64(pub ed25519.PublicKey) string {
	return base64.StdEncoding.EncodeToString(pub)
}

// CanonicalJSON marshals v deterministically (Go's encoding/json sorts map keys).
func CanonicalJSON(v any) ([]byte, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("canonical json marshal: %w", err)
	}
	return b, nil
}

// CanonicalSHA256 returns the lowercase hex SHA-256 digest of CanonicalJSON(v).
func CanonicalSHA256(v any) (string, error) {
	b, err := CanonicalJSON(v)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}

// SHA256Hex returns the lowercase hex SHA-256 digest of data.
func SHA256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// SignBytes signs payload with priv and returns a base64 Ed25519 signature.
func SignBytes(priv ed25519.PrivateKey, payload []byte) (string, error) {
	if len(priv) != ed25519.PrivateKeySize {
		return "", errors.New("invalid ed25519 private key")
	}
	sig := ed25519.Sign(priv, payload)
	return base64.StdEncoding.EncodeToString(sig), nil
}

// SignCanonical signs CanonicalJSON(v) with priv and returns a base64 Ed25519 signature.
func SignCanonical(priv ed25519.PrivateKey, v any) (string, error) {
	b, err := CanonicalJSON(v)
	if err != nil {
		return "", err
	}
	return SignBytes(priv, b)
}

// VerifyBytes checks a base64 Ed25519 signature over payload.
func VerifyBytes(pub ed25519.PublicKey, payload []byte, sigB64 string) bool {
	if len(pub) != ed25519.PublicKeySize {
		return false
	}
	sig, err := base64.StdEncoding.DecodeString(strings.TrimSpace(sigB64))
	if err != nil || len(sig) != ed25519.SignatureSize {
		return false
	}
	return ed25519.Verify(pub, payload, sig)
}

// VerifyCanonical checks a base64 Ed25519 signature over CanonicalJSON(v).
func VerifyCanonical(pub ed25519.PublicKey, v any, sigB64 string) bool {
	b, err := CanonicalJSON(v)
	if err != nil {
		return false
	}
	return VerifyBytes(pub, b, sigB64)
}

// RandomHex returns n random bytes encoded as lowercase hex.
func RandomHex(n int) (string, error) {
	if n <= 0 {
		n = 16
	}
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("random bytes: %w", err)
	}
	return hex.EncodeToString(buf), nil
}

type secretPattern struct {
	re   *regexp.Regexp
	repl string
}

var secretPatterns = []secretPattern{
	{regexp.MustCompile(`(?i)(authorization\s*:\s*bearer\s+)[A-Za-z0-9._\-+/=]+`), "${1}[REDACTED]"},
	{regexp.MustCompile(`(?i)(x-antigravity-csrf-token["']?\s*[:=]\s*["']?)[A-Za-z0-9._\-+/=]+`), "${1}[REDACTED]"},
	{regexp.MustCompile(`(?i)(bao_token["']?\s*[:=]\s*["']?)[A-Za-z0-9._\-]{12,}`), "${1}[REDACTED]"},
	{regexp.MustCompile(`(?i)(glpat-[A-Za-z0-9_\-]{12,})`), "[REDACTED:TOKEN]"},
	{regexp.MustCompile(`(?i)(sk-[A-Za-z0-9_\-]{16,})`), "[REDACTED:TOKEN]"},
	{regexp.MustCompile(`(?i)(AIza[0-9A-Za-z_\-]{20,})`), "[REDACTED:TOKEN]"},
	{regexp.MustCompile(`(?i)(ghp_[A-Za-z0-9]{20,})`), "[REDACTED:TOKEN]"},
	{regexp.MustCompile(`AKIA[0-9A-Z]{16}`), "[REDACTED:TOKEN]"},
	{regexp.MustCompile(`hvs\.[A-Za-z0-9_\-]{20,}`), "[REDACTED:TOKEN]"},
	{regexp.MustCompile(`github_pat_[A-Za-z0-9_]{30,}`), "[REDACTED:TOKEN]"},
	{regexp.MustCompile(`(?i)xox[baprs]-[A-Za-z0-9\-]{16,}`), "[REDACTED:TOKEN]"},
	{regexp.MustCompile(`(?i)(password|secret|api_?key|csrf_?token|access_?token|private_?key)(["']?\s*[:=]\s*["']?)[^\s"',;]{6,}`), "${1}[REDACTED]"},
	{regexp.MustCompile(`-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----`), "[REDACTED:PRIVATE_KEY]"},
	{regexp.MustCompile(`-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----`), "[REDACTED:PRIVATE_KEY]"},
}

// RedactSecrets masks common bearer tokens, API keys, CSRF tokens, and PEM blocks.
func RedactSecrets(in []byte) []byte {
	s := string(in)
	for _, p := range secretPatterns {
		s = p.re.ReplaceAllString(s, p.repl)
	}
	return []byte(s)
}

// RedactString is a convenience wrapper around RedactSecrets.
func RedactString(s string) string {
	return string(RedactSecrets([]byte(s)))
}
