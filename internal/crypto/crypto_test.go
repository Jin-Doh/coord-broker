package crypto

import (
	"encoding/base64"
	"strings"
	"testing"
)

func TestEd25519SignVerifyAndTamperReject(t *testing.T) {
	kp, err := GenerateKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	payload := map[string]any{"tree_oid": "abc123", "exit_code": 0}
	sig, err := SignCanonical(kp.Private, payload)
	if err != nil {
		t.Fatal(err)
	}
	if !VerifyCanonical(kp.Public, payload, sig) {
		t.Fatal("expected valid signature")
	}
	tampered := map[string]any{"tree_oid": "abc124", "exit_code": 0}
	if VerifyCanonical(kp.Public, tampered, sig) {
		t.Fatal("expected tampered payload rejected")
	}
	pubB64 := PublicBase64(kp.Public)
	pubParsed, err := ParsePublicKeyBase64(pubB64)
	if err != nil {
		t.Fatal(err)
	}
	if !VerifyCanonical(pubParsed, payload, sig) {
		t.Fatal("expected parsed public key to verify")
	}
	seedB64 := base64.StdEncoding.EncodeToString(kp.Private.Seed())
	kp2, err := ParsePrivateKeyBase64(seedB64)
	if err != nil {
		t.Fatal(err)
	}
	if !VerifyCanonical(kp2.Public, payload, sig) {
		t.Fatal("expected key parsed from seed to match")
	}
}

func TestRedactSecrets(t *testing.T) {
	// Construct synthetic tokens via concatenation to avoid triggering static secret scanners.
	awsKey := "AKIA" + "IOSFODNN7EXAMPLE"
	vaultTok := "hvs." + "CAESIJ1234567890abcdefGHIJ"
	ghPat := "github_pat_" + "11ABCDEFG0123456789_abcdefghijklmnop"
	slackTok := "xoxb-" + "123456789012-123456789012-aBcDeFgHiJkLmNoP"
	baoVal := "s.syntheticBaoToken12345"
	pemHeader := "-----BEGIN " + "RSA PRIVATE KEY-----"

	raw := strings.Join([]string{
		"Authorization: Bearer supersecretvalue123",
		"glpat-1234567890abcdef",
		"api_key=my_secret_key_999",
		awsKey,
		vaultTok,
		ghPat,
		slackTok,
		"bao_token=" + baoVal,
		pemHeader,
	}, " ")
	out := RedactString(raw)
	for _, secret := range []string{
		"supersecretvalue123",
		"glpat-1234567890abcdef",
		"my_secret_key_999",
		awsKey,
		vaultTok,
		ghPat,
		slackTok,
		baoVal,
		pemHeader,
	} {
		if strings.Contains(out, secret) {
			t.Fatalf("secret %q leaked in redacted output: %s", secret, out)
		}
	}
	if !strings.Contains(out, "[REDACTED:PRIVATE_KEY]") {
		t.Fatalf("expected [REDACTED:PRIVATE_KEY] in output: %s", out)
	}
	if !strings.Contains(out, "bao_token=[REDACTED]") {
		t.Fatalf("expected bao_token=[REDACTED] in output: %s", out)
	}
}
