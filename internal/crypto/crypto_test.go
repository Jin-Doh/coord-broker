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
	raw := "Authorization: Bearer supersecretvalue123 glpat-1234567890abcdef api_key=my_secret_key_999"
	out := RedactString(raw)
	if strings.Contains(out, "supersecretvalue123") || strings.Contains(out, "glpat-1234567890abcdef") || strings.Contains(out, "my_secret_key_999") {
		t.Fatalf("secret leaked in redacted output: %s", out)
	}
}
