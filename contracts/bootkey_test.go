package contracts

import (
	"strings"
	"testing"
)

func TestBootKeyPairEncryptDecryptAndUniqueness(t *testing.T) {
	k1, err := GenerateBootKeyPair()
	if err != nil {
		t.Fatalf("GenerateBootKeyPair 1: %v", err)
	}
	k2, err := GenerateBootKeyPair()
	if err != nil {
		t.Fatalf("GenerateBootKeyPair 2: %v", err)
	}
	if k1.KeyID == "" || k2.KeyID == "" || k1.KeyID == k2.KeyID {
		t.Fatalf("expected unique boot key IDs per startup, got %q and %q", k1.KeyID, k2.KeyID)
	}

	ct, expected, err := k1.EncryptChallenge("abc123")
	if err != nil {
		t.Fatalf("EncryptChallenge: %v", err)
	}
	if !strings.HasPrefix(expected, BootKeyChallengePrefix+":") {
		t.Fatalf("expected prefix %q, got %q", BootKeyChallengePrefix, expected)
	}

	priv1, parsedID, err := ParseBootPrivateKeyPEM([]byte(k1.PrivatePEM))
	if err != nil {
		t.Fatalf("ParseBootPrivateKeyPEM: %v", err)
	}
	if parsedID != k1.KeyID {
		t.Fatalf("parsed key id = %q, want %q", parsedID, k1.KeyID)
	}

	plain, err := DecryptBootChallenge(priv1, ct)
	if err != nil {
		t.Fatalf("DecryptBootChallenge: %v", err)
	}
	if !VerifyBootChallengePlaintext(expected, plain) {
		t.Fatalf("VerifyBootChallengePlaintext failed: got %q want %q", plain, expected)
	}

	// Wrong key from another startup must fail decryption.
	if _, err := DecryptBootChallenge(k2.PrivateKey, ct); !IsCode(err, CodeUnauthenticated) {
		t.Fatalf("expected CodeUnauthenticated for wrong key, got %v", err)
	}
	if VerifyBootChallengePlaintext(expected, BootKeyChallengePrefix+":wrong") {
		t.Fatal("expected mismatching nonce to fail verification")
	}
}
