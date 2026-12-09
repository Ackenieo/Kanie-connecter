package contracts

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/pem"
	"strings"
	"time"
)

const (
	// BootKeyChallengePrefix is the fixed plaintext prefix encrypted by the
	// server's ephemeral startup public key and decrypted by registering or
	// connecting machines with the startup private key file.
	BootKeyChallengePrefix = "Katieo"

	// HeaderMachineKeyID carries the machine's latest local boot key ID on
	// WebSocket connect so meshd can detect stale keys on previously connected machines.
	HeaderMachineKeyID = "X-Mesh-Key-ID"

	// HeaderAuthMode signals the WebSocket handshake authentication mode in the
	// HTTP 101 upgrade response.
	HeaderAuthMode  = "X-Mesh-Auth"
	AuthModeBootKey = "boot-key"

	bootKeyBits = 2048
)

// BootKeyChallenge is an ephemeral RSA-OAEP challenge issued by meshd.
type BootKeyChallenge struct {
	ChallengeID string `json:"challenge_id"`
	KeyID       string `json:"key_id"`
	Ciphertext  string `json:"ciphertext"`
}

// BootKeyBundle carries the current startup private key file distributed to
// IM chats and previously connected machines.
type BootKeyBundle struct {
	KeyID         string `json:"key_id"`
	PrivateKeyPEM string `json:"private_key_pem"`
}

// BootKeyService manages ephemeral per-startup RSA keypairs, challenge
// issuance/verification, and key distribution eligibility.
type BootKeyService interface {
	KeyID() string
	PrivateKeyPEM() string
	IssueChallenge() (BootKeyChallenge, error)
	VerifyChallenge(challengeID, plaintext string) error
	ShouldPushKey(ctx context.Context, machineID MachineID, clientKeyID string) (bool, error)
	MarkConnected(ctx context.Context, machineID MachineID) error
}

// MachineConnectionTracker is an optional Directory extension for tracking
// whether a machine has previously completed key-verified connection.
type MachineConnectionTracker interface {
	WasMachineConnected(ctx context.Context, id MachineID) (bool, error)
	MarkMachineConnected(ctx context.Context, id MachineID, at time.Time) error
}

// BootKeyPolicy controls whether a user's bound IM chat receives ephemeral
// server startup key files.
type BootKeyPolicy string

const (
	// BootKeyPolicyAuto delivers startup keys only when the user owns at least
	// one non-revoked machine that previously connected with a boot key file.
	BootKeyPolicyAuto BootKeyPolicy = "auto"
	// BootKeyPolicyAllow explicitly grants IM startup key delivery to the user.
	BootKeyPolicyAllow BootKeyPolicy = "allow"
	// BootKeyPolicyDeny explicitly blocks IM startup key delivery to the user.
	BootKeyPolicyDeny BootKeyPolicy = "deny"
)

// ValidBootKeyPolicy reports whether p is a valid BootKeyPolicy value.
func ValidBootKeyPolicy(p BootKeyPolicy) bool {
	return p == BootKeyPolicyAuto || p == BootKeyPolicyAllow || p == BootKeyPolicyDeny
}

// BootKeyRecipient describes a user's server-side boot key delivery state.
type BootKeyRecipient struct {
	UserID              UserID        `json:"user_id"`
	Name                string        `json:"name"`
	Role                Role          `json:"role"`
	Disabled            bool          `json:"disabled"`
	IMBound             bool          `json:"im_bound"`
	HasConnectedMachine bool          `json:"has_connected_machine"`
	Policy              BootKeyPolicy `json:"policy"`
	Eligible            bool          `json:"eligible"`
}

// IMChatStore is an optional Directory extension for managing IM chat targets
// and per-user startup key delivery eligibility.
type IMChatStore interface {
	EligibleBootKeyIMChats(ctx context.Context) ([]IMChat, error)
	CanReceiveBootKey(ctx context.Context, uid UserID) (bool, error)
	SetUserBootKeyPolicy(ctx context.Context, uid UserID, policy BootKeyPolicy) error
	ListBootKeyRecipients(ctx context.Context) ([]BootKeyRecipient, error)
	RecordIMChat(ctx context.Context, who IMIdentity, chat IMChat) error
}

// BootKeyPair holds an ephemeral RSA keypair created on each meshd startup.
type BootKeyPair struct {
	KeyID      string
	PublicKey  *rsa.PublicKey
	PrivateKey *rsa.PrivateKey
	PublicPEM  string
	PrivatePEM string
}

// GenerateBootKeyPair creates a fresh RSA-2048 keypair for a server boot.
func GenerateBootKeyPair() (*BootKeyPair, error) {
	priv, err := rsa.GenerateKey(rand.Reader, bootKeyBits)
	if err != nil {
		return nil, Errorf(CodeInternal, "generate boot rsa keypair: %v", err)
	}
	pubDER, err := x509.MarshalPKIXPublicKey(&priv.PublicKey)
	if err != nil {
		return nil, Errorf(CodeInternal, "marshal boot public key: %v", err)
	}
	privDER, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		return nil, Errorf(CodeInternal, "marshal boot private key: %v", err)
	}
	keyID := keyIDFromPubDER(pubDER)
	pubPEM := pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: pubDER})
	privPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: privDER})
	return &BootKeyPair{
		KeyID:      keyID,
		PublicKey:  &priv.PublicKey,
		PrivateKey: priv,
		PublicPEM:  string(pubPEM),
		PrivatePEM: string(privPEM),
	}, nil
}

// EncryptChallenge encrypts BootKeyChallengePrefix (plus an optional per-handshake
// nonce to prevent replay/forgery) using the startup public key.
func (p *BootKeyPair) EncryptChallenge(nonce string) (ciphertextBase64, expectedPlaintext string, err error) {
	if p == nil || p.PublicKey == nil {
		return "", "", Errorf(CodeInternal, "boot public key not initialized")
	}
	plain := BootKeyChallengePrefix
	if nonce != "" {
		plain = BootKeyChallengePrefix + ":" + nonce
	}
	ct, err := rsa.EncryptOAEP(sha256.New(), rand.Reader, p.PublicKey, []byte(plain), nil)
	if err != nil {
		return "", "", Errorf(CodeInternal, "encrypt boot challenge: %v", err)
	}
	return base64.StdEncoding.EncodeToString(ct), plain, nil
}

// VerifyBootChallengePlaintext verifies the decrypted plaintext in constant time.
func VerifyBootChallengePlaintext(expected, actual string) bool {
	if expected == "" || !strings.HasPrefix(actual, BootKeyChallengePrefix) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(expected), []byte(actual)) == 1
}

// ParseBootPrivateKeyPEM parses a PKCS#8 (or PKCS#1) RSA private key PEM and
// returns the private key along with its deterministic KeyID.
func ParseBootPrivateKeyPEM(raw []byte) (*rsa.PrivateKey, string, error) {
	block, _ := pem.Decode(raw)
	if block == nil {
		return nil, "", Errorf(CodeUnauthenticated, "invalid boot key pem")
	}
	var priv *rsa.PrivateKey
	if k, err := x509.ParsePKCS8PrivateKey(block.Bytes); err == nil {
		rk, ok := k.(*rsa.PrivateKey)
		if !ok {
			return nil, "", Errorf(CodeUnauthenticated, "boot key is not RSA")
		}
		priv = rk
	} else if rk, err1 := x509.ParsePKCS1PrivateKey(block.Bytes); err1 == nil {
		priv = rk
	} else {
		return nil, "", Errorf(CodeUnauthenticated, "parse boot private key failed")
	}
	pubDER, err := x509.MarshalPKIXPublicKey(&priv.PublicKey)
	if err != nil {
		return nil, "", Errorf(CodeInternal, "derive boot key id failed")
	}
	return priv, keyIDFromPubDER(pubDER), nil
}

// DecryptBootChallenge decrypts a server challenge with the machine's startup
// private key and verifies the "Katieo" prefix.
func DecryptBootChallenge(priv *rsa.PrivateKey, ciphertextBase64 string) (string, error) {
	if priv == nil {
		return "", Errorf(CodeUnauthenticated, "boot private key required")
	}
	ct, err := base64.StdEncoding.DecodeString(strings.TrimSpace(ciphertextBase64))
	if err != nil {
		return "", Errorf(CodeInvalidArgument, "invalid challenge ciphertext encoding")
	}
	plain, err := rsa.DecryptOAEP(sha256.New(), rand.Reader, priv, ct, nil)
	if err != nil {
		return "", Errorf(CodeUnauthenticated, "boot key decryption failed")
	}
	text := string(plain)
	if !strings.HasPrefix(text, BootKeyChallengePrefix) {
		return "", Errorf(CodeUnauthenticated, "unexpected challenge payload")
	}
	return text, nil
}

func keyIDFromPubDER(pubDER []byte) string {
	sum := sha256.Sum256(pubDER)
	return "key_" + hex.EncodeToString(sum[:6])
}
