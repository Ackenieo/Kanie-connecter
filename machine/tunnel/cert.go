package tunnel

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"math/big"
	"os"
	"path/filepath"
	"time"
)

const alpnProto = "mesh-p2p/1"

// EphemeralCert holds this daemon's Ed25519 self-signed TLS 1.3 certificate and
// its lowercase hex SHA-256 fingerprint for mutual pinning.
type EphemeralCert struct {
	TLSCert     tls.Certificate
	Fingerprint string
}

// PrivateKey returns the underlying Ed25519 private key if present.
func (e EphemeralCert) PrivateKey() ed25519.PrivateKey {
	if priv, ok := e.TLSCert.PrivateKey.(ed25519.PrivateKey); ok {
		return priv
	}
	return nil
}

// PublicKey returns the underlying Ed25519 public key if present.
func (e EphemeralCert) PublicKey() ed25519.PublicKey {
	if priv := e.PrivateKey(); len(priv) == ed25519.PrivateKeySize {
		return priv.Public().(ed25519.PublicKey)
	}
	if len(e.TLSCert.Certificate) > 0 {
		if pub, err := ExtractCertEd25519PubKey(e.TLSCert.Certificate[0]); err == nil {
			return pub
		}
	}
	return nil
}

// ExtractCertEd25519PubKey extracts the Ed25519 public key from a DER X.509 certificate.
func ExtractCertEd25519PubKey(rawCert []byte) (ed25519.PublicKey, error) {
	parsed, err := x509.ParseCertificate(rawCert)
	if err != nil {
		return nil, err
	}
	pub, ok := parsed.PublicKey.(ed25519.PublicKey)
	if !ok {
		return nil, errors.New("peer certificate does not use ed25519")
	}
	return pub, nil
}

// GenerateEphemeralCert generates an Ed25519 self-signed certificate.
func GenerateEphemeralCert() (EphemeralCert, error) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return EphemeralCert{}, err
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return EphemeralCert{}, err
	}
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: "mesh-peer"},
		NotBefore:    time.Now().Add(-1 * time.Hour),
		NotAfter:     time.Now().Add(365 * 24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, priv)
	if err != nil {
		return EphemeralCert{}, err
	}
	sum := sha256.Sum256(der)
	fp := hex.EncodeToString(sum[:])
	tlsCert := tls.Certificate{
		Certificate: [][]byte{der},
		PrivateKey:  priv,
	}
	return EphemeralCert{
		TLSCert:     tlsCert,
		Fingerprint: fp,
	}, nil
}

// LoadOrCreateCert loads a persisted Ed25519 TLS identity from path (0600), or
// generates and atomically saves one so offline peers.json pins survive restarts.
// Empty path generates an in-memory ephemeral identity.
func LoadOrCreateCert(path string) (EphemeralCert, error) {
	if path == "" {
		return GenerateEphemeralCert()
	}
	if raw, err := os.ReadFile(path); err == nil {
		var certDER, keyDER []byte
		rest := raw
		for {
			var block *pem.Block
			block, rest = pem.Decode(rest)
			if block == nil {
				break
			}
			switch block.Type {
			case "CERTIFICATE":
				certDER = block.Bytes
			case "PRIVATE KEY":
				keyDER = block.Bytes
			}
		}
		if len(certDER) > 0 && len(keyDER) > 0 {
			if priv, err := x509.ParsePKCS8PrivateKey(keyDER); err == nil {
				return EphemeralCert{
					TLSCert: tls.Certificate{
						Certificate: [][]byte{certDER},
						PrivateKey:  priv,
					},
					Fingerprint: certSHA256(certDER),
				}, nil
			}
		}
	}
	ec, err := GenerateEphemeralCert()
	if err != nil {
		return EphemeralCert{}, err
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(ec.TLSCert.PrivateKey)
	if err != nil {
		return EphemeralCert{}, err
	}
	var out []byte
	out = append(out, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ec.TLSCert.Certificate[0]})...)
	out = append(out, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})...)
	dir := filepath.Dir(path)
	if dir != "" && dir != "." {
		_ = os.MkdirAll(dir, 0o700)
	}
	tmp, err := os.CreateTemp(dir, ".p2p-id-*.tmp")
	if err == nil {
		tmpName := tmp.Name()
		_, wErr := tmp.Write(out)
		cErr := tmp.Close()
		if wErr == nil && cErr == nil {
			_ = os.Chmod(tmpName, 0o600)
			if os.Rename(tmpName, path) != nil {
				_ = os.Remove(tmpName)
			}
		} else {
			_ = os.Remove(tmpName)
		}
	}
	return ec, nil
}

// BuildClientTLSConfig enforces strict server cert SHA-256 pinning (no SkipServerVerification).
func BuildClientTLSConfig(local EphemeralCert, expectedPeerFP string) *tls.Config {
	return &tls.Config{
		Certificates:       []tls.Certificate{local.TLSCert},
		NextProtos:         []string{alpnProto},
		ServerName:         "mesh-peer",
		MinVersion:         tls.VersionTLS13,
		InsecureSkipVerify: true, // Bypass CA chain only; VerifyPeerCertificate enforces exact SHA-256 pin.
		VerifyPeerCertificate: func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
			return verifyPinnedCert(rawCerts, expectedPeerFP)
		},
	}
}

// BuildServerTLSConfig requires a client certificate and enforces exact SHA-256 pinning
// when allowedPeerFP is provided, or delegates dynamic lookup via verifyFn.
func BuildServerTLSConfig(local EphemeralCert, allowed func(fp string) bool) *tls.Config {
	return &tls.Config{
		Certificates: []tls.Certificate{local.TLSCert},
		NextProtos:   []string{alpnProto},
		ClientAuth:   tls.RequireAnyClientCert,
		MinVersion:   tls.VersionTLS13,
		VerifyPeerCertificate: func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
			if len(rawCerts) == 0 {
				return errors.New("missing peer certificate")
			}
			fp := certSHA256(rawCerts[0])
			if allowed != nil && !allowed(fp) {
				return errors.New("peer certificate fingerprint rejected")
			}
			return nil
		},
	}
}

func verifyPinnedCert(rawCerts [][]byte, expectedFP string) error {
	if expectedFP == "" {
		return errors.New("expected peer certificate fingerprint required")
	}
	if len(rawCerts) == 0 {
		return errors.New("missing peer certificate")
	}
	got := certSHA256(rawCerts[0])
	if subtle.ConstantTimeCompare([]byte(got), []byte(expectedFP)) != 1 {
		return errors.New("peer certificate fingerprint mismatch")
	}
	return nil
}

func certSHA256(der []byte) string {
	sum := sha256.Sum256(der)
	return hex.EncodeToString(sum[:])
}
