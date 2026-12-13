package daemon

import (
	"crypto/rsa"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

// DefaultKeyFileName is the local filename inside WorkDir that always holds
// the machine's latest server startup private key.
const DefaultKeyFileName = "mesh.key"

// KeyStore manages the machine's latest server startup private key file on disk
// (<workdir>/mesh.key) and optional explicit -key seed file.
type KeyStore struct {
	latestPath   string
	explicitPath string

	mu       sync.Mutex
	cachedID string
	cached   *rsa.PrivateKey
}

// NewKeyStore creates a KeyStore for workDir and optional explicitKeyPath.
// If explicitKeyPath is provided and <workdir>/mesh.key does not exist yet,
// the explicit key is copied into <workdir>/mesh.key.
func NewKeyStore(workDir, explicitKeyPath string) *KeyStore {
	var latestPath string
	if wd := strings.TrimSpace(workDir); wd != "" {
		latestPath = filepath.Join(wd, DefaultKeyFileName)
	}
	ks := &KeyStore{
		latestPath:   latestPath,
		explicitPath: strings.TrimSpace(explicitKeyPath),
	}
	ks.seedLatestFromExplicit()
	return ks
}

// LatestPath returns the path where the latest key file is persisted.
func (k *KeyStore) LatestPath() string {
	return k.latestPath
}

// LatestKeyID returns the KeyID of the machine's latest available key file,
// or "" if no valid key file exists locally yet.
func (k *KeyStore) LatestKeyID() string {
	if _, id, _, err := k.loadLatest(); err == nil && id != "" {
		return id
	}
	if k.explicitPath != "" {
		if _, id, _, err := loadKeyFile(k.explicitPath); err == nil {
			return id
		}
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.cachedID
}

// SaveLatest validates and atomically writes bundle.PrivateKeyPEM to
// <workdir>/mesh.key so future reconnects and restarts automatically use it.
func (k *KeyStore) SaveLatest(bundle c.BootKeyBundle) error {
	raw := []byte(strings.TrimSpace(bundle.PrivateKeyPEM) + "\n")
	priv, id, err := c.ParseBootPrivateKeyPEM(raw)
	if err != nil {
		return err
	}
	if bundle.KeyID != "" && bundle.KeyID != id {
		return c.Errorf(c.CodeInvalidArgument, "boot key id mismatch: got %s want %s", id, bundle.KeyID)
	}
	if k.latestPath != "" {
		if err := writeKeyFileAtomic(k.latestPath, raw); err != nil {
			return err
		}
	}
	k.mu.Lock()
	k.cachedID = id
	k.cached = priv
	k.mu.Unlock()
	return nil
}

// DecryptChallenge decrypts a server RSA-OAEP "Katieo" challenge using the
// matching latest key file (auto-updating <workdir>/mesh.key if explicitPath
// holds a newer matching key).
func (k *KeyStore) DecryptChallenge(ch c.BootKeyChallenge) (string, error) {
	type keyCand struct {
		priv   *rsa.PrivateKey
		id     string
		raw    []byte
		source string
	}
	var cands []keyCand

	if priv, id, raw, err := k.loadLatest(); err == nil {
		cands = append(cands, keyCand{priv: priv, id: id, raw: raw, source: "latest"})
	}
	if k.explicitPath != "" && k.explicitPath != k.latestPath {
		if priv, id, raw, err := loadKeyFile(k.explicitPath); err == nil {
			cands = append(cands, keyCand{priv: priv, id: id, raw: raw, source: "explicit"})
		}
	}
	k.mu.Lock()
	if k.cached != nil {
		cands = append(cands, keyCand{priv: k.cached, id: k.cachedID, source: "memory"})
	}
	k.mu.Unlock()

	if len(cands) == 0 {
		return "", c.Errorf(c.CodeUnauthenticated, "boot key file missing (pass -key <path> or save %s)", DefaultKeyFileName)
	}

	// Prefer exact KeyID match first so an explicit newer -key overrides a stale mesh.key.
	if ch.KeyID != "" {
		for _, cand := range cands {
			if cand.id != ch.KeyID {
				continue
			}
			plain, err := c.DecryptBootChallenge(cand.priv, ch.Ciphertext)
			if err == nil {
				k.promoteExplicit(cand.source, cand.id, cand.priv, cand.raw)
				return plain, nil
			}
		}
	}

	var lastErr error
	for _, cand := range cands {
		plain, err := c.DecryptBootChallenge(cand.priv, ch.Ciphertext)
		if err == nil {
			k.promoteExplicit(cand.source, cand.id, cand.priv, cand.raw)
			return plain, nil
		}
		lastErr = err
	}
	if lastErr != nil {
		return "", lastErr
	}
	return "", c.Errorf(c.CodeUnauthenticated, "boot key decryption failed")
}

func (k *KeyStore) promoteExplicit(source, id string, priv *rsa.PrivateKey, raw []byte) {
	if source == "explicit" && k.latestPath != "" && len(raw) > 0 {
		// Best-effort sync so subsequent runs without -key use this verified key.
		_ = writeKeyFileAtomic(k.latestPath, raw)
	}
	k.mu.Lock()
	k.cachedID = id
	k.cached = priv
	k.mu.Unlock()
}

func (k *KeyStore) seedLatestFromExplicit() {
	if k.latestPath == "" || k.explicitPath == "" || k.latestPath == k.explicitPath {
		return
	}
	if _, err := os.Stat(k.latestPath); err == nil {
		return
	}
	priv, id, raw, err := loadKeyFile(k.explicitPath)
	if err != nil {
		return
	}
	_ = writeKeyFileAtomic(k.latestPath, raw)
	k.mu.Lock()
	k.cachedID = id
	k.cached = priv
	k.mu.Unlock()
}

func (k *KeyStore) loadLatest() (*rsa.PrivateKey, string, []byte, error) {
	if k.latestPath == "" {
		return nil, "", nil, os.ErrNotExist
	}
	return loadKeyFile(k.latestPath)
}

func loadKeyFile(path string) (*rsa.PrivateKey, string, []byte, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, "", nil, err
		}
		return nil, "", nil, c.Errorf(c.CodeInternal, "read boot key file: %v", err)
	}
	priv, id, err := c.ParseBootPrivateKeyPEM(raw)
	if err != nil {
		return nil, "", nil, err
	}
	return priv, id, raw, nil
}

func writeKeyFileAtomic(path string, raw []byte) error {
	dir := filepath.Dir(path)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return c.Errorf(c.CodeInternal, "create key dir: %v", err)
		}
	}
	tmp, err := os.CreateTemp(dir, "mesh-*.key.tmp")
	if err != nil {
		return c.Errorf(c.CodeInternal, "create temp key file: %v", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return c.Errorf(c.CodeInternal, "chmod temp key file: %v", err)
	}
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		return c.Errorf(c.CodeInternal, "write temp key file: %v", err)
	}
	if err := tmp.Close(); err != nil {
		return c.Errorf(c.CodeInternal, "close temp key file: %v", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return c.Errorf(c.CodeInternal, "persist key file: %v", err)
	}
	cleanup = false
	return nil
}
