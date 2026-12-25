package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
)

const (
	bootChallengeTTL           = 60 * time.Second
	maxPendingChallenges       = 1024
	maxPublicPendingChallenges = 256
	maxPublicChallengesPerIP   = 20
	publicChallengePrefix      = "pub_"
)

type pendingBootChallenge struct {
	expected  string
	expiresAt time.Time
}

type ipRateWindow struct {
	count   int
	resetAt time.Time
}

type bootKeyManager struct {
	clock   c.Clock
	tracker c.MachineConnectionTracker

	mu               sync.Mutex
	pair             *c.BootKeyPair
	challenges       map[string]pendingBootChallenge
	publicChallenges map[string]pendingBootChallenge
	publicIPRates    map[string]ipRateWindow
}

var _ c.BootKeyService = (*bootKeyManager)(nil)

func newBootKeyManager(clock c.Clock, dir any) (*bootKeyManager, error) {
	if clock == nil {
		clock = c.SystemClock{}
	}
	pair, err := c.GenerateBootKeyPair()
	if err != nil {
		return nil, err
	}
	tracker, _ := dir.(c.MachineConnectionTracker)
	return &bootKeyManager{
		clock:            clock,
		tracker:          tracker,
		pair:             pair,
		challenges:       make(map[string]pendingBootChallenge),
		publicChallenges: make(map[string]pendingBootChallenge),
		publicIPRates:    make(map[string]ipRateWindow),
	}, nil
}

func (m *bootKeyManager) KeyID() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.pair.KeyID
}

func (m *bootKeyManager) PrivateKeyPEM() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.pair.PrivatePEM
}

func (m *bootKeyManager) Bundle() c.BootKeyBundle {
	m.mu.Lock()
	defer m.mu.Unlock()
	return c.BootKeyBundle{
		KeyID:         m.pair.KeyID,
		PrivateKeyPEM: m.pair.PrivatePEM,
	}
}

func (m *bootKeyManager) IssueChallenge() (c.BootKeyChallenge, error) {
	chID, err := randTokenHex(16)
	if err != nil {
		return c.BootKeyChallenge{}, err
	}
	nonce, err := randTokenHex(16)
	if err != nil {
		return c.BootKeyChallenge{}, err
	}

	m.mu.Lock()
	pair := m.pair
	m.mu.Unlock()

	ct, expected, err := pair.EncryptChallenge(nonce)
	if err != nil {
		return c.BootKeyChallenge{}, err
	}

	now := m.clock.Now()
	m.mu.Lock()
	m.pruneExpiredLocked(now)
	if len(m.challenges) >= maxPendingChallenges {
		m.mu.Unlock()
		return c.BootKeyChallenge{}, c.Errorf(c.CodeUnavailable, "too many pending boot challenges")
	}
	m.challenges[chID] = pendingBootChallenge{
		expected:  expected,
		expiresAt: now.Add(bootChallengeTTL),
	}
	m.mu.Unlock()

	return c.BootKeyChallenge{
		ChallengeID: chID,
		KeyID:       pair.KeyID,
		Ciphertext:  ct,
	}, nil
}

// IssuePublicChallenge issues a challenge for the unauthenticated /v1/machine/challenge
// endpoint using an isolated pool and per-IP rate window so public floods cannot
// lock out authenticated machine WebSocket handshakes.
func (m *bootKeyManager) IssuePublicChallenge(clientIP string) (c.BootKeyChallenge, error) {
	now := m.clock.Now()
	clientIP = strings.TrimSpace(clientIP)
	m.mu.Lock()
	m.prunePublicLocked(now)
	if len(m.publicChallenges) >= maxPublicPendingChallenges {
		m.mu.Unlock()
		return c.BootKeyChallenge{}, c.Errorf(c.CodeUnavailable, "too many pending public boot challenges")
	}
	if clientIP != "" && clientIP != "127.0.0.1" && clientIP != "::1" {
		win := m.publicIPRates[clientIP]
		if !now.Before(win.resetAt) {
			win = ipRateWindow{count: 0, resetAt: now.Add(bootChallengeTTL)}
		}
		if win.count >= maxPublicChallengesPerIP {
			m.mu.Unlock()
			return c.BootKeyChallenge{}, c.Errorf(c.CodeUnavailable, "boot challenge rate limit exceeded")
		}
		win.count++
		m.publicIPRates[clientIP] = win
	}
	pair := m.pair
	m.mu.Unlock()

	chID, err := randTokenHex(16)
	if err != nil {
		return c.BootKeyChallenge{}, err
	}
	nonce, err := randTokenHex(16)
	if err != nil {
		return c.BootKeyChallenge{}, err
	}
	ct, expected, err := pair.EncryptChallenge(nonce)
	if err != nil {
		return c.BootKeyChallenge{}, err
	}

	pubID := publicChallengePrefix + chID
	m.mu.Lock()
	m.prunePublicLocked(m.clock.Now())
	if len(m.publicChallenges) >= maxPublicPendingChallenges {
		m.mu.Unlock()
		return c.BootKeyChallenge{}, c.Errorf(c.CodeUnavailable, "too many pending public boot challenges")
	}
	m.publicChallenges[pubID] = pendingBootChallenge{
		expected:  expected,
		expiresAt: m.clock.Now().Add(bootChallengeTTL),
	}
	m.mu.Unlock()

	return c.BootKeyChallenge{
		ChallengeID: pubID,
		KeyID:       pair.KeyID,
		Ciphertext:  ct,
	}, nil
}

func (m *bootKeyManager) prunePublicLocked(now time.Time) {
	for id, ch := range m.publicChallenges {
		if now.After(ch.expiresAt) {
			delete(m.publicChallenges, id)
		}
	}
	for ip, win := range m.publicIPRates {
		if !now.Before(win.resetAt) {
			delete(m.publicIPRates, ip)
		}
	}
}

func (m *bootKeyManager) VerifyChallenge(challengeID, plaintext string) error {
	challengeID = strings.TrimSpace(challengeID)
	if challengeID == "" || plaintext == "" {
		return c.Errorf(c.CodeUnauthenticated, "boot key challenge proof required")
	}
	now := m.clock.Now()
	m.mu.Lock()
	var (
		pending pendingBootChallenge
		ok      bool
	)
	if strings.HasPrefix(challengeID, publicChallengePrefix) {
		pending, ok = m.publicChallenges[challengeID]
		delete(m.publicChallenges, challengeID)
	} else {
		pending, ok = m.challenges[challengeID]
		delete(m.challenges, challengeID)
	}
	m.mu.Unlock()

	if !ok || now.After(pending.expiresAt) {
		return c.Errorf(c.CodeUnauthenticated, "invalid or expired boot key challenge")
	}
	if !c.VerifyBootChallengePlaintext(pending.expected, plaintext) {
		return c.Errorf(c.CodeUnauthenticated, "boot key decryption mismatch")
	}
	return nil
}

func (m *bootKeyManager) ShouldPushKey(ctx context.Context, machineID c.MachineID, clientKeyID string) (bool, error) {
	if machineID == "" || m.tracker == nil {
		return false, nil
	}
	if strings.TrimSpace(clientKeyID) == m.KeyID() {
		return false, nil
	}
	return m.tracker.WasMachineConnected(ctx, machineID)
}

func (m *bootKeyManager) MarkConnected(ctx context.Context, machineID c.MachineID) error {
	if machineID == "" || m.tracker == nil {
		return nil
	}
	return m.tracker.MarkMachineConnected(ctx, machineID, m.clock.Now())
}

func (m *bootKeyManager) WritePrivateKeyFile(path string) error {
	path = strings.TrimSpace(path)
	if path == "" {
		return nil
	}
	dir := filepath.Dir(path)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return c.Errorf(c.CodeInternal, "create boot key dir: %v", err)
		}
	}
	tmp, err := os.CreateTemp(dir, "mesh-boot-*.key.tmp")
	if err != nil {
		return c.Errorf(c.CodeInternal, "create temp boot key file: %v", err)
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
		return c.Errorf(c.CodeInternal, "chmod boot key file: %v", err)
	}
	if _, err := tmp.WriteString(m.PrivateKeyPEM()); err != nil {
		_ = tmp.Close()
		return c.Errorf(c.CodeInternal, "write boot key file: %v", err)
	}
	if err := tmp.Close(); err != nil {
		return c.Errorf(c.CodeInternal, "close boot key file: %v", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return c.Errorf(c.CodeInternal, "persist boot key file: %v", err)
	}
	cleanup = false
	return nil
}

func (m *bootKeyManager) pruneExpiredLocked(now time.Time) {
	for id, ch := range m.challenges {
		if now.After(ch.expiresAt) {
			delete(m.challenges, id)
		}
	}
}

func randTokenHex(nBytes int) (string, error) {
	b := make([]byte, nBytes)
	if _, err := rand.Read(b); err != nil {
		return "", c.Errorf(c.CodeInternal, "generate random challenge bytes")
	}
	return hex.EncodeToString(b), nil
}

func (a *apiServer) handleListBootKeyRecipients(w http.ResponseWriter, r *http.Request) {
	store, ok := a.dir.(c.IMChatStore)
	if !ok {
		writeContractErr(w, c.Errorf(c.CodeInternal, "boot key policy store unavailable"))
		return
	}
	list, err := store.ListBootKeyRecipients(r.Context())
	if err != nil {
		writeContractErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, c.ListBootKeyRecipientsResponse{Recipients: list})
}

func (a *apiServer) handleSetUserBootKeyPolicy(w http.ResponseWriter, r *http.Request) {
	store, ok := a.dir.(c.IMChatStore)
	if !ok {
		writeContractErr(w, c.Errorf(c.CodeInternal, "boot key policy store unavailable"))
		return
	}
	uid := c.UserID(r.PathValue("id"))
	var req c.SetBootKeyPolicyRequest
	if err := decodeJSON(r, &req); err != nil {
		writeContractErr(w, err)
		return
	}
	if err := store.SetUserBootKeyPolicy(r.Context(), uid, req.Policy); err != nil {
		writeContractErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, c.OKResponse{OK: true})
}

func (a *apiServer) handleBroadcastBootKey(w http.ResponseWriter, r *http.Request) {
	if a.gateway == nil || a.bootKey == nil {
		writeContractErr(w, c.Errorf(c.CodeInternal, "boot key gateway unavailable"))
		return
	}
	sent := a.gateway.BroadcastBootKey(r.Context())
	writeJSON(w, http.StatusOK, c.BroadcastBootKeyResponse{
		KeyID: a.bootKey.KeyID(),
		Sent:  sent,
	})
}
