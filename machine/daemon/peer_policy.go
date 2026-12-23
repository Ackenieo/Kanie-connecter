package daemon

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/machine/tunnel"
)

const (
	PeerPolicyFileName      = "peer_policy.json"
	PeerPolicyCacheFileName = "peer_policy_cache.json"
	PeerIdentityFileName    = "p2p_identity.pem"
)

// CachedPeerPolicy persists a remote peer's verified manifest and pinned key.
type CachedPeerPolicy struct {
	MachineID c.MachineID          `json:"machine_id"`
	Owner     c.UserID             `json:"owner,omitempty"`
	PubKey    []byte               `json:"pub_key"`
	Manifest  c.PeerPolicyManifest `json:"manifest"`
	UpdatedAt time.Time            `json:"updated_at"`
}

type peerPolicyCacheFile struct {
	Peers  map[c.MachineID]CachedPeerPolicy `json:"peers"`
	Owners map[c.MachineID]c.UserID         `json:"owners,omitempty"`
}

// AccessiblePeerInfo describes one remote machine's access decision toward this node.
type AccessiblePeerInfo struct {
	MachineID      c.MachineID `json:"machine_id"`
	Owner          c.UserID    `json:"owner,omitempty"`
	Revision       uint64      `json:"revision"`
	AllowSameOwner bool        `json:"allow_same_owner"`
	Tools          []string    `json:"tools"`
	Fingerprint    string      `json:"fingerprint"`
	Explicit       bool        `json:"explicit"`
}

// PeerPolicyStatusResponse is returned by the loopback-only GET /local/peer-policy endpoint.
type PeerPolicyStatusResponse struct {
	MachineID   c.MachineID           `json:"machine_id"`
	Owner       c.UserID              `json:"owner,omitempty"`
	Fingerprint string                `json:"fingerprint"`
	LocalPolicy *c.PeerPolicyManifest `json:"local_policy,omitempty"`
	CachedPeers []CachedPeerPolicy    `json:"cached_peers,omitempty"`
	Accessible  []AccessiblePeerInfo  `json:"accessible,omitempty"`
}

func (d *Daemon) peerPolicyPath() string {
	if wd := strings.TrimSpace(d.cfg.WorkDir); wd != "" {
		return filepath.Join(wd, PeerPolicyFileName)
	}
	return ""
}

func (d *Daemon) peerPolicyCachePath() string {
	if wd := strings.TrimSpace(d.cfg.WorkDir); wd != "" {
		return filepath.Join(wd, PeerPolicyCacheFileName)
	}
	return ""
}

func loadOrCreateIdentity(cfg Config) tunnel.EphemeralCert {
	if cfg.IdentityCert != nil && len(cfg.IdentityCert.TLSCert.Certificate) > 0 {
		return *cfg.IdentityCert
	}
	certPath := ""
	if wd := strings.TrimSpace(cfg.WorkDir); wd != "" {
		certPath = filepath.Join(wd, PeerIdentityFileName)
	}
	ec, err := tunnel.LoadOrCreateCert(certPath)
	if err != nil {
		// Fall back to in-memory identity only if disk path is unusable.
		ec, _ = tunnel.GenerateEphemeralCert()
	}
	return ec
}

func (d *Daemon) initPeerPolicyState() {
	d.mu.Lock()
	myID := d.machineID
	pub := d.identity.PublicKey()
	d.mu.Unlock()

	if path := d.peerPolicyPath(); path != "" {
		m, ok, err := ReadVerifiedPeerPolicyFile(path, myID, pub)
		if ok && err == nil {
			d.mu.Lock()
			d.localPolicy = &m
			d.localPolicyTampered = false
			if d.machineID == "" {
				d.machineID = m.Machine
			}
			d.mu.Unlock()
		} else if ok && err != nil {
			// Fail closed: do NOT overwrite a tampered local policy file on startup.
			d.mu.Lock()
			d.localPolicyTampered = true
			d.mu.Unlock()
			d.logPeerPolicyTampered(err)
		}
	}
	if cPath := d.peerPolicyCachePath(); cPath != "" {
		if raw, err := os.ReadFile(cPath); err == nil {
			var file peerPolicyCacheFile
			if json.Unmarshal(raw, &file) == nil {
				d.mu.Lock()
				for mid, entry := range file.Peers {
					if c.VerifyPeerPolicy(entry.Manifest, mid, ed25519.PublicKey(entry.PubKey), 1) == nil {
						d.policyCache[mid] = entry
					}
				}
				for mid, owner := range file.Owners {
					if mid != "" && owner != "" {
						d.peerOwners[mid] = owner
					}
				}
				d.mu.Unlock()
			}
		}
	}
}

// ReadVerifiedPeerPolicyFile reads path and verifies its Ed25519 signature against pinnedPub.
func ReadVerifiedPeerPolicyFile(path string, expectedMachine c.MachineID, pinnedPub ed25519.PublicKey) (c.PeerPolicyManifest, bool, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return c.PeerPolicyManifest{}, false, nil
		}
		return c.PeerPolicyManifest{}, false, c.Errorf(c.CodeInternal, "read peer policy: %v", err)
	}
	var m c.PeerPolicyManifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return c.PeerPolicyManifest{}, true, c.Errorf(c.CodeUnauthenticated, "corrupt peer policy json: %v", err)
	}
	if err := c.VerifyPeerPolicy(m, expectedMachine, pinnedPub, 1); err != nil {
		return c.PeerPolicyManifest{}, true, err
	}
	return m, true, nil
}

// ensureLocalPeerPolicy creates and signs rev 1 (AllowSameOwner=true, Rules=[]) if absent.
func (d *Daemon) ensureLocalPeerPolicy() (c.PeerPolicyManifest, error) {
	d.policyOpMu.Lock()
	defer d.policyOpMu.Unlock()
	return d.ensureLocalPeerPolicyLocked()
}

func (d *Daemon) ensureLocalPeerPolicyLocked() (c.PeerPolicyManifest, error) {
	d.mu.Lock()
	if d.localPolicyTampered {
		d.mu.Unlock()
		return c.PeerPolicyManifest{}, c.Errorf(c.CodeUnauthenticated, "local peer_policy.json tampered; repair with meshagent peer")
	}
	if d.localPolicy != nil {
		cp := c.ClonePeerPolicy(*d.localPolicy)
		d.mu.Unlock()
		return cp, nil
	}
	mid := d.machineID
	priv := d.identity.PrivateKey()
	d.mu.Unlock()

	if mid == "" {
		return c.PeerPolicyManifest{}, c.Errorf(c.CodeInvalidArgument, "machine id unknown")
	}
	signed, err := c.SignPeerPolicy(priv, c.PeerPolicyManifest{
		Machine:        mid,
		Revision:       1,
		AllowSameOwner: true,
		Rules:          []c.PeerPolicyEntry{},
		IssuedAt:       d.clock.Now(),
	})
	if err != nil {
		return c.PeerPolicyManifest{}, err
	}
	if path := d.peerPolicyPath(); path != "" {
		if err := writePeerPolicyAtomic(path, signed); err != nil {
			return c.PeerPolicyManifest{}, err
		}
	}
	d.mu.Lock()
	d.localPolicy = &signed
	d.mu.Unlock()
	return c.ClonePeerPolicy(signed), nil
}

// UpdateLocalPeerPolicy atomically mutates, increments revision, signs, persists,
// enforces locally, publishes to cloud, and pushes to active P2P tunnels.
func (d *Daemon) UpdateLocalPeerPolicy(ctx context.Context, mutate func(*c.PeerPolicyManifest)) (c.PeerPolicyManifest, error) {
	d.policyOpMu.Lock()
	defer d.policyOpMu.Unlock()

	cur, err := d.ensureLocalPeerPolicyLocked()
	if err != nil {
		return c.PeerPolicyManifest{}, err
	}
	next := c.ClonePeerPolicy(cur)
	if mutate != nil {
		mutate(&next)
	}
	d.mu.Lock()
	priv := d.identity.PrivateKey()
	mid := d.machineID
	d.mu.Unlock()

	next.Machine = mid
	next.Revision = cur.Revision + 1
	next.IssuedAt = d.clock.Now()
	signed, err := c.SignPeerPolicy(priv, next)
	if err != nil {
		return c.PeerPolicyManifest{}, err
	}
	if path := d.peerPolicyPath(); path != "" {
		if err := writePeerPolicyAtomic(path, signed); err != nil {
			return c.PeerPolicyManifest{}, err
		}
	}
	d.applyNewLocalPolicy(ctx, signed)
	return c.ClonePeerPolicy(signed), nil
}

// ReloadLocalPeerPolicy re-reads and verifies peer_policy.json from disk, rejecting
// tampering, rollback, or equivocation, then enforces and propagates updates.
func (d *Daemon) ReloadLocalPeerPolicy(ctx context.Context) (c.PeerPolicyManifest, error) {
	d.policyOpMu.Lock()
	defer d.policyOpMu.Unlock()

	path := d.peerPolicyPath()
	if path == "" {
		return c.PeerPolicyManifest{}, c.Errorf(c.CodeUnavailable, "workdir not configured")
	}
	d.mu.Lock()
	myID := d.machineID
	pub := d.identity.PublicKey()
	cur := d.localPolicy
	d.mu.Unlock()

	var minRev uint64 = 1
	if cur != nil {
		minRev = cur.Revision
	}
	loaded, exists, err := ReadVerifiedPeerPolicyFile(path, myID, pub)
	if err != nil {
		return c.PeerPolicyManifest{}, err
	}
	if !exists {
		return c.PeerPolicyManifest{}, c.Errorf(c.CodeNotFound, "peer_policy.json not found")
	}
	if loaded.Revision < minRev {
		return c.PeerPolicyManifest{}, c.Errorf(c.CodeConflict, "peer policy revision rollback: %d < %d", loaded.Revision, minRev)
	}
	if cur != nil && loaded.Revision == cur.Revision && !c.EqualPeerPolicy(*cur, loaded) {
		return c.PeerPolicyManifest{}, c.Errorf(c.CodeConflict, "peer policy equivocation at revision %d", loaded.Revision)
	}
	d.applyNewLocalPolicy(ctx, loaded)
	return c.ClonePeerPolicy(loaded), nil
}

func (d *Daemon) applyNewLocalPolicy(ctx context.Context, signed c.PeerPolicyManifest) {
	d.mu.Lock()
	cp := c.ClonePeerPolicy(signed)
	d.localPolicy = &cp
	d.localPolicyTampered = false
	mgr := d.tunnelMgr
	owners := make(map[c.MachineID]c.UserID, len(d.peerOwners))
	for k, v := range d.peerOwners {
		owners[k] = v
	}
	myOwner := d.ownerID
	d.mu.Unlock()

	if mgr != nil {
		now := d.clock.Now()
		for _, item := range mgr.ActiveTunnels() {
			sameOwner := myOwner != "" && owners[item.PeerMachine] == myOwner
			if !signed.AllowsPeerAny(item.PeerMachine, sameOwner, now) {
				mgr.ClosePeerTunnel(item.PeerMachine, "local peer policy updated")
			}
		}
		mgr.PushPolicy(ctx, signed)
	}
	if d.isCloudOnline() {
		pCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		if err := d.sendEnvelope(pCtx, c.MsgPeerPolicyPublish, c.PeerPolicyPublish{Manifest: signed}); err != nil {
			d.logPeerPolicyPublishErr(signed.Revision, err)
		}
		cancel()
	}
}

func (d *Daemon) applyRemotePeerPolicies(
	manifests []c.PeerPolicyManifest,
	owners map[c.MachineID]c.UserID,
	mTLSKeyByPeer map[c.MachineID]ed25519.PublicKey,
) {
	now := d.clock.Now()
	var closedPeers []c.MachineID
	var cacheSnap *peerPolicyCacheFile
	var restoredLocal *c.PeerPolicyManifest

	d.mu.Lock()
	myID := d.machineID
	myPub := d.identity.PublicKey()
	myOwner := d.ownerID
	dirty := false

	for mid, owner := range owners {
		if mid != "" && owner != "" && d.peerOwners[mid] != owner {
			d.peerOwners[mid] = owner
			dirty = true
		}
	}

	for _, m := range manifests {
		if m.Machine == "" {
			continue
		}
		// Never let the cloud overwrite an existing or tampered local authoritative policy.
		if m.Machine == myID {
			if d.localPolicy == nil && !d.localPolicyTampered && c.VerifyPeerPolicy(m, myID, myPub, 1) == nil {
				cp := c.ClonePeerPolicy(m)
				d.localPolicy = &cp
				rCopy := c.ClonePeerPolicy(cp)
				restoredLocal = &rCopy
			}
			continue
		}
		var pinned ed25519.PublicKey
		var minRev uint64 = 1
		if existing, ok := d.policyCache[m.Machine]; ok {
			pinned = ed25519.PublicKey(existing.PubKey)
			minRev = existing.Manifest.Revision
			if m.Revision == existing.Manifest.Revision && !c.EqualPeerPolicy(existing.Manifest, m) {
				continue
			}
		}
		if tlsPub := mTLSKeyByPeer[m.Machine]; len(tlsPub) == ed25519.PublicKeySize {
			if len(pinned) > 0 && !bytes.Equal(pinned, tlsPub) {
				continue
			}
			if len(pinned) == 0 {
				pinned = tlsPub
			}
		}
		if c.VerifyPeerPolicy(m, m.Machine, pinned, minRev) != nil {
			continue
		}
		d.policyCache[m.Machine] = CachedPeerPolicy{
			MachineID: m.Machine,
			Owner:     d.peerOwners[m.Machine],
			PubKey:    slices.Clone(m.PubKey),
			Manifest:  c.ClonePeerPolicy(m),
			UpdatedAt: now,
		}
		dirty = true
		sameOwner := myOwner != "" && d.peerOwners[m.Machine] == myOwner
		if myID != "" && !m.AllowsPeerAny(myID, sameOwner, now) {
			closedPeers = append(closedPeers, m.Machine)
		}
	}

	if dirty {
		cpPeers := make(map[c.MachineID]CachedPeerPolicy, len(d.policyCache))
		for k, v := range d.policyCache {
			cpPeers[k] = v
		}
		cpOwners := make(map[c.MachineID]c.UserID, len(d.peerOwners))
		for k, v := range d.peerOwners {
			cpOwners[k] = v
		}
		cacheSnap = &peerPolicyCacheFile{Peers: cpPeers, Owners: cpOwners}
	}
	mgr := d.tunnelMgr
	d.mu.Unlock()

	if restoredLocal != nil {
		if path := d.peerPolicyPath(); path != "" {
			_ = writePeerPolicyAtomic(path, *restoredLocal)
		}
	}
	if cacheSnap != nil {
		if cPath := d.peerPolicyCachePath(); cPath != "" {
			_ = writeJSONAtomic(cPath, cacheSnap)
		}
	}
	if mgr != nil {
		for _, peer := range closedPeers {
			mgr.ClosePeerTunnel(peer, "peer revoked access")
		}
	}
}

func (d *Daemon) authorizeInboundPeer(caller c.MachineID, tool string) error {
	d.mu.Lock()
	myID := d.machineID
	if myID == "" {
		myID = d.cfg.MachineID
	}
	local := d.localPolicy
	tampered := d.localPolicyTampered
	myOwner := d.ownerID
	callerOwner := d.peerOwners[caller]
	d.mu.Unlock()

	if tampered {
		return c.Errorf(c.CodeDenied, "local peer policy tampered; failing closed")
	}
	if caller == "" {
		return c.Errorf(c.CodeDenied, "missing caller machine identity")
	}
	if myID != "" && caller == myID {
		return nil
	}
	target := c.Machine{ID: myID, Owner: myOwner}
	callerM := c.Machine{ID: caller, Owner: callerOwner}
	if !c.EvaluatePeerPolicy(callerM, target, local, tool, d.clock.Now()) {
		return c.Errorf(c.CodeDenied, "local peer policy denies %s -> %s for %q", caller, myID, tool)
	}
	return nil
}

func (d *Daemon) authorizeInboundPeerCommand(caller c.MachineID, command string) error {
	d.mu.Lock()
	myID := d.machineID
	if myID == "" {
		myID = d.cfg.MachineID
	}
	local := d.localPolicy
	tampered := d.localPolicyTampered
	myOwner := d.ownerID
	callerOwner := d.peerOwners[caller]
	d.mu.Unlock()

	if tampered {
		return c.Errorf(c.CodeDenied, "local peer policy tampered; failing closed")
	}
	if caller == "" || (myID != "" && caller == myID) {
		return nil
	}
	callerM := c.Machine{ID: caller, Owner: callerOwner}
	target := c.Machine{ID: myID, Owner: myOwner}
	if reason, blocked := c.EvaluatePeerTerminalCommand(callerM, target, local, command, d.cfg.AvailableCLIs); blocked {
		return c.Errorf(c.CodeDenied, "%s", reason)
	}
	return nil
}

func (d *Daemon) peerHasAnyAccess(caller c.MachineID) (bool, string) {
	d.mu.Lock()
	myID := d.machineID
	local := d.localPolicy
	tampered := d.localPolicyTampered
	myOwner := d.ownerID
	callerOwner := d.peerOwners[caller]
	d.mu.Unlock()

	if tampered {
		return false, "local peer policy tampered"
	}
	if myID != "" && caller == myID {
		return true, ""
	}
	sameOwner := myOwner != "" && callerOwner == myOwner
	if local == nil {
		if sameOwner {
			return true, ""
		}
		return false, "peer denied by default policy"
	}
	if local.AllowsPeerAny(caller, sameOwner, d.clock.Now()) {
		return true, ""
	}
	return false, "peer denied by local peer policy"
}

// LocalPeerPolicy returns a copy of this machine's signed PeerPolicyManifest, if loaded.
func (d *Daemon) LocalPeerPolicy() (c.PeerPolicyManifest, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.localPolicy == nil {
		return c.PeerPolicyManifest{}, false
	}
	return c.ClonePeerPolicy(*d.localPolicy), true
}

func (d *Daemon) helloIdentityFields() (c.MachineID, []byte, []byte, *c.PeerPolicyManifest) {
	d.mu.Lock()
	mid := d.machineID
	if mid == "" {
		mid = d.cfg.MachineID
	}
	priv := d.identity.PrivateKey()
	pub := d.identity.PublicKey()
	var local *c.PeerPolicyManifest
	if d.localPolicy != nil && (mid == "" || d.localPolicy.Machine == mid) {
		cp := c.ClonePeerPolicy(*d.localPolicy)
		local = &cp
	}
	d.mu.Unlock()

	var proof []byte
	if len(priv) == ed25519.PrivateKeySize {
		proof = c.SignMachineKeyProof(priv)
	}
	return mid, slices.Clone(pub), proof, local
}

func (d *Daemon) onWelcomeIdentity(w c.Welcome) {
	d.mu.Lock()
	if w.Machine != "" && d.machineID == "" {
		d.machineID = w.Machine
	}
	if w.Owner != "" {
		d.ownerID = w.Owner
	}
	myID := d.machineID
	d.mu.Unlock()

	d.applyRemotePeerPolicies(w.PeerPolicies, w.MachineOwners, nil)
	if myID == "" {
		return
	}
	local, err := d.ensureLocalPeerPolicy()
	if err != nil {
		d.logPeerPolicyEnsureErr(err)
		return
	}
	var cloudRev uint64
	for _, p := range w.PeerPolicies {
		if p.Machine == myID {
			cloudRev = p.Revision
			break
		}
	}
	if local.Revision > cloudRev {
		pCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := d.sendEnvelope(pCtx, c.MsgPeerPolicyPublish, c.PeerPolicyPublish{Manifest: local}); err != nil {
			d.logPeerPolicyPublishErr(local.Revision, err)
		}
		cancel()
	}
}
