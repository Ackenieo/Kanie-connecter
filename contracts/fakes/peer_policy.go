package fakes

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"slices"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
)

func (d *Directory) BindMachinePubKey(_ context.Context, id c.MachineID, pubKey []byte) error {
	if len(pubKey) != ed25519.PublicKeySize {
		return c.Errorf(c.CodeInvalidArgument, "invalid ed25519 public key")
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	m, ok := d.machines[id]
	if !ok {
		return c.Errorf(c.CodeNotFound, "machine %s", id)
	}
	if m.Revoked {
		return c.Errorf(c.CodeDenied, "machine %s is revoked", id)
	}
	if len(m.AuthPubKey) > 0 {
		if !bytes.Equal(m.AuthPubKey, pubKey) {
			return c.Errorf(c.CodeConflict, "machine %s auth pubkey already pinned", id)
		}
		return nil
	}
	m.AuthPubKey = slices.Clone(pubKey)
	d.machines[id] = m
	return nil
}

func (d *Directory) UpsertPeerPolicy(_ context.Context, manifest c.PeerPolicyManifest) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	m, ok := d.machines[manifest.Machine]
	if !ok {
		return c.Errorf(c.CodeNotFound, "machine %s", manifest.Machine)
	}
	if m.Revoked {
		return c.Errorf(c.CodeDenied, "machine %s is revoked", manifest.Machine)
	}
	if err := c.VerifyPeerPolicy(manifest, m.ID, ed25519.PublicKey(m.AuthPubKey), 1); err != nil {
		return err
	}
	if existing, exists := d.peerPolicies[m.ID]; exists {
		if manifest.Revision < existing.Revision {
			return c.Errorf(c.CodeConflict, "peer policy revision rollback for %s: %d < %d", m.ID, manifest.Revision, existing.Revision)
		}
		if manifest.Revision == existing.Revision {
			if c.EqualPeerPolicy(existing, manifest) {
				return nil
			}
			return c.Errorf(c.CodeConflict, "peer policy equivocation for %s at revision %d", m.ID, manifest.Revision)
		}
	}
	if len(m.AuthPubKey) == 0 {
		m.AuthPubKey = slices.Clone(manifest.PubKey)
		d.machines[m.ID] = m
	}
	d.peerPolicies[m.ID] = c.ClonePeerPolicy(manifest)
	return nil
}

func (d *Directory) PeerPolicy(_ context.Context, target c.MachineID) (c.PeerPolicyManifest, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	m, ok := d.machines[target]
	if !ok {
		return c.PeerPolicyManifest{}, c.Errorf(c.CodeNotFound, "machine %s", target)
	}
	manifest, exists := d.peerPolicies[target]
	if !exists {
		return c.PeerPolicyManifest{}, c.Errorf(c.CodeNotFound, "peer policy for %s", target)
	}
	if err := c.VerifyPeerPolicy(manifest, target, ed25519.PublicKey(m.AuthPubKey), 1); err != nil {
		return c.PeerPolicyManifest{}, c.Errorf(c.CodeUnauthenticated, "stored peer policy verification failed for %s", target)
	}
	return c.ClonePeerPolicy(manifest), nil
}

func (d *Directory) ListPeerPolicies(_ context.Context) ([]c.PeerPolicyManifest, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]c.PeerPolicyManifest, 0, len(d.peerPolicies))
	for mid, manifest := range d.peerPolicies {
		m, ok := d.machines[mid]
		if !ok || m.Revoked {
			continue
		}
		if err := c.VerifyPeerPolicy(manifest, mid, ed25519.PublicKey(m.AuthPubKey), 1); err != nil {
			continue
		}
		out = append(out, c.ClonePeerPolicy(manifest))
	}
	return out, nil
}

func (d *Directory) PeerRules(ctx context.Context) ([]c.PeerRule, error) {
	policies, err := d.ListPeerPolicies(ctx)
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	var out []c.PeerRule
	for _, p := range policies {
		out = append(out, p.ActivePeerRules(now)...)
	}
	return out, nil
}

// CorruptPeerPolicyForTest overwrites a stored manifest without verification to simulate DB tampering.
func (d *Directory) CorruptPeerPolicyForTest(target c.MachineID, mutate func(*c.PeerPolicyManifest)) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if m, ok := d.peerPolicies[target]; ok {
		mutate(&m)
		d.peerPolicies[target] = m
	}
}
