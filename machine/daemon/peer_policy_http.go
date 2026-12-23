package daemon

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sort"

	c "github.com/machine-mesh/mesh/contracts"
)

// PeerPolicyStatus returns a credential-free snapshot of local and cached peer policies.
func (d *Daemon) PeerPolicyStatus() PeerPolicyStatusResponse {
	now := d.clock.Now()
	d.mu.Lock()
	myID := d.machineID
	myOwner := d.ownerID
	fp := c.PubKeyFingerprint(d.identity.PublicKey())
	var local *c.PeerPolicyManifest
	if d.localPolicy != nil {
		cp := c.ClonePeerPolicy(*d.localPolicy)
		local = &cp
	}
	cached := make([]CachedPeerPolicy, 0, len(d.policyCache))
	accessible := make([]AccessiblePeerInfo, 0, len(d.policyCache))
	for _, entry := range d.policyCache {
		cached = append(cached, entry)
		sameOwner := myOwner != "" && entry.Owner == myOwner
		var tools []string
		explicit := false
		for _, r := range entry.Manifest.Rules {
			if r.From == myID {
				explicit = true
				if r.ExpiresAt == nil || !now.UTC().After(r.ExpiresAt.UTC()) {
					tools = slices.Clone(r.Tools)
				}
				break
			}
		}
		if !explicit && entry.Manifest.AllowSameOwner && sameOwner {
			tools = []string{"*"}
		}
		accessible = append(accessible, AccessiblePeerInfo{
			MachineID:      entry.MachineID,
			Owner:          entry.Owner,
			Revision:       entry.Manifest.Revision,
			AllowSameOwner: entry.Manifest.AllowSameOwner,
			Tools:          tools,
			Fingerprint:    c.PubKeyFingerprint(entry.PubKey),
			Explicit:       explicit,
		})
	}
	d.mu.Unlock()
	sort.Slice(cached, func(i, j int) bool { return cached[i].MachineID < cached[j].MachineID })
	sort.Slice(accessible, func(i, j int) bool { return accessible[i].MachineID < accessible[j].MachineID })
	return PeerPolicyStatusResponse{
		MachineID:   myID,
		Owner:       myOwner,
		Fingerprint: fp,
		LocalPolicy: local,
		CachedPeers: cached,
		Accessible:  accessible,
	}
}

func (d *Daemon) handleLocalPeerPolicyGet(w http.ResponseWriter, r *http.Request) {
	if !d.checkLocalSecret(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(d.PeerPolicyStatus())
}

func (d *Daemon) handleLocalPeerPolicyReload(w http.ResponseWriter, r *http.Request) {
	if !d.checkLocalSecret(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	m, err := d.ReloadLocalPeerPolicy(r.Context())
	if err != nil {
		var ce *c.Error
		status := http.StatusBadRequest
		if errors.As(err, &ce) {
			status = c.HTTPStatus(ce.Code)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(asContractErr(err))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(m)
}

func (d *Daemon) checkLocalSecret(r *http.Request) bool {
	got := extractLocalSecret(r)
	d.mu.Lock()
	want := d.localSecret
	d.mu.Unlock()
	return want != "" && len(got) > 0 && subtle.ConstantTimeCompare([]byte(got), []byte(want)) == 1
}

func writePeerPolicyAtomic(path string, m c.PeerPolicyManifest) error {
	return writeJSONAtomic(path, m)
}

func writeJSONAtomic(path string, v any) error {
	dir := filepath.Dir(path)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return c.Errorf(c.CodeInternal, "create dir: %v", err)
		}
	}
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return c.Errorf(c.CodeInternal, "marshal json: %v", err)
	}
	raw = append(raw, '\n')
	tmp, err := os.CreateTemp(dir, ".policy-*.tmp")
	if err != nil {
		return c.Errorf(c.CodeInternal, "create temp file: %v", err)
	}
	tmpPath := tmp.Name()
	_, wErr := tmp.Write(raw)
	cErr := tmp.Close()
	if wErr != nil || cErr != nil {
		_ = os.Remove(tmpPath)
		return c.Errorf(c.CodeInternal, "write temp file failed")
	}
	_ = os.Chmod(tmpPath, 0o600)
	if err := os.Rename(tmpPath, path); err != nil {
		_ = os.Remove(tmpPath)
		return c.Errorf(c.CodeInternal, "commit file: %v", err)
	}
	return nil
}
