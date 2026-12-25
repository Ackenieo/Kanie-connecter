package tunnel

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
)

// CachedPeer stores the last known addressing, pinned TLS fingerprint, and
// cloud-signed capability ticket for reconnecting while cloud signaling is down.
type CachedPeer struct {
	MachineID      c.MachineID  `json:"machine_id"`
	Name           string       `json:"name,omitempty"`
	LANAddrs       []string     `json:"lan_addrs,omitempty"`
	LastPublicAddr string       `json:"last_public_addr,omitempty"`
	CertSHA256     string       `json:"cert_sha256"`
	AuthPubKey     []byte       `json:"auth_pub_key,omitempty"`
	NatType        c.NatType    `json:"nat_type,omitempty"`
	Ticket         c.PeerTicket `json:"ticket"`
	UpdatedAt      time.Time    `json:"updated_at"`
}

type peerStoreFile struct {
	ListenPort      int                        `json:"listen_port"`
	TicketVerifyPub []byte                     `json:"ticket_verify_pub,omitempty"`
	Peers           map[c.MachineID]CachedPeer `json:"peers"`
}

// PeerStore atomically persists peers.json with 0600 permissions.
type PeerStore struct {
	path string

	mu   sync.RWMutex
	data peerStoreFile
}

// NewPeerStore loads an existing peers.json or initializes an empty store.
func NewPeerStore(path string) *PeerStore {
	ps := &PeerStore{
		path: path,
		data: peerStoreFile{Peers: make(map[c.MachineID]CachedPeer)},
	}
	if path == "" {
		return ps
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return ps
	}
	var loaded peerStoreFile
	if json.Unmarshal(raw, &loaded) == nil {
		if loaded.Peers == nil {
			loaded.Peers = make(map[c.MachineID]CachedPeer)
		}
		ps.data = loaded
	}
	return ps
}

func (ps *PeerStore) SetBrokerMeta(listenPort int, verifyPub []byte) {
	ps.mu.Lock()
	if listenPort > 0 {
		ps.data.ListenPort = listenPort
	}
	if len(verifyPub) > 0 {
		ps.data.TicketVerifyPub = append([]byte(nil), verifyPub...)
	}
	snapshot := ps.cloneLocked()
	ps.mu.Unlock()
	_ = ps.save(snapshot)
}

func (ps *PeerStore) TicketVerifyPub() []byte {
	ps.mu.RLock()
	defer ps.mu.RUnlock()
	return append([]byte(nil), ps.data.TicketVerifyPub...)
}

func (ps *PeerStore) ListenPort() int {
	ps.mu.RLock()
	defer ps.mu.RUnlock()
	return ps.data.ListenPort
}

func (ps *PeerStore) PutPeer(peer CachedPeer) {
	if peer.MachineID == "" {
		return
	}
	ps.mu.Lock()
	ps.data.Peers[peer.MachineID] = peer
	snapshot := ps.cloneLocked()
	ps.mu.Unlock()
	_ = ps.save(snapshot)
}

func (ps *PeerStore) GetPeer(id c.MachineID) (CachedPeer, bool) {
	ps.mu.RLock()
	defer ps.mu.RUnlock()
	p, ok := ps.data.Peers[id]
	return p, ok
}

// DeletePeer removes peer from the offline cache and atomically persists peers.json.
func (ps *PeerStore) DeletePeer(id c.MachineID) {
	if id == "" {
		return
	}
	ps.mu.Lock()
	if _, ok := ps.data.Peers[id]; !ok {
		ps.mu.Unlock()
		return
	}
	delete(ps.data.Peers, id)
	snapshot := ps.cloneLocked()
	ps.mu.Unlock()
	_ = ps.save(snapshot)
}

func (ps *PeerStore) AllPeers() []CachedPeer {
	ps.mu.RLock()
	defer ps.mu.RUnlock()
	out := make([]CachedPeer, 0, len(ps.data.Peers))
	for _, p := range ps.data.Peers {
		out = append(out, p)
	}
	return out
}

func (ps *PeerStore) cloneLocked() peerStoreFile {
	cp := peerStoreFile{
		ListenPort:      ps.data.ListenPort,
		TicketVerifyPub: append([]byte(nil), ps.data.TicketVerifyPub...),
		Peers:           make(map[c.MachineID]CachedPeer, len(ps.data.Peers)),
	}
	for k, v := range ps.data.Peers {
		cp.Peers[k] = v
	}
	return cp
}

func (ps *PeerStore) save(data peerStoreFile) error {
	if ps.path == "" {
		return nil
	}
	dir := filepath.Dir(ps.path)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return err
		}
	}
	raw, err := json.MarshalIndent(data, "", "  ")
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".peers-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	_, wErr := tmp.Write(raw)
	cErr := tmp.Close()
	if wErr != nil || cErr != nil {
		_ = os.Remove(tmpName)
		if wErr != nil {
			return wErr
		}
		return cErr
	}
	_ = os.Chmod(tmpName, 0o600)
	if err := os.Rename(tmpName, ps.path); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	return nil
}
