package tunnel

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"net"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
)

type lanDiscoveryMsg struct {
	Kind       string       `json:"kind"` // "probe" | "reply"
	From       c.MachineID  `json:"from"`
	Target     c.MachineID  `json:"target,omitempty"`
	CertSHA256 string       `json:"cert_sha256"`
	ListenAddr string       `json:"listen_addr,omitempty"`
	Ticket     c.PeerTicket `json:"ticket,omitempty"`
}

func (m *Manager) serveLANDiscovery(ctx context.Context) {
	for {
		select {
		case pkt := <-m.demux.lanCh:
			if len(pkt.data) <= len(lanDiscMagic) || !bytes.Equal(pkt.data[:len(lanDiscMagic)], lanDiscMagic) {
				continue
			}
			var msg lanDiscoveryMsg
			if json.Unmarshal(pkt.data[len(lanDiscMagic):], &msg) != nil {
				continue
			}
			if msg.Kind == "probe" {
				if msg.Target != "" && msg.Target != m.cfg.MachineID {
					continue
				}
				reply := lanDiscoveryMsg{
					Kind:       "reply",
					From:       m.cfg.MachineID,
					CertSHA256: m.cert.Fingerprint,
					ListenAddr: m.listenAddrStr(),
				}
				raw, err := json.Marshal(reply)
				if err != nil {
					continue
				}
				out := make([]byte, len(lanDiscMagic)+len(raw))
				copy(out, lanDiscMagic)
				copy(out[len(lanDiscMagic):], raw)
				_ = m.demux.WriteRaw(out, pkt.addr)
			} else if msg.Kind == "reply" && msg.From != "" {
				m.deliverLANDiscoveryReply(msg, pkt.addr)
			}
		case <-ctx.Done():
			return
		case <-m.demux.closedCh:
			return
		}
	}
}

func (m *Manager) deliverLANDiscoveryReply(msg lanDiscoveryMsg, from net.Addr) {
	m.mu.Lock()
	ch := m.lanWaiters[msg.From]
	m.mu.Unlock()
	if ch == nil {
		return
	}
	ua, ok := from.(*net.UDPAddr)
	if !ok {
		return
	}
	select {
	case ch <- lanFoundPeer{addr: ua, certSHA256: msg.CertSHA256}:
	default:
	}
}

type lanFoundPeer struct {
	addr       *net.UDPAddr
	certSHA256 string
}

// discoverLANPeer broadcasts a lightweight UDP probe on local subnets (and
// optionally cached ports) to rediscover a cached peer whose DHCP LAN IP changed.
func (m *Manager) discoverLANPeer(ctx context.Context, target c.MachineID, cached CachedPeer) (*net.UDPAddr, error) {
	pub := ed25519.PublicKey(m.store.TicketVerifyPub())
	if err := c.VerifyPeerTicket(pub, cached.Ticket, m.clock.Now()); err != nil {
		return nil, err
	}
	probeRaw, err := json.Marshal(lanDiscoveryMsg{
		Kind:       "probe",
		From:       m.cfg.MachineID,
		Target:     target,
		CertSHA256: m.cert.Fingerprint,
		Ticket:     cached.Ticket,
	})
	if err != nil {
		return nil, err
	}
	pkt := make([]byte, len(lanDiscMagic)+len(probeRaw))
	copy(pkt, lanDiscMagic)
	copy(pkt[len(lanDiscMagic):], probeRaw)

	ch := make(chan lanFoundPeer, 4)
	m.mu.Lock()
	m.lanWaiters[target] = ch
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		delete(m.lanWaiters, target)
		m.mu.Unlock()
	}()

	ports := collectCandidatePorts(cached)
	for _, port := range ports {
		// Broadcast on IPv4 limited broadcast address and loopback.
		_ = m.demux.WriteRaw(pkt, &net.UDPAddr{IP: net.IPv4bcast, Port: port})
		_ = m.demux.WriteRaw(pkt, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: port})
	}

	dCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()
	for {
		select {
		case found := <-ch:
			if found.certSHA256 == cached.CertSHA256 {
				return found.addr, nil
			}
		case <-dCtx.Done():
			return nil, dCtx.Err()
		}
	}
}

func collectCandidatePorts(cached CachedPeer) []int {
	seen := make(map[int]bool)
	var out []int
	add := func(addr string) {
		if ua, err := net.ResolveUDPAddr("udp", addr); err == nil && ua.Port > 0 {
			if !seen[ua.Port] {
				seen[ua.Port] = true
				out = append(out, ua.Port)
			}
		}
	}
	for _, a := range cached.LANAddrs {
		add(a)
	}
	if cached.LastPublicAddr != "" {
		add(cached.LastPublicAddr)
	}
	return out
}
