package tunnel

import (
	"context"
	"crypto/ed25519"
	"fmt"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
	"github.com/quic-go/quic-go"
)

// Handlers receives inbound direct peer-to-peer requests authenticated by mTLS
// fingerprint pinning and a broker-signed Ed25519 PeerTicket.
type Handlers struct {
	OnRPC              func(ctx context.Context, peer c.MachineID, req RPCPacket) RPCPacket
	OnFilePush         func(ctx context.Context, peer c.MachineID, hdr FileHeader, stream *quic.Stream) FileHeader
	OnFilePull         func(ctx context.Context, peer c.MachineID, hdr FileHeader, stream *quic.Stream)
	OnConsole          func(ctx context.Context, peer c.MachineID, hdr ConsoleHeader, stream *quic.Stream)
	SendSignal         func(ctx context.Context, msgType c.MsgType, payload any) error
	OnTunnelClosed     func(peer c.MachineID, tid c.TunnelID, reason string)
	AuthorizePeerOffer func(peer c.MachineID) (bool, string)
	OnPeerPolicy       func(peer c.MachineID, peerCertPub ed25519.PublicKey, manifest c.PeerPolicyManifest)
	IsCloudOnline      func() bool
}

// Config configures a machine's P2P tunnel Manager.
type Config struct {
	MachineID       c.MachineID
	MachineName     string
	ListenPort      int
	PeersPath       string
	CertPath        string
	Cert            *EphemeralCert
	IdleTTL         time.Duration
	PunchTimeout    time.Duration
	FailureCooldown time.Duration
	MaxTunnels      int
	STUNServers     []string
	Clock           c.Clock
	Metrics         *c.MetricsRegistry
	Handlers        Handlers
}

type peerTunnel struct {
	id            c.TunnelID
	peer          c.MachineID
	conn          *quic.Conn
	strategy      c.PunchStrategy
	mode          string // "direct" | "offline_direct"
	peerAddr      string
	peerPub       ed25519.PublicKey
	ticket        c.PeerTicket
	establishedAt time.Time

	mu            sync.Mutex
	lastBizActive time.Time
	lastRTTMs     float64

	bytesSent atomic.Int64
	bytesRecv atomic.Int64
	closeOnce sync.Once
}

func (pt *peerTunnel) touchBiz(now time.Time) {
	pt.mu.Lock()
	pt.lastBizActive = now
	pt.mu.Unlock()
}

func (pt *peerTunnel) setRTT(ms float64) {
	pt.mu.Lock()
	pt.lastRTTMs = ms
	pt.mu.Unlock()
}

func (pt *peerTunnel) isIdle(now time.Time, idleTTL time.Duration) bool {
	pt.mu.Lock()
	defer pt.mu.Unlock()
	return now.Sub(pt.lastBizActive) >= idleTTL
}

func (pt *peerTunnel) close(reason string) {
	pt.closeOnce.Do(func() {
		_ = pt.conn.CloseWithError(0, reason)
	})
}

type pendingPlan struct {
	planCh chan c.TunnelPunchPlan
	peer   c.MachineID
}

type allowedIncoming struct {
	peer     c.MachineID
	ticket   c.PeerTicket
	tunnelID c.TunnelID
	strategy c.PunchStrategy
	expires  time.Time
}

// Manager owns the shared UDP socket, QUIC Transport, active peer tunnels,
// failure cooldowns, and offline peers.json store.
type Manager struct {
	cfg   Config
	clock c.Clock
	cert  EphemeralCert
	store *PeerStore
	demux *demuxPacketConn
	tr    *quic.Transport
	ln    *quic.Listener

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu            sync.Mutex
	tunnels       map[c.MachineID]*peerTunnel
	cooldownUntil map[c.MachineID]time.Time
	pendingPlans  map[c.TunnelID]*pendingPlan
	allowedPeers  map[string]allowedIncoming // certSHA256 -> incoming metadata
	revokedPeers  map[c.MachineID]bool       // purged by HandleClose/ClosePeerTunnel until re-authorized by broker
	lanWaiters    map[c.MachineID]chan lanFoundPeer
	inFlight      map[c.MachineID]chan struct{}
	natType       c.NatType
	mappedAddrs   []string
	localAddrs    []string
	stunServers   []string
	closed        bool
}

// Start creates and starts the shared UDP socket, QUIC listener, LAN discovery
// responder, and business-activity idle sweeper.
func Start(parent context.Context, cfg Config) (*Manager, error) {
	if cfg.IdleTTL <= 0 {
		cfg.IdleTTL = c.DefaultTunnelIdleTTL
	}
	if cfg.PunchTimeout <= 0 {
		cfg.PunchTimeout = c.DefaultTunnelPunchTimeout
	}
	if cfg.FailureCooldown <= 0 {
		cfg.FailureCooldown = c.DefaultTunnelFailureCooldown
	}
	if cfg.MaxTunnels <= 0 {
		cfg.MaxTunnels = c.DefaultMaxPeerTunnels
	}
	clk := cfg.Clock
	if clk == nil {
		clk = c.SystemClock{}
	}
	store := NewPeerStore(cfg.PeersPath)
	listenPort := cfg.ListenPort
	if listenPort <= 0 {
		listenPort = store.ListenPort()
	}

	var cert EphemeralCert
	var err error
	if cfg.Cert != nil && len(cfg.Cert.TLSCert.Certificate) > 0 {
		cert = *cfg.Cert
	} else {
		cert, err = LoadOrCreateCert(cfg.CertPath)
		if err != nil {
			return nil, err
		}
	}
	rawConn, err := net.ListenPacket("udp4", fmt.Sprintf("0.0.0.0:%d", listenPort))
	if err != nil && listenPort != 0 {
		rawConn, err = net.ListenPacket("udp4", "0.0.0.0:0")
	}
	if err != nil {
		return nil, fmt.Errorf("tunnel.Start listen udp: %w", err)
	}
	actualPort := rawConn.LocalAddr().(*net.UDPAddr).Port
	store.SetBrokerMeta(actualPort, nil)

	demux := newDemuxPacketConn(rawConn)
	tr := &quic.Transport{Conn: demux}

	ctx, cancel := context.WithCancel(parent)
	m := &Manager{
		cfg:           cfg,
		clock:         clk,
		cert:          cert,
		store:         store,
		demux:         demux,
		tr:            tr,
		ctx:           ctx,
		cancel:        cancel,
		tunnels:       make(map[c.MachineID]*peerTunnel),
		cooldownUntil: make(map[c.MachineID]time.Time),
		pendingPlans:  make(map[c.TunnelID]*pendingPlan),
		allowedPeers:  make(map[string]allowedIncoming),
		revokedPeers:  make(map[c.MachineID]bool),
		lanWaiters:    make(map[c.MachineID]chan lanFoundPeer),
		inFlight:      make(map[c.MachineID]chan struct{}),
		natType:       c.NatUnknown,
		localAddrs:    discoverLocalAddrs(rawConn.LocalAddr()),
		stunServers:   slices.Clone(cfg.STUNServers),
	}

	serverTLS := BuildServerTLSConfig(cert, m.isAllowedIncomingCert)
	ln, err := tr.Listen(serverTLS, m.quicConfig())
	if err != nil {
		_ = demux.Close()
		cancel()
		return nil, fmt.Errorf("tunnel.Start quic listen: %w", err)
	}
	m.ln = ln

	m.wg.Add(3)
	go func() { defer m.wg.Done(); m.acceptLoop(ctx) }()
	go func() { defer m.wg.Done(); m.serveLANDiscovery(ctx) }()
	go func() { defer m.wg.Done(); m.idleSweepLoop(ctx) }()

	return m, nil
}

func (m *Manager) quicConfig() *quic.Config {
	return &quic.Config{
		HandshakeIdleTimeout: 5 * time.Second,
		MaxIdleTimeout:       m.cfg.IdleTTL + 30*time.Second,
		// NAT mapping keepalive; intentionally does NOT refresh lastBizActive.
		KeepAlivePeriod: c.DefaultTunnelKeepalive,
	}
}

// Close shuts down the listener, active tunnels, QUIC transport, and UDP socket.
func (m *Manager) Close() {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.closed = true
	tunnels := make([]*peerTunnel, 0, len(m.tunnels))
	for id, pt := range m.tunnels {
		tunnels = append(tunnels, pt)
		delete(m.tunnels, id)
	}
	m.mu.Unlock()

	for _, pt := range tunnels {
		pt.close("manager shutdown")
	}
	m.cancel()
	if m.ln != nil {
		_ = m.ln.Close()
	}
	_ = m.demux.Close()
	if m.tr != nil {
		_ = m.tr.Close()
	}
	m.wg.Wait()
}

// CertFingerprint returns the hex SHA-256 fingerprint of this daemon's ephemeral cert.
func (m *Manager) CertFingerprint() string { return m.cert.Fingerprint }

// ListenAddr returns the bound UDP address.
func (m *Manager) ListenAddr() net.Addr { return m.demux.LocalAddr() }

func (m *Manager) listenAddrStr() string { return m.demux.LocalAddr().String() }

// SetBrokerWelcome persists broker's ticket verification public key and STUN list.
func (m *Manager) SetBrokerWelcome(stunServers []string, verifyPub []byte, idleSeconds int) {
	port := m.demux.LocalAddr().(*net.UDPAddr).Port
	m.store.SetBrokerMeta(port, verifyPub)
	m.mu.Lock()
	if len(stunServers) > 0 {
		m.stunServers = slices.Clone(stunServers)
	}
	if idleSeconds > 0 {
		m.cfg.IdleTTL = time.Duration(idleSeconds) * time.Second
	}
	m.mu.Unlock()
}

// BuildNatReport probes configured STUN servers and returns a TunnelNatReport.
func (m *Manager) BuildNatReport(ctx context.Context) c.TunnelNatReport {
	m.mu.Lock()
	servers := slices.Clone(m.stunServers)
	m.mu.Unlock()

	nat, mapped, local := ProbeNAT(ctx, m.demux, servers)
	m.mu.Lock()
	m.natType = nat
	m.mappedAddrs = slices.Clone(mapped)
	m.localAddrs = slices.Clone(local)
	m.mu.Unlock()

	return c.TunnelNatReport{
		Machine:       m.cfg.MachineID,
		NatType:       nat,
		MappedAddrs:   mapped,
		LocalAddrs:    local,
		CertSHA256:    m.cert.Fingerprint,
		UpdatedAtUnix: m.clock.Now().Unix(),
	}
}

// HasActiveTunnel reports whether a live direct tunnel exists to peer.
func (m *Manager) HasActiveTunnel(peer c.MachineID) bool {
	return m.getActive(peer) != nil
}

// HasActiveTunnelForUser reports whether a live direct tunnel exists to peer
// whose broker-signed ticket belongs to user (or when user is empty for local sessions).
func (m *Manager) HasActiveTunnelForUser(peer c.MachineID, user c.UserID) bool {
	pt := m.getActive(peer)
	if pt == nil {
		return false
	}
	if user != "" && pt.ticket.OnBehalfOf != user {
		return false
	}
	return true
}

// TicketOnBehalfOf returns the user ID bound to this tunnel's capability ticket.
func (pt *peerTunnel) TicketOnBehalfOf() c.UserID {
	if pt == nil {
		return ""
	}
	return pt.ticket.OnBehalfOf
}

func (m *Manager) getActive(peer c.MachineID) *peerTunnel {
	m.mu.Lock()
	defer m.mu.Unlock()
	pt := m.tunnels[peer]
	if pt == nil {
		return nil
	}
	if pt.conn.Context().Err() != nil {
		delete(m.tunnels, peer)
		return nil
	}
	return pt
}

// ActiveTunnels returns credential-free status snapshots of all live tunnels.
func (m *Manager) ActiveTunnels() []c.TunnelStatusItem {
	now := m.clock.Now()
	m.mu.Lock()
	idle := m.cfg.IdleTTL
	out := make([]c.TunnelStatusItem, 0, len(m.tunnels))
	for _, pt := range m.tunnels {
		if pt.conn.Context().Err() != nil {
			continue
		}
		pt.mu.Lock()
		lastBiz := pt.lastBizActive
		rtt := pt.lastRTTMs
		pt.mu.Unlock()
		left := int(idle.Seconds() - now.Sub(lastBiz).Seconds())
		if left < 0 {
			left = 0
		}
		out = append(out, c.TunnelStatusItem{
			TunnelID:      pt.id,
			LocalMachine:  m.cfg.MachineID,
			PeerMachine:   pt.peer,
			PeerAddr:      pt.peerAddr,
			Strategy:      pt.strategy,
			Mode:          pt.mode,
			IdleSeconds:   int(idle.Seconds()),
			IdleLeftSecs:  left,
			BytesSent:     pt.bytesSent.Load(),
			BytesRecv:     pt.bytesRecv.Load(),
			LastRTTMs:     rtt,
			EstablishedAt: pt.establishedAt,
			LastBizActive: lastBiz,
		})
	}
	m.mu.Unlock()
	return out
}

// SweepIdle closes tunnels whose last business activity exceeds IdleTTL.
// UDP NAT keepalives do NOT refresh lastBizActive.
func (m *Manager) SweepIdle() int {
	now := m.clock.Now()
	m.mu.Lock()
	idle := m.cfg.IdleTTL
	var stale []*peerTunnel
	for peer, pt := range m.tunnels {
		if pt.conn.Context().Err() != nil || pt.isIdle(now, idle) {
			stale = append(stale, pt)
			delete(m.tunnels, peer)
		}
	}
	m.mu.Unlock()
	for _, pt := range stale {
		pt.close("idle timeout")
		if m.cfg.Handlers.OnTunnelClosed != nil {
			m.cfg.Handlers.OnTunnelClosed(pt.peer, pt.id, "idle timeout")
		}
	}
	return len(stale)
}

func (m *Manager) idleSweepLoop(ctx context.Context) {
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.SweepIdle()
		}
	}
}

func (m *Manager) inCooldown(peer c.MachineID) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	until, ok := m.cooldownUntil[peer]
	if !ok {
		return false
	}
	if m.clock.Now().After(until) {
		delete(m.cooldownUntil, peer)
		return false
	}
	return true
}

func (m *Manager) markCooldown(peer c.MachineID) {
	m.mu.Lock()
	m.cooldownUntil[peer] = m.clock.Now().Add(m.cfg.FailureCooldown)
	m.mu.Unlock()
}

func (m *Manager) isAllowedIncomingCert(fp string) bool {
	now := m.clock.Now()
	m.mu.Lock()
	ai, ok := m.allowedPeers[fp]
	if ok && !now.After(ai.expires) {
		revoked := m.revokedPeers[ai.peer]
		m.mu.Unlock()
		return !revoked
	}
	if ok {
		delete(m.allowedPeers, fp)
	}
	m.mu.Unlock()

	// Offline rediscovery fallback is ONLY permitted when cloud signaling is offline,
	// so revoked or ACL-narrowed peers cannot bypass cloud policy via cached 24h tickets.
	if m.cfg.Handlers.IsCloudOnline != nil && m.cfg.Handlers.IsCloudOnline() {
		return false
	}
	pub := ed25519.PublicKey(m.store.TicketVerifyPub())
	if len(pub) != ed25519.PublicKeySize {
		return false
	}
	for _, p := range m.store.AllPeers() {
		if p.CertSHA256 != fp {
			continue
		}
		m.mu.Lock()
		revoked := m.revokedPeers[p.MachineID]
		m.mu.Unlock()
		if revoked {
			continue
		}
		if c.VerifyPeerTicket(pub, p.Ticket, now) == nil {
			return true
		}
	}
	return false
}

func (m *Manager) registerTunnel(peer c.MachineID, tid c.TunnelID, conn *quic.Conn, strategy c.PunchStrategy, mode string, tk c.PeerTicket) *peerTunnel {
	var peerPub ed25519.PublicKey
	if state := conn.ConnectionState(); len(state.TLS.PeerCertificates) > 0 {
		if pub, err := ExtractCertEd25519PubKey(state.TLS.PeerCertificates[0].Raw); err == nil {
			peerPub = pub
		}
	}
	now := m.clock.Now()
	pt := &peerTunnel{
		id:            tid,
		peer:          peer,
		conn:          conn,
		strategy:      strategy,
		mode:          mode,
		peerAddr:      conn.RemoteAddr().String(),
		peerPub:       peerPub,
		ticket:        tk,
		establishedAt: now,
		lastBizActive: now,
	}
	var evicted *peerTunnel
	m.mu.Lock()
	old := m.tunnels[peer]
	if old == nil && m.cfg.MaxTunnels > 0 && len(m.tunnels) >= m.cfg.MaxTunnels {
		var oldestPeer c.MachineID
		var oldestTime time.Time
		for p, cur := range m.tunnels {
			cur.mu.Lock()
			t := cur.lastBizActive
			cur.mu.Unlock()
			if oldestPeer == "" || t.Before(oldestTime) {
				oldestPeer = p
				oldestTime = t
			}
		}
		if oldestPeer != "" {
			evicted = m.tunnels[oldestPeer]
			delete(m.tunnels, oldestPeer)
		}
	}
	m.tunnels[peer] = pt
	delete(m.cooldownUntil, peer)
	m.mu.Unlock()
	if old != nil {
		old.close("replaced")
	}
	if evicted != nil {
		evicted.close("max tunnels evicted")
	}

	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		m.serveConnStreams(pt)
	}()
	return pt
}

// ClosePeerTunnel closes any active tunnel to peer, purges its cached offline
// ticket, and blocks cached reconnects until broker signaling re-authorizes it.
func (m *Manager) ClosePeerTunnel(peer c.MachineID, reason string) {
	if peer == "" {
		return
	}
	m.mu.Lock()
	var victim *peerTunnel
	if pt := m.tunnels[peer]; pt != nil {
		victim = pt
		delete(m.tunnels, peer)
	}
	for fp, ai := range m.allowedPeers {
		if ai.peer == peer {
			delete(m.allowedPeers, fp)
		}
	}
	m.revokedPeers[peer] = true
	m.mu.Unlock()
	m.store.DeletePeer(peer)
	if victim != nil {
		victim.close(reason)
	}
}

// HandleClose closes any active direct tunnel matching TunnelID or Peer and
// purges persisted peer tickets so revoked/narrowed peers cannot re-dial.
func (m *Manager) HandleClose(msg c.TunnelClose) {
	m.mu.Lock()
	var victims []*peerTunnel
	var purgePeers []c.MachineID
	for peer, pt := range m.tunnels {
		if (msg.TunnelID != "" && pt.id == msg.TunnelID) || (msg.Peer != "" && peer == msg.Peer) {
			victims = append(victims, pt)
			delete(m.tunnels, peer)
			purgePeers = append(purgePeers, peer)
		}
	}
	if msg.Peer != "" && !slices.Contains(purgePeers, msg.Peer) {
		purgePeers = append(purgePeers, msg.Peer)
	}
	for _, peer := range purgePeers {
		m.revokedPeers[peer] = true
		for fp, ai := range m.allowedPeers {
			if ai.peer == peer {
				delete(m.allowedPeers, fp)
			}
		}
	}
	m.mu.Unlock()
	for _, peer := range purgePeers {
		m.store.DeletePeer(peer)
	}
	for _, pt := range victims {
		pt.close(msg.Reason)
	}
}
