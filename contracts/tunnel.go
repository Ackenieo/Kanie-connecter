package contracts

import (
	"crypto/ed25519"
	"encoding/json"
	"slices"
	"time"
)

// NatType classifies a machine's observed NAT behavior via STUN probing.
type NatType string

const (
	NatOpen      NatType = "open"
	NatCone      NatType = "cone"
	NatSymmetric NatType = "symmetric"
	NatUnknown   NatType = "unknown"
)

// PunchStrategy selects how two peers attempt to establish a direct UDP tunnel.
type PunchStrategy string

const (
	StrategyLANDirect      PunchStrategy = "lan_direct"
	StrategyDirectExchange PunchStrategy = "direct_exchange"
	StrategyPortPrediction PunchStrategy = "port_prediction"
	StrategySkip           PunchStrategy = "skip"
)

// Default P2P tunnel lifecycle timings and bounds.
const (
	DefaultTunnelIdleTTL         = 5 * time.Minute
	DefaultTunnelPunchTimeout    = 2500 * time.Millisecond
	DefaultTunnelFailureCooldown = 5 * time.Minute
	DefaultTunnelKeepalive       = 25 * time.Second
	DefaultMaxPeerTunnels        = 16
	DefaultOfflineTicketTTL      = 24 * time.Hour
	DefaultSTUNPortPrimary       = 3478
	DefaultSTUNPortSecondary     = 3479
)

// SelectPunchStrategy chooses the NAT traversal strategy for a pair of peers.
// Symmetric+Symmetric or unknown NAT pairs skip hole punching immediately so
// traffic falls back to the cloud relay with zero extra latency.
func SelectPunchStrategy(aNat, bNat NatType, sameLAN bool) PunchStrategy {
	if sameLAN {
		return StrategyLANDirect
	}
	if aNat == NatUnknown || bNat == NatUnknown || aNat == "" || bNat == "" {
		return StrategySkip
	}
	aEasy := aNat == NatOpen || aNat == NatCone
	bEasy := bNat == NatOpen || bNat == NatCone
	if aEasy && bEasy {
		return StrategyDirectExchange
	}
	if aNat == NatSymmetric && bNat == NatSymmetric {
		return StrategySkip
	}
	return StrategyPortPrediction
}

// PeerTicket is a broker-signed Ed25519 capability ticket authorizing direct
// peer-to-peer communication between FromMachine and ToMachine.
type PeerTicket struct {
	TicketID          string    `json:"ticket_id"`
	IssuerKeyID       string    `json:"issuer_key_id"`
	FromMachine       MachineID `json:"from_machine"`
	ToMachine         MachineID `json:"to_machine"`
	OnBehalfOf        UserID    `json:"on_behalf_of"`
	PeerCertSHA256    string    `json:"peer_cert_sha256"`
	AllowedTools      []string  `json:"allowed_tools,omitempty"`
	AllowFileTransfer bool      `json:"allow_file_transfer"`
	AllowConsole      bool      `json:"allow_console"`
	IssuedAt          time.Time `json:"issued_at"`
	ExpiresAt         time.Time `json:"expires_at"`
	Signature         []byte    `json:"signature,omitempty"`
}

type peerTicketPayload struct {
	TicketID          string    `json:"ticket_id"`
	IssuerKeyID       string    `json:"issuer_key_id"`
	FromMachine       MachineID `json:"from_machine"`
	ToMachine         MachineID `json:"to_machine"`
	OnBehalfOf        UserID    `json:"on_behalf_of"`
	PeerCertSHA256    string    `json:"peer_cert_sha256"`
	AllowedTools      []string  `json:"allowed_tools,omitempty"`
	AllowFileTransfer bool      `json:"allow_file_transfer"`
	AllowConsole      bool      `json:"allow_console"`
	IssuedAt          int64     `json:"issued_at"`
	ExpiresAt         int64     `json:"expires_at"`
}

// CanonicalBytes serializes the unsigned ticket fields deterministically.
func (t PeerTicket) CanonicalBytes() ([]byte, error) {
	tools := slices.Clone(t.AllowedTools)
	slices.Sort(tools)
	return json.Marshal(peerTicketPayload{
		TicketID:          t.TicketID,
		IssuerKeyID:       t.IssuerKeyID,
		FromMachine:       t.FromMachine,
		ToMachine:         t.ToMachine,
		OnBehalfOf:        t.OnBehalfOf,
		PeerCertSHA256:    t.PeerCertSHA256,
		AllowedTools:      tools,
		AllowFileTransfer: t.AllowFileTransfer,
		AllowConsole:      t.AllowConsole,
		IssuedAt:          t.IssuedAt.UTC().Unix(),
		ExpiresAt:         t.ExpiresAt.UTC().Unix(),
	})
}

// SignPeerTicket signs t using an Ed25519 private key.
func SignPeerTicket(priv ed25519.PrivateKey, t PeerTicket) (PeerTicket, error) {
	raw, err := t.CanonicalBytes()
	if err != nil {
		return PeerTicket{}, Errorf(CodeInternal, "encode peer ticket: %v", err)
	}
	t.Signature = ed25519.Sign(priv, raw)
	return t, nil
}

// VerifyPeerTicket checks signature integrity and expiry at now.
func VerifyPeerTicket(pub ed25519.PublicKey, t PeerTicket, now time.Time) error {
	if len(pub) != ed25519.PublicKeySize {
		return Errorf(CodeUnauthenticated, "invalid ticket verify key")
	}
	if len(t.Signature) != ed25519.SignatureSize {
		return Errorf(CodeUnauthenticated, "missing or invalid ticket signature")
	}
	if now.UTC().After(t.ExpiresAt.UTC()) {
		return Errorf(CodeUnauthenticated, "peer ticket expired")
	}
	raw, err := t.CanonicalBytes()
	if err != nil {
		return Errorf(CodeInternal, "encode peer ticket: %v", err)
	}
	if !ed25519.Verify(pub, raw, t.Signature) {
		return Errorf(CodeUnauthenticated, "peer ticket signature mismatch")
	}
	return nil
}

// AllowsTool reports whether the ticket authorizes invoking tool directly.
func (t PeerTicket) AllowsTool(tool string) bool {
	return slices.Contains(t.AllowedTools, "*") || slices.Contains(t.AllowedTools, tool)
}

// TunnelNatReport publishes a machine's NAT classification, UDP candidates,
// and ephemeral TLS certificate fingerprint over the control channel.
type TunnelNatReport struct {
	Machine       MachineID `json:"machine"`
	NatType       NatType   `json:"nat_type"`
	MappedAddrs   []string  `json:"mapped_addrs,omitempty"`
	LocalAddrs    []string  `json:"local_addrs,omitempty"`
	CertSHA256    string    `json:"cert_sha256"`
	UpdatedAtUnix int64     `json:"updated_at_unix,omitempty"`
}

// TunnelOpenRequest asks the cloud broker to authorize and coordinate a direct tunnel.
type TunnelOpenRequest struct {
	TunnelID TunnelID   `json:"tunnel_id"`
	Target   MachineID  `json:"target"`
	Origin   CallOrigin `json:"origin,omitempty"`
	Task     TaskID     `json:"task,omitempty"`
	Epoch    int64      `json:"epoch,omitempty"`
}

// TunnelOffer asks the target machine to confirm readiness for direct punching.
type TunnelOffer struct {
	TunnelID       TunnelID   `json:"tunnel_id"`
	Caller         MachineID  `json:"caller"`
	OnBehalfOf     UserID     `json:"on_behalf_of"`
	PeerCertSHA256 string     `json:"peer_cert_sha256"`
	PeerNatType    NatType    `json:"peer_nat_type"`
	PeerAddrs      []string   `json:"peer_addrs,omitempty"`
	PeerLocalAddrs []string   `json:"peer_local_addrs,omitempty"`
	Ticket         PeerTicket `json:"ticket"`
}

// TunnelAnswer returns the target machine's latest NAT candidates and cert fingerprint.
type TunnelAnswer struct {
	TunnelID   TunnelID `json:"tunnel_id"`
	Accepted   bool     `json:"accepted"`
	Reason     string   `json:"reason,omitempty"`
	NatType    NatType  `json:"nat_type,omitempty"`
	Mapped     []string `json:"mapped_addrs,omitempty"`
	Local      []string `json:"local_addrs,omitempty"`
	CertSHA256 string   `json:"cert_sha256,omitempty"`
}

// TunnelPunchPlan instructs each peer simultaneously how to punch directly.
type TunnelPunchPlan struct {
	TunnelID       TunnelID      `json:"tunnel_id"`
	Peer           MachineID     `json:"peer"`
	Role           string        `json:"role"` // "initiator" | "responder"
	Strategy       PunchStrategy `json:"strategy"`
	PeerAddrs      []string      `json:"peer_addrs,omitempty"`
	PeerLocalAddrs []string      `json:"peer_local_addrs,omitempty"`
	PeerCertSHA256 string        `json:"peer_cert_sha256,omitempty"`
	TimeoutMS      int           `json:"timeout_ms"`
	IdleSeconds    int           `json:"idle_seconds"`
	Ticket         PeerTicket    `json:"ticket"`
	SkipReason     string        `json:"skip_reason,omitempty"`
}

// TunnelPunchResult reports whether punching succeeded or fell back to cloud relay.
type TunnelPunchResult struct {
	TunnelID   TunnelID      `json:"tunnel_id"`
	Peer       MachineID     `json:"peer"`
	Success    bool          `json:"success"`
	DirectAddr string        `json:"direct_addr,omitempty"`
	Strategy   PunchStrategy `json:"strategy,omitempty"`
	RTTMs      float64       `json:"rtt_ms,omitempty"`
	Error      string        `json:"error,omitempty"`
}

// TunnelClose notifies a peer to immediately close a direct tunnel (revoke / ACL change).
type TunnelClose struct {
	TunnelID TunnelID  `json:"tunnel_id,omitempty"`
	Peer     MachineID `json:"peer,omitempty"`
	Reason   string    `json:"reason"`
}

// TunnelAuditReport carries asynchronous summarized audit info for direct calls/transfers.
type TunnelAuditReport struct {
	TunnelID   TunnelID  `json:"tunnel_id"`
	Peer       MachineID `json:"peer"`
	OnBehalfOf UserID    `json:"on_behalf_of"`
	Kind       AuditKind `json:"kind"` // AuditTunnelCall | AuditTunnelXfer
	Tool       string    `json:"tool,omitempty"`
	Bytes      int64     `json:"bytes,omitempty"`
	LatencyMs  float64   `json:"latency_ms,omitempty"`
	Allowed    bool      `json:"allowed"`
	Code       Code      `json:"code,omitempty"`
	Detail     string    `json:"detail,omitempty"`
}

// TunnelStatusItem is a credential-free snapshot of one active P2P tunnel.
type TunnelStatusItem struct {
	TunnelID      TunnelID      `json:"tunnel_id"`
	LocalMachine  MachineID     `json:"local_machine,omitempty"`
	PeerMachine   MachineID     `json:"peer_machine"`
	PeerAddr      string        `json:"peer_addr,omitempty"`
	Strategy      PunchStrategy `json:"strategy,omitempty"`
	Mode          string        `json:"mode"` // "direct" | "offline_direct" | "relayed"
	IdleSeconds   int           `json:"idle_seconds"`
	IdleLeftSecs  int           `json:"idle_left_seconds"`
	BytesSent     int64         `json:"bytes_sent"`
	BytesRecv     int64         `json:"bytes_recv"`
	LastRTTMs     float64       `json:"last_rtt_ms"`
	EstablishedAt time.Time     `json:"established_at"`
	LastBizActive time.Time     `json:"last_biz_active"`
}
