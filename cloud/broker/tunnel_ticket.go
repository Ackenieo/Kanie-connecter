package broker

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"net"
	"strings"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
)

type ticketSigner struct {
	keyID string
	pub   ed25519.PublicKey
	priv  ed25519.PrivateKey
}

func newTicketSigner() *ticketSigner {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		panic("broker: ed25519 keygen failed: " + err.Error())
	}
	sum := sha256.Sum256(pub)
	return &ticketSigner{
		keyID: "tkk_" + hex.EncodeToString(sum[:6]),
		pub:   pub,
		priv:  priv,
	}
}

func (ts *ticketSigner) sign(
	from, to c.MachineID,
	onBehalfOf c.UserID,
	peerCertSHA string,
	allowedTools []string,
	allowFileTransfer, allowConsole bool,
	now time.Time,
	ttl time.Duration,
) (c.PeerTicket, error) {
	if ttl <= 0 {
		ttl = c.DefaultOfflineTicketTTL
	}
	rawID := make([]byte, 8)
	_, _ = rand.Read(rawID)
	tk := c.PeerTicket{
		TicketID:          "tk_" + hex.EncodeToString(rawID),
		IssuerKeyID:       ts.keyID,
		FromMachine:       from,
		ToMachine:         to,
		OnBehalfOf:        onBehalfOf,
		PeerCertSHA256:    peerCertSHA,
		AllowedTools:      allowedTools,
		AllowFileTransfer: allowFileTransfer,
		AllowConsole:      allowConsole,
		IssuedAt:          now.UTC(),
		ExpiresAt:         now.UTC().Add(ttl),
	}
	return c.SignPeerTicket(ts.priv, tk)
}

func detectSameLAN(a, b c.TunnelNatReport) bool {
	samePublicIP := false
	if len(a.MappedAddrs) > 0 && len(b.MappedAddrs) > 0 {
		aIP := extractHostIP(a.MappedAddrs[0])
		bIP := extractHostIP(b.MappedAddrs[0])
		samePublicIP = aIP != nil && bIP != nil && aIP.Equal(bIP)
	}
	if samePublicIP && len(a.LocalAddrs) > 0 && len(b.LocalAddrs) > 0 {
		for _, la := range a.LocalAddrs {
			ipA := extractHostIP(la)
			if ipA == nil || !isPrivateOrLoopback(ipA) {
				continue
			}
			for _, lb := range b.LocalAddrs {
				ipB := extractHostIP(lb)
				if ipB == nil || !isPrivateOrLoopback(ipB) {
					continue
				}
				if sameRFC1918Block(ipA, ipB) || (ipA.IsLoopback() && ipB.IsLoopback()) {
					return true
				}
			}
		}
	}
	mappedMissing := len(a.MappedAddrs) == 0 || len(b.MappedAddrs) == 0
	for _, la := range a.LocalAddrs {
		ipA := extractHostIP(la)
		if ipA == nil {
			continue
		}
		for _, lb := range b.LocalAddrs {
			ipB := extractHostIP(lb)
			if ipB == nil {
				continue
			}
			if ipA.IsLoopback() && ipB.IsLoopback() {
				return true
			}
			if sameCampusPrivateSubnet(ipA, ipB, mappedMissing) {
				return true
			}
		}
	}
	return false
}

func sameRFC1918Block(a, b net.IP) bool {
	a4, b4 := a.To4(), b.To4()
	if a4 == nil || b4 == nil {
		return false
	}
	switch {
	case a4[0] == 10 && b4[0] == 10:
		return true
	case a4[0] == 172 && a4[1] >= 16 && a4[1] <= 31 && b4[0] == 172 && b4[1] >= 16 && b4[1] <= 31:
		return true
	case a4[0] == 192 && a4[1] == 168 && b4[0] == 192 && b4[1] == 168:
		return true
	default:
		return false
	}
}

func sameCampusPrivateSubnet(a, b net.IP, allow192Slash24 bool) bool {
	a4, b4 := a.To4(), b.To4()
	if a4 == nil || b4 == nil {
		return false
	}
	// Campus/enterprise VLANs commonly route within 10.x/12 or 172.16.x/16 even when
	// proxy split-tunneling gives peers different public egress IPs or STUN is blocked.
	if a4[0] == 10 && b4[0] == 10 && (a4[1]&0xF0) == (b4[1]&0xF0) {
		return true
	}
	if a4[0] == 172 && a4[1] >= 16 && a4[1] <= 31 && b4[0] == 172 && b4[1] == a4[1] {
		return true
	}
	if allow192Slash24 && a4[0] == 192 && a4[1] == 168 && b4[0] == 192 && b4[1] == 168 && a4[2] == b4[2] {
		return true
	}
	return false
}

func extractHostIP(addr string) net.IP {
	host, _, err := net.SplitHostPort(strings.TrimSpace(addr))
	if err != nil {
		return net.ParseIP(strings.TrimSpace(addr))
	}
	return net.ParseIP(host)
}

func isPrivateOrLoopback(ip net.IP) bool {
	return ip.IsPrivate() || ip.IsLoopback() || ip.IsLinkLocalUnicast()
}
