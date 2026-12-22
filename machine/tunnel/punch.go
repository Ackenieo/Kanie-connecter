package tunnel

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
)

const (
	punchInterval        = 100 * time.Millisecond
	portPredictionRadius = 8
)

func buildPunchPacket(tid c.TunnelID, isAck bool) []byte {
	kind := byte('P')
	if isAck {
		kind = 'A'
	}
	idBytes := []byte(tid)
	pkt := make([]byte, len(punchMagic)+1+len(idBytes))
	copy(pkt, punchMagic)
	pkt[len(punchMagic)] = kind
	copy(pkt[len(punchMagic)+1:], idBytes)
	return pkt
}

func parsePunchPacket(data []byte) (tid c.TunnelID, isAck bool, ok bool) {
	if len(data) <= len(punchMagic)+1 || !bytes.Equal(data[:len(punchMagic)], punchMagic) {
		return "", false, false
	}
	k := data[len(punchMagic)]
	if k != 'P' && k != 'A' {
		return "", false, false
	}
	return c.TunnelID(string(data[len(punchMagic)+1:])), k == 'A', true
}

func expandCandidates(strategy c.PunchStrategy, peerAddrs, peerLocalAddrs []string) []*net.UDPAddr {
	seen := make(map[string]struct{})
	var out []*net.UDPAddr
	add := func(raw string) {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			return
		}
		ua, err := net.ResolveUDPAddr("udp", raw)
		if err != nil || ua.Port <= 0 || ua.Port > 65535 {
			return
		}
		key := ua.String()
		if _, dup := seen[key]; dup {
			return
		}
		seen[key] = struct{}{}
		out = append(out, ua)
	}

	// Prefer LAN candidates first for minimal latency.
	for _, a := range peerLocalAddrs {
		add(a)
	}
	if strategy == c.StrategyLANDirect {
		for _, a := range peerAddrs {
			add(a)
		}
		return out
	}
	for _, a := range peerAddrs {
		add(a)
		if strategy == c.StrategyPortPrediction {
			host, portStr, err := net.SplitHostPort(a)
			if err == nil {
				if port, err := strconv.Atoi(portStr); err == nil {
					for delta := -portPredictionRadius; delta <= portPredictionRadius; delta++ {
						if delta == 0 {
							continue
						}
						np := port + delta
						if np > 0 && np <= 65535 {
							add(net.JoinHostPort(host, strconv.Itoa(np)))
						}
					}
				}
			}
		}
	}
	return out
}

// PunchUDP concurrently sends UDP probe packets to peer candidates over the
// shared demuxPacketConn and returns the first confirmed peer UDP address.
func PunchUDP(
	ctx context.Context,
	d *demuxPacketConn,
	tid c.TunnelID,
	strategy c.PunchStrategy,
	peerAddrs, peerLocalAddrs []string,
	timeout time.Duration,
) (*net.UDPAddr, error) {
	if strategy == c.StrategySkip {
		return nil, fmt.Errorf("punch skipped")
	}
	if timeout <= 0 {
		timeout = c.DefaultTunnelPunchTimeout
	}
	candidates := expandCandidates(strategy, peerAddrs, peerLocalAddrs)
	if len(candidates) == 0 {
		return nil, fmt.Errorf("no punch candidates")
	}

	probe := buildPunchPacket(tid, false)
	ack := buildPunchPacket(tid, true)
	sendAll := func() {
		for _, cand := range candidates {
			// Best-effort UDP punch packet.
			_ = d.WriteRaw(probe, cand)
		}
	}

	pCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	sendAll()
	ticker := time.NewTicker(punchInterval)
	defer ticker.Stop()

	for {
		select {
		case pkt := <-d.punchCh:
			gotID, isAck, ok := parsePunchPacket(pkt.data)
			if !ok || gotID != tid {
				continue
			}
			ua, ok := pkt.addr.(*net.UDPAddr)
			if !ok {
				continue
			}
			if !isAck {
				_ = d.WriteRaw(ack, ua)
			}
			return ua, nil
		case <-ticker.C:
			sendAll()
		case <-d.closedCh:
			return nil, net.ErrClosed
		case <-pCtx.Done():
			return nil, fmt.Errorf("udp punch timeout after %s", timeout)
		}
	}
}
