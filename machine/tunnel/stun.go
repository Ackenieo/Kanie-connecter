package tunnel

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"net"
	"strings"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
)

const (
	stunBindingRequest  uint16 = 0x0001
	stunBindingResponse uint16 = 0x0101
	attrXORMappedAddr   uint16 = 0x0020
	stunHeaderSize             = 20
	stunProbeTimeout           = 2 * time.Second
)

// ProbeNAT sends RFC 5389 Binding Requests to up to two STUN servers over the
// shared demuxPacketConn so the discovered port mapping matches future punches
// and QUIC traffic.
func ProbeNAT(ctx context.Context, d *demuxPacketConn, servers []string) (c.NatType, []string, []string) {
	localAddrs := discoverLocalAddrs(d.LocalAddr())
	if len(servers) == 0 {
		return c.NatUnknown, nil, localAddrs
	}
	if len(servers) > 2 {
		servers = servers[:2]
	}

	var results []string
	var firstIP net.IP
	for _, srv := range servers {
		srv = strings.TrimSpace(srv)
		if srv == "" {
			continue
		}
		mapped, err := stunBindingProbe(ctx, d, srv)
		if err != nil {
			continue
		}
		if firstIP == nil {
			firstIP = mapped.IP
		}
		addrStr := mapped.String()
		dup := false
		for _, existing := range results {
			if existing == addrStr {
				dup = true
				break
			}
		}
		if !dup {
			results = append(results, addrStr)
		}
	}

	if len(results) == 0 {
		return c.NatUnknown, nil, localAddrs
	}
	if firstIP != nil {
		for _, la := range localAddrs {
			host, _, err := net.SplitHostPort(la)
			if err == nil {
				if ip := net.ParseIP(host); ip != nil && ip.Equal(firstIP) {
					return c.NatOpen, results, localAddrs
				}
			}
		}
	}
	if len(results) == 1 {
		return c.NatCone, results, localAddrs
	}
	return c.NatSymmetric, results, localAddrs
}

func stunBindingProbe(ctx context.Context, d *demuxPacketConn, server string) (*net.UDPAddr, error) {
	target, err := net.ResolveUDPAddr("udp", server)
	if err != nil {
		return nil, err
	}
	req := make([]byte, stunHeaderSize)
	binary.BigEndian.PutUint16(req[0:2], stunBindingRequest)
	binary.BigEndian.PutUint16(req[2:4], 0)
	binary.BigEndian.PutUint32(req[4:8], stunMagicCookie)
	var tx [12]byte
	if _, err := rand.Read(tx[:]); err != nil {
		return nil, err
	}
	copy(req[8:20], tx[:])

	// Drain any stale STUN packets before waiting for our tx.
	for {
		select {
		case <-d.stunCh:
		default:
			goto drained
		}
	}
drained:
	if err := d.WriteRaw(req, target); err != nil {
		return nil, err
	}
	timer := time.NewTimer(stunProbeTimeout)
	defer timer.Stop()
	for {
		select {
		case pkt := <-d.stunCh:
			if mapped, ok := parseSTUNResponse(pkt.data, tx); ok {
				return mapped, nil
			}
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-d.closedCh:
			return nil, net.ErrClosed
		case <-timer.C:
			return nil, fmt.Errorf("stun probe timeout: %s", server)
		}
	}
}

func parseSTUNResponse(buf []byte, tx [12]byte) (*net.UDPAddr, bool) {
	if len(buf) < stunHeaderSize {
		return nil, false
	}
	if binary.BigEndian.Uint16(buf[0:2]) != stunBindingResponse {
		return nil, false
	}
	if binary.BigEndian.Uint32(buf[4:8]) != stunMagicCookie {
		return nil, false
	}
	if string(buf[8:20]) != string(tx[:]) {
		return nil, false
	}
	msgLen := int(binary.BigEndian.Uint16(buf[2:4]))
	end := stunHeaderSize + msgLen
	if end > len(buf) {
		end = len(buf)
	}
	pos := stunHeaderSize
	for pos+4 <= end {
		attrType := binary.BigEndian.Uint16(buf[pos : pos+2])
		attrLen := int(binary.BigEndian.Uint16(buf[pos+2 : pos+4]))
		start := pos + 4
		if start+attrLen > end {
			break
		}
		if attrType == attrXORMappedAddr && attrLen >= 8 {
			val := buf[start : start+attrLen]
			family := val[1]
			port := int(binary.BigEndian.Uint16(val[2:4]) ^ uint16(stunMagicCookie>>16))
			if family == 0x01 && attrLen >= 8 {
				ipInt := binary.BigEndian.Uint32(val[4:8]) ^ stunMagicCookie
				ip := make(net.IP, 4)
				binary.BigEndian.PutUint32(ip, ipInt)
				return &net.UDPAddr{IP: ip, Port: port}, true
			}
			if family == 0x02 && attrLen >= 20 {
				var mask [16]byte
				binary.BigEndian.PutUint32(mask[0:4], stunMagicCookie)
				copy(mask[4:16], tx[:])
				ip := make(net.IP, 16)
				for i := 0; i < 16; i++ {
					ip[i] = val[4+i] ^ mask[i]
				}
				return &net.UDPAddr{IP: ip, Port: port}, true
			}
		}
		pos = start + ((attrLen + 3) &^ 3)
	}
	return nil, false
}

func discoverLocalAddrs(bound net.Addr) []string {
	port := 0
	if ua, ok := bound.(*net.UDPAddr); ok {
		port = ua.Port
		if ua.IP != nil && !ua.IP.IsUnspecified() {
			return []string{net.JoinHostPort(ua.IP.String(), fmt.Sprintf("%d", port))}
		}
	}
	portStr := fmt.Sprintf("%d", port)
	var out []string
	ifaces, err := net.Interfaces()
	if err == nil {
		for _, iface := range ifaces {
			if (iface.Flags&net.FlagUp) == 0 || (iface.Flags&net.FlagLoopback) != 0 {
				continue
			}
			addrs, err := iface.Addrs()
			if err != nil {
				continue
			}
			for _, a := range addrs {
				ipNet, ok := a.(*net.IPNet)
				if !ok || ipNet.IP == nil {
					continue
				}
				ip4 := ipNet.IP.To4()
				if ip4 == nil || isNonRoutableVirtualIPv4(ip4) {
					continue
				}
				out = append(out, net.JoinHostPort(ip4.String(), portStr))
			}
		}
	}
	if len(out) == 0 {
		out = append(out, net.JoinHostPort("127.0.0.1", portStr))
	}
	return out
}

func isNonRoutableVirtualIPv4(ip4 net.IP) bool {
	// Skip Clash/Mihomo fake-IP TUN (198.18.0.0/15) and link-local APIPA (169.254.0.0/16).
	if ip4[0] == 198 && (ip4[1] == 18 || ip4[1] == 19) {
		return true
	}
	if ip4[0] == 169 && ip4[1] == 254 {
		return true
	}
	return false
}
