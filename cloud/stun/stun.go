// Package stun implements a minimal dual-port RFC 5389 UDP STUN reflector
// (pure stdlib, zero external dependencies) so machines can classify NAT types
// without relying on third-party public STUN servers.
package stun

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"sync"
)

const (
	magicCookie       uint32 = 0x2112A442
	bindingRequest    uint16 = 0x0001
	bindingResponse   uint16 = 0x0101
	attrXORMappedAddr uint16 = 0x0020
	headerSize               = 20
)

// Config configures the two UDP reflector listeners.
type Config struct {
	PrimaryAddr   string
	SecondaryAddr string
}

// Server serves STUN Binding Requests on up to two UDP ports.
type Server struct {
	conns  []net.PacketConn
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// Start binds configured UDP addresses and begins serving STUN Binding Requests.
func Start(parent context.Context, cfg Config) (*Server, error) {
	addrs := make([]string, 0, 2)
	if cfg.PrimaryAddr != "" {
		addrs = append(addrs, cfg.PrimaryAddr)
	}
	if cfg.SecondaryAddr != "" {
		addrs = append(addrs, cfg.SecondaryAddr)
	}
	if len(addrs) == 0 {
		return nil, nil
	}

	conns := make([]net.PacketConn, 0, len(addrs))
	for _, addr := range addrs {
		pc, err := net.ListenPacket("udp", addr)
		if err != nil {
			for _, open := range conns {
				_ = open.Close()
			}
			return nil, fmt.Errorf("stun.Start listen %s: %w", addr, err)
		}
		conns = append(conns, pc)
	}

	ctx, cancel := context.WithCancel(parent)
	s := &Server{conns: conns, cancel: cancel}
	for _, pc := range conns {
		s.wg.Add(1)
		go func(conn net.PacketConn) {
			defer s.wg.Done()
			s.serve(ctx, conn)
		}(pc)
	}
	return s, nil
}

// Addrs returns the bound UDP listener addresses.
func (s *Server) Addrs() []string {
	if s == nil {
		return nil
	}
	out := make([]string, 0, len(s.conns))
	for _, pc := range s.conns {
		out = append(out, pc.LocalAddr().String())
	}
	return out
}

// Close stops all reflector goroutines and closes the UDP sockets.
func (s *Server) Close() error {
	if s == nil {
		return nil
	}
	s.cancel()
	var firstErr error
	for _, pc := range s.conns {
		if err := pc.Close(); err != nil && !errors.Is(err, net.ErrClosed) && firstErr == nil {
			firstErr = err
		}
	}
	s.wg.Wait()
	return firstErr
}

func (s *Server) serve(ctx context.Context, pc net.PacketConn) {
	buf := make([]byte, 1500)
	for {
		n, peer, err := pc.ReadFrom(buf)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}
		resp, ok := BuildBindingResponse(buf[:n], peer)
		if !ok {
			continue
		}
		// Best-effort stateless UDP reply.
		_, _ = pc.WriteTo(resp, peer)
	}
}

// BuildBindingResponse parses a 20-byte RFC 5389 Binding Request and constructs
// a Binding Response carrying XOR-MAPPED-ADDRESS for peer.
func BuildBindingResponse(req []byte, peer net.Addr) ([]byte, bool) {
	if len(req) < headerSize {
		return nil, false
	}
	msgType := binary.BigEndian.Uint16(req[0:2])
	msgLen := int(binary.BigEndian.Uint16(req[2:4]))
	cookie := binary.BigEndian.Uint32(req[4:8])
	if msgType != bindingRequest || cookie != magicCookie || headerSize+msgLen > len(req) {
		return nil, false
	}
	txID := req[8:20]

	udpAddr, ok := peer.(*net.UDPAddr)
	if !ok || udpAddr.IP == nil {
		return nil, false
	}
	var attr []byte
	if ip4 := udpAddr.IP.To4(); ip4 != nil {
		attr = make([]byte, 12) // 4 header + 8 value
		binary.BigEndian.PutUint16(attr[0:2], attrXORMappedAddr)
		binary.BigEndian.PutUint16(attr[2:4], 8)
		attr[4] = 0
		attr[5] = 0x01
		binary.BigEndian.PutUint16(attr[6:8], uint16(udpAddr.Port)^uint16(magicCookie>>16))
		xIP := binary.BigEndian.Uint32(ip4) ^ magicCookie
		binary.BigEndian.PutUint32(attr[8:12], xIP)
	} else if ip16 := udpAddr.IP.To16(); ip16 != nil {
		attr = make([]byte, 24) // 4 header + 20 value
		binary.BigEndian.PutUint16(attr[0:2], attrXORMappedAddr)
		binary.BigEndian.PutUint16(attr[2:4], 20)
		attr[4] = 0
		attr[5] = 0x02
		binary.BigEndian.PutUint16(attr[6:8], uint16(udpAddr.Port)^uint16(magicCookie>>16))
		var mask [16]byte
		binary.BigEndian.PutUint32(mask[0:4], magicCookie)
		copy(mask[4:16], txID)
		for i := 0; i < 16; i++ {
			attr[8+i] = ip16[i] ^ mask[i]
		}
	} else {
		return nil, false
	}

	resp := make([]byte, headerSize+len(attr))
	binary.BigEndian.PutUint16(resp[0:2], bindingResponse)
	binary.BigEndian.PutUint16(resp[2:4], uint16(len(attr)))
	binary.BigEndian.PutUint32(resp[4:8], magicCookie)
	copy(resp[8:20], txID)
	copy(resp[20:], attr)
	return resp, true
}
