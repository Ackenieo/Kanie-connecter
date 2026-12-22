// Package tunnel implements clean-room peer-to-peer UDP hole punching with
// same-socket STUN/punch/LAN-discovery/QUIC demultiplexing, Ed25519 mutual TLS
// fingerprint pinning, business-activity idle timeout, and offline peer cache.
//
// Owner: Daemon/Workspace. Zero imports of cloud/*.
package tunnel

import (
	"bytes"
	"encoding/binary"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

const (
	stunMagicCookie uint32 = 0x2112A442
)

var (
	punchMagic   = []byte("MMTP_PN1")
	lanDiscMagic = []byte("MMTP_LD1")
)

type demuxPacket struct {
	data []byte
	addr net.Addr
}

// demuxPacketConn wraps one persistent UDP socket so STUN probes, UDP hole
// punch probes, LAN discovery probes, and QUIC packets share the exact same
// NAT port mapping.
type demuxPacketConn struct {
	raw net.PacketConn

	stunCh   chan demuxPacket
	punchCh  chan demuxPacket
	lanCh    chan demuxPacket
	quicCh   chan demuxPacket
	closedCh chan struct{}

	readDeadline atomic.Value // time.Time
	closeOnce    sync.Once
	wg           sync.WaitGroup
}

func newDemuxPacketConn(raw net.PacketConn) *demuxPacketConn {
	d := &demuxPacketConn{
		raw:      raw,
		stunCh:   make(chan demuxPacket, 32),
		punchCh:  make(chan demuxPacket, 128),
		lanCh:    make(chan demuxPacket, 64),
		quicCh:   make(chan demuxPacket, 512),
		closedCh: make(chan struct{}),
	}
	d.readDeadline.Store(time.Time{})
	d.wg.Add(1)
	go d.readLoop()
	return d
}

func (d *demuxPacketConn) readLoop() {
	defer d.wg.Done()
	buf := make([]byte, 2048)
	for {
		n, addr, err := d.raw.ReadFrom(buf)
		if err != nil {
			if errors.Is(err, net.ErrClosed) || d.isClosed() {
				return
			}
			continue
		}
		pkt := make([]byte, n)
		copy(pkt, buf[:n])
		dp := demuxPacket{data: pkt, addr: addr}
		switch classifyPacket(pkt) {
		case pktSTUN:
			trySend(d.stunCh, dp)
		case pktPunch:
			trySend(d.punchCh, dp)
		case pktLAN:
			trySend(d.lanCh, dp)
		default:
			trySend(d.quicCh, dp)
		}
	}
}

type packetKind int

const (
	pktQUIC packetKind = iota
	pktSTUN
	pktPunch
	pktLAN
)

func classifyPacket(p []byte) packetKind {
	if len(p) >= len(punchMagic) && bytes.Equal(p[:len(punchMagic)], punchMagic) {
		return pktPunch
	}
	if len(p) >= len(lanDiscMagic) && bytes.Equal(p[:len(lanDiscMagic)], lanDiscMagic) {
		return pktLAN
	}
	// RFC 5389 STUN packets always have top 2 bits == 00 and magic cookie at [4:8].
	if len(p) >= 20 && (p[0]&0xc0) == 0 && binary.BigEndian.Uint32(p[4:8]) == stunMagicCookie {
		return pktSTUN
	}
	return pktQUIC
}

func trySend(ch chan demuxPacket, p demuxPacket) {
	select {
	case ch <- p:
	default:
	}
}

func (d *demuxPacketConn) isClosed() bool {
	select {
	case <-d.closedCh:
		return true
	default:
		return false
	}
}

// ReadFrom satisfies net.PacketConn for quic.Transport (receives only QUIC packets).
func (d *demuxPacketConn) ReadFrom(p []byte) (int, net.Addr, error) {
	dl, _ := d.readDeadline.Load().(time.Time)
	var timer *time.Timer
	var timerCh <-chan time.Time
	if !dl.IsZero() {
		wait := time.Until(dl)
		if wait <= 0 {
			return 0, nil, osTimeoutErr{}
		}
		timer = time.NewTimer(wait)
		defer timer.Stop()
		timerCh = timer.C
	}
	select {
	case pkt := <-d.quicCh:
		n := copy(p, pkt.data)
		return n, pkt.addr, nil
	case <-d.closedCh:
		return 0, nil, net.ErrClosed
	case <-timerCh:
		return 0, nil, osTimeoutErr{}
	}
}

func (d *demuxPacketConn) WriteTo(p []byte, addr net.Addr) (int, error) {
	return d.raw.WriteTo(p, addr)
}

func (d *demuxPacketConn) LocalAddr() net.Addr {
	return d.raw.LocalAddr()
}

func (d *demuxPacketConn) SetDeadline(t time.Time) error {
	d.readDeadline.Store(t)
	return nil
}

func (d *demuxPacketConn) SetReadDeadline(t time.Time) error {
	d.readDeadline.Store(t)
	return nil
}

func (d *demuxPacketConn) SetWriteDeadline(t time.Time) error {
	return d.raw.SetWriteDeadline(t)
}

func (d *demuxPacketConn) Close() error {
	var err error
	d.closeOnce.Do(func() {
		close(d.closedCh)
		err = d.raw.Close()
		d.wg.Wait()
	})
	return err
}

func (d *demuxPacketConn) WriteRaw(p []byte, addr net.Addr) error {
	_, err := d.raw.WriteTo(p, addr)
	return err
}

type osTimeoutErr struct{}

func (osTimeoutErr) Error() string   { return "i/o timeout" }
func (osTimeoutErr) Timeout() bool   { return true }
func (osTimeoutErr) Temporary() bool { return true }
