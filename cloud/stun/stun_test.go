package stun

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"net"
	"testing"
	"time"
)

func makeBindingRequest() ([]byte, [12]byte) {
	req := make([]byte, headerSize)
	binary.BigEndian.PutUint16(req[0:2], bindingRequest)
	binary.BigEndian.PutUint16(req[2:4], 0)
	binary.BigEndian.PutUint32(req[4:8], magicCookie)
	var tx [12]byte
	_, _ = rand.Read(tx[:])
	copy(req[8:20], tx[:])
	return req, tx
}

func parseXORMapped(t *testing.T, resp []byte, tx [12]byte) (net.IP, int) {
	t.Helper()
	if len(resp) < headerSize+12 {
		t.Fatalf("short response: %d", len(resp))
	}
	if binary.BigEndian.Uint16(resp[0:2]) != bindingResponse {
		t.Fatalf("unexpected msg type: %#x", binary.BigEndian.Uint16(resp[0:2]))
	}
	if binary.BigEndian.Uint32(resp[4:8]) != magicCookie {
		t.Fatalf("cookie mismatch")
	}
	if string(resp[8:20]) != string(tx[:]) {
		t.Fatalf("tx mismatch")
	}
	if binary.BigEndian.Uint16(resp[20:22]) != attrXORMappedAddr {
		t.Fatalf("unexpected attr type")
	}
	family := resp[25]
	port := int(binary.BigEndian.Uint16(resp[26:28]) ^ uint16(magicCookie>>16))
	if family == 0x01 {
		ipInt := binary.BigEndian.Uint32(resp[28:32]) ^ magicCookie
		ip := make(net.IP, 4)
		binary.BigEndian.PutUint32(ip, ipInt)
		return ip, port
	}
	if family == 0x02 && len(resp) >= headerSize+24 {
		var mask [16]byte
		binary.BigEndian.PutUint32(mask[0:4], magicCookie)
		copy(mask[4:16], tx[:])
		ip := make(net.IP, 16)
		for i := 0; i < 16; i++ {
			ip[i] = resp[28+i] ^ mask[i]
		}
		return ip, port
	}
	t.Fatalf("unsupported family %d", family)
	return nil, 0
}

func TestSTUNReflectorDualPortIPv4(t *testing.T) {
	srv, err := Start(context.Background(), Config{
		PrimaryAddr:   "127.0.0.1:0",
		SecondaryAddr: "127.0.0.1:0",
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer srv.Close()

	addrs := srv.Addrs()
	if len(addrs) != 2 {
		t.Fatalf("expected 2 addrs, got %v", addrs)
	}

	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer pc.Close()
	localPort := pc.LocalAddr().(*net.UDPAddr).Port

	for _, addr := range addrs {
		target, err := net.ResolveUDPAddr("udp4", addr)
		if err != nil {
			t.Fatal(err)
		}
		req, tx := makeBindingRequest()
		if _, err := pc.WriteTo(req, target); err != nil {
			t.Fatal(err)
		}
		_ = pc.SetReadDeadline(time.Now().Add(2 * time.Second))
		buf := make([]byte, 128)
		n, _, err := pc.ReadFrom(buf)
		if err != nil {
			t.Fatalf("ReadFrom %s: %v", addr, err)
		}
		ip, port := parseXORMapped(t, buf[:n], tx)
		if !ip.Equal(net.ParseIP("127.0.0.1")) || port != localPort {
			t.Fatalf("got %s:%d, want 127.0.0.1:%d", ip, port, localPort)
		}
	}
}

func TestBuildBindingResponseIPv6AndMalformed(t *testing.T) {
	if _, ok := BuildBindingResponse([]byte("bad"), &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 1234}); ok {
		t.Fatalf("expected malformed request to be rejected")
	}
	req, tx := makeBindingRequest()
	peer := &net.UDPAddr{IP: net.ParseIP("2001:db8::1"), Port: 45678}
	resp, ok := BuildBindingResponse(req, peer)
	if !ok {
		t.Fatalf("expected IPv6 response")
	}
	ip, port := parseXORMapped(t, resp, tx)
	if !ip.Equal(peer.IP) || port != peer.Port {
		t.Fatalf("got %s:%d, want %s:%d", ip, port, peer.IP, peer.Port)
	}
}
