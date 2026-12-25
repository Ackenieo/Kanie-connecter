package tunnel

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/machine-mesh/mesh/cloud/stun"
	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/contracts/fakes"
	"github.com/quic-go/quic-go"
)

type signalBus struct {
	mu      sync.Mutex
	nodes   map[c.MachineID]*Manager
	pub     ed25519.PublicKey
	priv    ed25519.PrivateKey
	clock   *fakes.Clock
	online  bool
	natMap  map[c.MachineID]c.TunnelNatReport
	pending map[c.TunnelID]c.MachineID
}

func newSignalBus(clk *fakes.Clock) *signalBus {
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	return &signalBus{
		nodes:   make(map[c.MachineID]*Manager),
		pub:     pub,
		priv:    priv,
		clock:   clk,
		online:  true,
		natMap:  make(map[c.MachineID]c.TunnelNatReport),
		pending: make(map[c.TunnelID]c.MachineID),
	}
}

func (b *signalBus) sign(from, to c.MachineID, fp string) c.PeerTicket {
	tk, _ := c.SignPeerTicket(b.priv, c.PeerTicket{
		TicketID:          "tk_test",
		IssuerKeyID:       "tkk_test",
		FromMachine:       from,
		ToMachine:         to,
		OnBehalfOf:        c.NewUserID(),
		PeerCertSHA256:    fp,
		AllowedTools:      []string{"*"},
		AllowFileTransfer: true,
		AllowConsole:      true,
		IssuedAt:          b.clock.Now(),
		ExpiresAt:         b.clock.Now().Add(24 * time.Hour),
	})
	return tk
}

func loopbackAddr(m *Manager) string {
	ua := m.ListenAddr().(*net.UDPAddr)
	return (&net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: ua.Port}).String()
}

func (b *signalBus) send(ctx context.Context, from c.MachineID, typ c.MsgType, payload any) error {
	b.mu.Lock()
	if !b.online {
		b.mu.Unlock()
		return c.Errorf(c.CodeUnavailable, "cloud offline")
	}
	b.mu.Unlock()

	switch typ {
	case c.MsgTunnelOpen:
		req := payload.(c.TunnelOpenRequest)
		b.mu.Lock()
		target := b.nodes[req.Target]
		caller := b.nodes[from]
		b.pending[req.TunnelID] = from
		b.mu.Unlock()
		if caller == nil || target == nil {
			return c.Errorf(c.CodeMachineOffline, "offline")
		}
		go target.HandleOffer(ctx, c.TunnelOffer{
			TunnelID:       req.TunnelID,
			Caller:         from,
			PeerCertSHA256: caller.CertFingerprint(),
			PeerNatType:    c.NatCone,
			PeerLocalAddrs: []string{loopbackAddr(caller)},
			Ticket:         b.sign(req.Target, from, caller.CertFingerprint()),
		})
	case c.MsgTunnelAnswer:
		ans := payload.(c.TunnelAnswer)
		b.mu.Lock()
		callerID := b.pending[ans.TunnelID]
		caller := b.nodes[callerID]
		target := b.nodes[from]
		b.mu.Unlock()
		if caller == nil || target == nil {
			return nil
		}
		go target.HandlePunchPlan(ctx, c.TunnelPunchPlan{
			TunnelID:       ans.TunnelID,
			Peer:           callerID,
			Role:           "responder",
			Strategy:       c.StrategyLANDirect,
			PeerLocalAddrs: []string{loopbackAddr(caller)},
			PeerCertSHA256: caller.CertFingerprint(),
			TimeoutMS:      2000,
			Ticket:         b.sign(from, callerID, caller.CertFingerprint()),
		})
		go caller.HandlePunchPlan(ctx, c.TunnelPunchPlan{
			TunnelID:       ans.TunnelID,
			Peer:           from,
			Role:           "initiator",
			Strategy:       c.StrategyLANDirect,
			PeerLocalAddrs: []string{loopbackAddr(target)},
			PeerCertSHA256: target.CertFingerprint(),
			TimeoutMS:      2000,
			Ticket:         b.sign(callerID, from, target.CertFingerprint()),
		})
	}
	return nil
}

func TestTunnelPunchMTLSStreamsIdleAndOfflineReconnect(t *testing.T) {
	ctx, cancelAll := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancelAll()
	clk := fakes.NewClock()
	bus := newSignalBus(clk)

	stunSrv, err := stun.Start(ctx, stun.Config{PrimaryAddr: "127.0.0.1:0", SecondaryAddr: "127.0.0.1:0"})
	if err != nil {
		t.Fatal(err)
	}
	defer stunSrv.Close()

	dirA := t.TempDir()
	dirB := t.TempDir()
	mAID := c.NewMachineID()
	mBID := c.NewMachineID()
	metricsA := c.NewMetricsRegistry("meshagent", string(mAID), "a", clk)

	var mA, mB *Manager
	mA, err = Start(ctx, Config{
		MachineID:   mAID,
		PeersPath:   filepath.Join(dirA, "peers.json"),
		CertPath:    filepath.Join(dirA, "p2p_id.pem"),
		IdleTTL:     5 * time.Minute,
		STUNServers: stunSrv.Addrs(),
		Clock:       clk,
		Metrics:     metricsA,
		Handlers: Handlers{
			SendSignal: func(ctx context.Context, typ c.MsgType, p any) error { return bus.send(ctx, mAID, typ, p) },
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mA.Close()

	mB, err = Start(ctx, Config{
		MachineID:   mBID,
		PeersPath:   filepath.Join(dirB, "peers.json"),
		CertPath:    filepath.Join(dirB, "p2p_id.pem"),
		IdleTTL:     5 * time.Minute,
		STUNServers: stunSrv.Addrs(),
		Clock:       clk,
		Handlers: Handlers{
			SendSignal: func(ctx context.Context, typ c.MsgType, p any) error { return bus.send(ctx, mBID, typ, p) },
			OnRPC: func(_ context.Context, _ c.MachineID, req RPCPacket) RPCPacket {
				return RPCPacket{
					Call:   req.Call,
					Result: &c.ToolResult{Content: []c.ToolContent{{Type: "text", Text: "echo:" + string(req.Arguments)}}},
				}
			},
			OnFilePush: func(_ context.Context, _ c.MachineID, hdr FileHeader, stream *quic.Stream) FileHeader {
				dst := filepath.Join(dirB, filepath.Base(hdr.Path))
				f, err := os.Create(dst)
				if err != nil {
					return FileHeader{Error: asContractErr(err)}
				}
				n, shaHex, err := CopyLimitWithSHA256(f, stream, hdr.Size)
				_ = f.Close()
				if err != nil {
					return FileHeader{Error: asContractErr(err)}
				}
				return FileHeader{Path: dst, Size: n, SHA256: shaHex}
			},
			OnFilePull: func(_ context.Context, _ c.MachineID, hdr FileHeader, stream *quic.Stream) {
				data, err := os.ReadFile(filepath.Join(dirB, filepath.Base(hdr.Path)))
				if err != nil {
					_ = WriteFileHeader(stream, FileHeader{Error: c.Errorf(c.CodeNotFound, "missing")})
					return
				}
				sum := sha256.Sum256(data)
				_ = WriteFileHeader(stream, FileHeader{Path: hdr.Path, Size: int64(len(data)), SHA256: hex.EncodeToString(sum[:])})
				_, _ = stream.Write(data)
			},
			OnConsole: func(_ context.Context, _ c.MachineID, hdr ConsoleHeader, stream *quic.Stream) {
				_ = WriteConsoleHeader(stream, ConsoleHeader{Session: hdr.Session})
				_, _ = io.Copy(stream, stream)
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mB.Close()

	mA.SetBrokerWelcome(stunSrv.Addrs(), bus.pub, 300)
	mB.SetBrokerWelcome(stunSrv.Addrs(), bus.pub, 300)
	bus.mu.Lock()
	bus.nodes[mAID] = mA
	bus.nodes[mBID] = mB
	bus.mu.Unlock()

	// STUN probe on shared socket.
	natA := mA.BuildNatReport(ctx)
	if len(natA.MappedAddrs) == 0 {
		t.Fatalf("expected STUN mapped addr, got %+v", natA)
	}

	// Establish direct mTLS QUIC tunnel.
	pt, err := mA.EnsureTunnel(ctx, mBID, c.OriginLocal, "", 0, true)
	if err != nil {
		t.Fatalf("EnsureTunnel: %v", err)
	}

	// 1. Direct RPC.
	res, delivered, err := mA.CallRPC(ctx, mBID, c.NewToolCallID(), "console_exec", json.RawMessage(`{"cmd":"hi"}`))
	if err != nil || !delivered || len(res.Content) == 0 || res.Content[0].Text != `echo:{"cmd":"hi"}` {
		t.Fatalf("CallRPC got res=%+v delivered=%v err=%v", res, delivered, err)
	}

	// 2. Direct PushFile + PullFile with SHA-256 verification.
	payload := bytes.Repeat([]byte("machine-mesh-p2p-"), 1024)
	srcFile := filepath.Join(dirA, "sample.bin")
	if err := os.WriteFile(srcFile, payload, 0o600); err != nil {
		t.Fatal(err)
	}
	pushRes, err := mA.PushFile(ctx, pt, srcFile, "sample.bin")
	if err != nil || pushRes.Size != int64(len(payload)) {
		t.Fatalf("PushFile: res=%+v err=%v", pushRes, err)
	}
	pulledPath := filepath.Join(dirA, "pulled.bin")
	pullRes, err := mA.PullFile(ctx, pt, "sample.bin", pulledPath)
	if err != nil || pullRes.SHA256 != pushRes.SHA256 {
		t.Fatalf("PullFile: res=%+v err=%v", pullRes, err)
	}

	// 3. Direct Console stream.
	cStream, _, err := mA.OpenConsoleStream(ctx, pt, ConsoleHeader{Session: c.NewConsoleID()})
	if err != nil {
		t.Fatalf("OpenConsoleStream: %v", err)
	}
	_, _ = cStream.Write([]byte("ping"))
	buf := make([]byte, 4)
	if _, err := io.ReadFull(cStream, buf); err != nil || string(buf) != "ping" {
		t.Fatalf("console echo got %q err=%v", string(buf), err)
	}
	_ = cStream.Close()

	// 4. Verify wrong cert fingerprint is rejected.
	badCert, _ := GenerateEphemeralCert()
	badTLS := BuildClientTLSConfig(badCert, "0000000000000000000000000000000000000000000000000000000000000000")
	dialCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	_, badErr := mA.tr.Dial(dialCtx, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: mB.ListenAddr().(*net.UDPAddr).Port}, badTLS, mA.quicConfig())
	cancel()
	if badErr == nil {
		t.Fatalf("expected TLS fingerprint pinning rejection")
	}

	// 5. Business-activity idle timeout closes tunnel cleanly.
	clk.Advance(6 * time.Minute)
	if closed := mA.SweepIdle(); closed != 1 {
		t.Fatalf("expected 1 idle tunnel closed, got %d", closed)
	}
	if mA.HasActiveTunnel(mBID) {
		t.Fatalf("expected tunnel to be closed after idle timeout")
	}

	// 6. Cloud outage reconnect from persisted peers.json succeeds.
	bus.mu.Lock()
	bus.online = false
	bus.mu.Unlock()
	if _, err := mA.EnsureTunnelOffline(ctx, mBID); err != nil {
		t.Fatalf("EnsureTunnelOffline failed: %v", err)
	}
	res2, _, err := mA.CallRPC(ctx, mBID, c.NewToolCallID(), "console_exec", json.RawMessage(`"offline-ok"`))
	if err != nil || res2.Content[0].Text != `echo:"offline-ok"` {
		t.Fatalf("offline CallRPC failed: res=%+v err=%v", res2, err)
	}

	snap := metricsA.Snapshot()
	if snap.Latency[0].Count < 2 {
		t.Fatalf("expected >=2 p2p_rpc latency samples, got %+v", snap.Latency[0])
	}

	// 7. HandleClose must purge cached peer from peers.json and block direct re-dial.
	mB.HandleClose(c.TunnelClose{Peer: mAID, Reason: "revoked"})
	if _, ok := mB.store.GetPeer(mAID); ok {
		t.Fatalf("expected revoked peer %s purged from peers.json", mAID)
	}
	if mB.isAllowedIncomingCert(mA.CertFingerprint()) {
		t.Fatalf("expected revoked peer cert rejected by isAllowedIncomingCert")
	}

	// 8. Negative size in CopyLimitWithSHA256 must be rejected.
	if _, _, err := CopyLimitWithSHA256(nil, nil, -1); !c.IsCode(err, c.CodeInvalidArgument) {
		t.Fatalf("expected CodeInvalidArgument for negative size, got %v", err)
	}
}
