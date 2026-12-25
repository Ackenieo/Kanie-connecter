package broker_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket/wsjson"
	c "github.com/machine-mesh/mesh/contracts"
)

func TestBrokerTunnelSignalingAndRevocation(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	u, err := env.dir.CreateUser(ctx, "alice", c.RoleMember)
	if err != nil {
		t.Fatal(err)
	}
	mA, tokA, err := env.dir.RegisterMachine(ctx, "mac-a", u.ID)
	if err != nil {
		t.Fatal(err)
	}
	mA.Tools = []string{c.ToolConsoleExec}
	_ = env.dir.UpdateMachine(ctx, mA)
	mB, tokB, err := env.dir.RegisterMachine(ctx, "mac-b", u.ID)
	if err != nil {
		t.Fatal(err)
	}
	mB.Tools = []string{c.ToolConsoleExec}
	_ = env.dir.UpdateMachine(ctx, mB)

	wsA, welcomeA := dialMachine(t, env.httpSrv.URL, tokA, c.Hello{Machine: mA.ID, Tools: mA.Tools})
	defer wsA.CloseNow()
	wsB, _ := dialMachine(t, env.httpSrv.URL, tokB, c.Hello{Machine: mB.ID, Tools: mB.Tools})
	defer wsB.CloseNow()

	if len(welcomeA.TicketVerifyPub) != ed25519.PublicKeySize {
		t.Fatalf("expected ticket verify pub in Welcome, got %d bytes", len(welcomeA.TicketVerifyPub))
	}

	// Report NAT info for A and B.
	natA, _ := c.NewEnvelope(c.MsgTunnelNatReport, c.TunnelNatReport{
		NatType: c.NatCone, MappedAddrs: []string{"1.2.3.4:5000"}, LocalAddrs: []string{"10.0.0.1:5000"}, CertSHA256: "cert-a",
	})
	if err := wsjson.Write(ctx, wsA, natA); err != nil {
		t.Fatal(err)
	}
	natB, _ := c.NewEnvelope(c.MsgTunnelNatReport, c.TunnelNatReport{
		NatType: c.NatCone, MappedAddrs: []string{"5.6.7.8:6000"}, LocalAddrs: []string{"192.168.1.2:6000"}, CertSHA256: "cert-b",
	})
	if err := wsjson.Write(ctx, wsB, natB); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)

	// A opens tunnel to B.
	tid := c.NewTunnelID()
	openEnv, _ := c.NewEnvelope(c.MsgTunnelOpen, c.TunnelOpenRequest{
		TunnelID: tid, Target: mB.ID, Origin: c.OriginLocal,
	})
	if err := wsjson.Write(ctx, wsA, openEnv); err != nil {
		t.Fatal(err)
	}

	// B receives TunnelOffer and responds with TunnelAnswer.
	var offerEnv c.Envelope
	if err := wsjson.Read(ctx, wsB, &offerEnv); err != nil {
		t.Fatal(err)
	}
	if offerEnv.Type != c.MsgTunnelOffer {
		t.Fatalf("expected tunnel.offer, got %s", offerEnv.Type)
	}
	var offer c.TunnelOffer
	if err := offerEnv.Decode(&offer); err != nil {
		t.Fatal(err)
	}
	if err := c.VerifyPeerTicket(ed25519.PublicKey(welcomeA.TicketVerifyPub), offer.Ticket, env.clk.Now()); err != nil {
		t.Fatalf("verify target ticket: %v", err)
	}
	ansEnv, _ := c.NewEnvelope(c.MsgTunnelAnswer, c.TunnelAnswer{
		TunnelID: tid, Accepted: true, NatType: c.NatCone, Mapped: []string{"5.6.7.8:6000"}, Local: []string{"192.168.1.2:6000"}, CertSHA256: "cert-b",
	})
	if err := wsjson.Write(ctx, wsB, ansEnv); err != nil {
		t.Fatal(err)
	}

	// Both receive PunchPlan with StrategyDirectExchange.
	var planAEnv, planBEnv c.Envelope
	if err := wsjson.Read(ctx, wsA, &planAEnv); err != nil {
		t.Fatal(err)
	}
	if err := wsjson.Read(ctx, wsB, &planBEnv); err != nil {
		t.Fatal(err)
	}
	var planA, planB c.TunnelPunchPlan
	if err := planAEnv.Decode(&planA); err != nil {
		t.Fatal(err)
	}
	if err := planBEnv.Decode(&planB); err != nil {
		t.Fatal(err)
	}
	if planA.Strategy != c.StrategyDirectExchange || planB.Strategy != c.StrategyDirectExchange {
		t.Fatalf("unexpected strategies: A=%s B=%s", planA.Strategy, planB.Strategy)
	}
	if planA.Role != "initiator" || planB.Role != "responder" {
		t.Fatalf("unexpected roles: A=%s B=%s", planA.Role, planB.Role)
	}
	if err := c.VerifyPeerTicket(ed25519.PublicKey(welcomeA.TicketVerifyPub), planA.Ticket, env.clk.Now()); err != nil {
		t.Fatalf("verify caller ticket: %v", err)
	}

	// Revoking B immediately pushes MsgTunnelClose to A.
	env.srv.Revoke(mB.ID, "compromised")
	var closeEnv c.Envelope
	if err := wsjson.Read(ctx, wsA, &closeEnv); err != nil {
		t.Fatal(err)
	}
	if closeEnv.Type != c.MsgTunnelClose {
		t.Fatalf("expected tunnel.close after revoke, got %s", closeEnv.Type)
	}
}

func TestBrokerTunnelDeniedWithoutPeerRule(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	uA, _ := env.dir.CreateUser(ctx, "alice", c.RoleMember)
	uB, _ := env.dir.CreateUser(ctx, "bob", c.RoleMember)
	mA, tokA, _ := env.dir.RegisterMachine(ctx, "a", uA.ID)
	mA.Tools = []string{c.ToolConsoleExec}
	_ = env.dir.UpdateMachine(ctx, mA)
	mB, tokB, _ := env.dir.RegisterMachine(ctx, "b", uB.ID)
	mB.Shared = true
	mB.Tools = []string{c.ToolConsoleExec}
	_ = env.dir.UpdateMachine(ctx, mB)

	wsA, _ := dialMachine(t, env.httpSrv.URL, tokA, c.Hello{Machine: mA.ID, Tools: mA.Tools})
	defer wsA.CloseNow()
	wsB, _ := dialMachine(t, env.httpSrv.URL, tokB, c.Hello{Machine: mB.ID, Tools: mB.Tools})
	defer wsB.CloseNow()

	openEnv, _ := c.NewEnvelope(c.MsgTunnelOpen, c.TunnelOpenRequest{
		TunnelID: c.NewTunnelID(), Target: mB.ID, Origin: c.OriginLocal,
	})
	if err := wsjson.Write(ctx, wsA, openEnv); err != nil {
		t.Fatal(err)
	}
	var resp c.Envelope
	if err := wsjson.Read(ctx, wsA, &resp); err != nil {
		t.Fatal(err)
	}
	if resp.Type != c.MsgError {
		t.Fatalf("expected MsgError when no peer rule permits tunnel, got %s", resp.Type)
	}
}

func TestBrokerTunnelCampusLANDirectStrategy(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	u, err := env.dir.CreateUser(ctx, "bob", c.RoleMember)
	if err != nil {
		t.Fatal(err)
	}
	mA, tokA, err := env.dir.RegisterMachine(ctx, "bl", u.ID)
	if err != nil {
		t.Fatal(err)
	}
	mA.Tools = []string{c.ToolConsoleExec}
	_ = env.dir.UpdateMachine(ctx, mA)
	mB, tokB, err := env.dir.RegisterMachine(ctx, "at2", u.ID)
	if err != nil {
		t.Fatal(err)
	}
	mB.Tools = []string{c.ToolConsoleExec}
	_ = env.dir.UpdateMachine(ctx, mB)

	wsA, _ := dialMachine(t, env.httpSrv.URL, tokA, c.Hello{Machine: mA.ID, Tools: mA.Tools})
	defer wsA.CloseNow()
	wsB, _ := dialMachine(t, env.httpSrv.URL, tokB, c.Hello{Machine: mB.ID, Tools: mB.Tools})
	defer wsB.CloseNow()

	// Campus /14 peers with different public egress IPs (split proxy) and/or empty STUN.
	natA, _ := c.NewEnvelope(c.MsgTunnelNatReport, c.TunnelNatReport{
		NatType: c.NatCone, MappedAddrs: []string{"1.1.1.1:5000"}, LocalAddrs: []string{"10.63.102.119:45001"}, CertSHA256: "cert-bl",
	})
	natB, _ := c.NewEnvelope(c.MsgTunnelNatReport, c.TunnelNatReport{
		NatType: c.NatUnknown, MappedAddrs: nil, LocalAddrs: []string{"10.62.145.10:45002"}, CertSHA256: "cert-at2",
	})
	if err := wsjson.Write(ctx, wsA, natA); err != nil {
		t.Fatal(err)
	}
	if err := wsjson.Write(ctx, wsB, natB); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)

	tid := c.NewTunnelID()
	openEnv, _ := c.NewEnvelope(c.MsgTunnelOpen, c.TunnelOpenRequest{
		TunnelID: tid, Target: mB.ID, Origin: c.OriginLocal,
	})
	if err := wsjson.Write(ctx, wsA, openEnv); err != nil {
		t.Fatal(err)
	}
	var offerEnv c.Envelope
	if err := wsjson.Read(ctx, wsB, &offerEnv); err != nil {
		t.Fatal(err)
	}
	ansEnv, _ := c.NewEnvelope(c.MsgTunnelAnswer, c.TunnelAnswer{
		TunnelID: tid, Accepted: true, NatType: c.NatUnknown, Local: []string{"10.62.145.10:45002"}, CertSHA256: "cert-at2",
	})
	if err := wsjson.Write(ctx, wsB, ansEnv); err != nil {
		t.Fatal(err)
	}

	var planAEnv, planBEnv c.Envelope
	if err := wsjson.Read(ctx, wsA, &planAEnv); err != nil {
		t.Fatal(err)
	}
	if err := wsjson.Read(ctx, wsB, &planBEnv); err != nil {
		t.Fatal(err)
	}
	var planA, planB c.TunnelPunchPlan
	if err := planAEnv.Decode(&planA); err != nil {
		t.Fatal(err)
	}
	if err := planBEnv.Decode(&planB); err != nil {
		t.Fatal(err)
	}
	if planA.Strategy != c.StrategyLANDirect || planB.Strategy != c.StrategyLANDirect {
		t.Fatalf("expected StrategyLANDirect for campus peers, got A=%s B=%s", planA.Strategy, planB.Strategy)
	}
}

func TestBrokerTunnelRejectsInvalidIDAndSanitizesDirectAddrAndReverseConsole(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	alice, _ := env.dir.CreateUser(ctx, "alice", c.RoleMember)
	bob, _ := env.dir.CreateUser(ctx, "bob", c.RoleMember)
	mA, tokA, _ := env.dir.RegisterMachine(ctx, "alice-pc", alice.ID)
	mB, tokB, _ := env.dir.RegisterMachine(ctx, "bob-shared", bob.ID)
	mB.Shared = true
	mA.Tools = []string{c.ToolConsoleExec}
	mB.Tools = []string{c.ToolConsoleExec}
	_ = env.dir.UpdateMachine(ctx, mA)
	_ = env.dir.UpdateMachine(ctx, mB)

	pubB, privB, _ := ed25519.GenerateKey(rand.Reader)
	if err := env.dir.BindMachinePubKey(ctx, mB.ID, pubB); err != nil {
		t.Fatal(err)
	}
	manifest, err := c.SignPeerPolicy(privB, c.PeerPolicyManifest{
		Version:  c.PeerPolicyVersion,
		Machine:  mB.ID,
		PubKey:   pubB,
		Revision: 1,
		IssuedAt: env.clk.Now(),
		Rules:    []c.PeerPolicyEntry{{From: mA.ID, Tools: []string{c.ToolConsoleExec}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := env.dir.UpsertPeerPolicy(ctx, manifest); err != nil {
		t.Fatal(err)
	}

	wsA, _ := dialMachine(t, env.httpSrv.URL, tokA, c.Hello{Machine: mA.ID, Tools: mA.Tools})
	defer wsA.CloseNow()
	wsB, _ := dialMachine(t, env.httpSrv.URL, tokB, c.Hello{Machine: mB.ID, Tools: mB.Tools})
	defer wsB.CloseNow()

	natA, _ := c.NewEnvelope(c.MsgTunnelNatReport, c.TunnelNatReport{
		NatType: c.NatCone, MappedAddrs: []string{"1.2.3.4:5000"}, CertSHA256: "cert-a",
	})
	natB, _ := c.NewEnvelope(c.MsgTunnelNatReport, c.TunnelNatReport{
		NatType: c.NatCone, MappedAddrs: []string{"5.6.7.8:5001"}, CertSHA256: "cert-b",
	})
	_ = wsjson.Write(ctx, wsA, natA)
	_ = wsjson.Write(ctx, wsB, natB)
	time.Sleep(50 * time.Millisecond)

	// 1. Invalid TunnelID (XSS payload) must be rejected.
	badOpen, _ := c.NewEnvelope(c.MsgTunnelOpen, c.TunnelOpenRequest{
		TunnelID: c.TunnelID(`<img src=x onerror=alert(1)>`),
		Target:   mB.ID,
		Origin:   c.OriginLocal,
	})
	_ = wsjson.Write(ctx, wsA, badOpen)
	var errEnv c.Envelope
	if err := wsjson.Read(ctx, wsA, &errEnv); err != nil {
		t.Fatal(err)
	}
	if errEnv.Type != c.MsgError {
		t.Fatalf("expected MsgError for invalid TunnelID, got %s", errEnv.Type)
	}

	// 2. Cross-owner one-way tunnel mA -> mB must NOT grant Bob's mB AllowConsole on Alice's mA.
	tid := c.NewTunnelID()
	openEnv, _ := c.NewEnvelope(c.MsgTunnelOpen, c.TunnelOpenRequest{
		TunnelID: tid, Target: mB.ID, Origin: c.OriginLocal,
	})
	_ = wsjson.Write(ctx, wsA, openEnv)
	var offerEnv c.Envelope
	if err := wsjson.Read(ctx, wsB, &offerEnv); err != nil {
		t.Fatal(err)
	}
	var offer c.TunnelOffer
	if err := offerEnv.Decode(&offer); err != nil {
		t.Fatal(err)
	}
	if offer.Ticket.AllowConsole {
		t.Fatalf("cross-owner reverse ticket must NOT grant AllowConsole: %+v", offer.Ticket)
	}
	if offer.Ticket.OnBehalfOf != bob.ID {
		t.Fatalf("reverse ticket OnBehalfOf = %s, want target owner %s", offer.Ticket.OnBehalfOf, bob.ID)
	}

	ansEnv, _ := c.NewEnvelope(c.MsgTunnelAnswer, c.TunnelAnswer{
		TunnelID: tid, Accepted: true, NatType: c.NatCone, Mapped: []string{"5.6.7.8:5001"}, CertSHA256: "cert-b",
	})
	_ = wsjson.Write(ctx, wsB, ansEnv)
	var planAEnv, planBEnv c.Envelope
	_ = wsjson.Read(ctx, wsA, &planAEnv)
	_ = wsjson.Read(ctx, wsB, &planBEnv)

	// 3. XSS payload in DirectAddr must not be stored in ActiveTunnelSnapshots.
	punchEnv, _ := c.NewEnvelope(c.MsgTunnelPunchResult, c.TunnelPunchResult{
		TunnelID:   tid,
		Peer:       mB.ID,
		Success:    true,
		DirectAddr: `<img src=x onerror=alert(1)>`,
		Strategy:   c.StrategyLANDirect,
	})
	_ = wsjson.Write(ctx, wsA, punchEnv)
	time.Sleep(50 * time.Millisecond)

	snaps := env.srv.RouterCore().ActiveTunnelSnapshots()
	for _, s := range snaps {
		if s.TunnelID == tid && strings.Contains(s.PeerAddr, "<img") {
			t.Fatalf("DirectAddr was not validated; stored raw XSS payload: %q", s.PeerAddr)
		}
	}
}
