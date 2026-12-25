package broker_test

import (
	"context"
	"crypto/ed25519"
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
