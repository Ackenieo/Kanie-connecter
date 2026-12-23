package broker_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/coder/websocket/wsjson"
	c "github.com/machine-mesh/mesh/contracts"
)

func TestBrokerPeerPolicyPublishBroadcastAndTamper(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	alice, _ := env.dir.CreateUser(ctx, "alice", c.RoleMember)
	bob, _ := env.dir.CreateUser(ctx, "bob", c.RoleMember)
	mA, tokA, _ := env.dir.RegisterMachine(ctx, "alice-a", alice.ID)
	mA.Tools = []string{c.ToolConsoleExec}
	_ = env.dir.UpdateMachine(ctx, mA)

	mB, tokB, _ := env.dir.RegisterMachine(ctx, "bob-b", bob.ID)
	mB.Shared = true
	mB.Tools = []string{c.ToolConsoleExec, c.ToolWorkspaceDiff}
	_ = env.dir.UpdateMachine(ctx, mB)

	mC, tokC, _ := env.dir.RegisterMachine(ctx, "carol-c", alice.ID)

	pubA, privA, _ := ed25519.GenerateKey(rand.Reader)
	pubB, privB, _ := ed25519.GenerateKey(rand.Reader)
	_, privRogue, _ := ed25519.GenerateKey(rand.Reader)

	wsA, welcomeA := dialMachine(t, env.httpSrv.URL, tokA, c.Hello{
		Machine: mA.ID, Tools: mA.Tools,
		AuthPubKey: pubA, AuthKeyProof: c.SignMachineKeyProof(privA),
	})
	defer wsA.CloseNow()
	if welcomeA.Machine != mA.ID || welcomeA.Owner != alice.ID {
		t.Fatalf("unexpected welcome identity: %+v", welcomeA)
	}

	wsB, _ := dialMachine(t, env.httpSrv.URL, tokB, c.Hello{
		Machine: mB.ID, Tools: mB.Tools,
		AuthPubKey: pubB, AuthKeyProof: c.SignMachineKeyProof(privB),
	})
	defer wsB.CloseNow()

	// Cross-machine publish attempt by A for B must fail and emit AuditPeerPolicyTamper.
	forgedForB, _ := c.SignPeerPolicy(privA, c.PeerPolicyManifest{
		Machine: mB.ID, Revision: 1, AllowSameOwner: true,
		Rules:    []c.PeerPolicyEntry{{From: mA.ID, Tools: []string{"*"}}},
		IssuedAt: env.clk.Now(),
	})
	pubEnv, _ := c.NewEnvelope(c.MsgPeerPolicyPublish, c.PeerPolicyPublish{Manifest: forgedForB})
	if err := wsjson.Write(ctx, wsA, pubEnv); err != nil {
		t.Fatal(err)
	}
	var ackEnv c.Envelope
	if err := wsjson.Read(ctx, wsA, &ackEnv); err != nil {
		t.Fatal(err)
	}
	var ack c.PeerPolicyAck
	if err := ackEnv.Decode(&ack); err != nil || ack.Accepted || ack.Error == nil {
		t.Fatalf("expected cross-machine publish rejected, got %+v", ack)
	}
	if !hasAuditKind(env.audit.Events(), c.AuditPeerPolicyTamper) {
		t.Fatal("expected AuditPeerPolicyTamper")
	}

	// B publishes signed rev1 granting A console_exec only.
	bRev1, _ := c.SignPeerPolicy(privB, c.PeerPolicyManifest{
		Machine: mB.ID, Revision: 1, AllowSameOwner: true,
		Rules:    []c.PeerPolicyEntry{{From: mA.ID, Tools: []string{c.ToolConsoleExec}}},
		IssuedAt: env.clk.Now(),
	})
	pubEnvB, _ := c.NewEnvelope(c.MsgPeerPolicyPublish, c.PeerPolicyPublish{Manifest: bRev1})
	if err := wsjson.Write(ctx, wsB, pubEnvB); err != nil {
		t.Fatal(err)
	}
	if err := wsjson.Read(ctx, wsB, &ackEnv); err != nil {
		t.Fatal(err)
	}
	ack = c.PeerPolicyAck{}
	if err := ackEnv.Decode(&ack); err != nil || !ack.Accepted || ack.Revision != 1 {
		t.Fatalf("expected B rev1 accepted, got %+v", ack)
	}

	// Online peer A must receive real-time MsgPeerPolicySync broadcast.
	var syncEnv c.Envelope
	if err := wsjson.Read(ctx, wsA, &syncEnv); err != nil {
		t.Fatal(err)
	}
	if syncEnv.Type != c.MsgPeerPolicySync {
		t.Fatalf("expected MsgPeerPolicySync, got %s", syncEnv.Type)
	}
	var syncMsg c.PeerPolicySync
	if err := syncEnv.Decode(&syncMsg); err != nil || len(syncMsg.Manifests) != 1 || syncMsg.Manifests[0].Machine != mB.ID {
		t.Fatalf("unexpected sync payload: %+v err=%v", syncMsg, err)
	}

	// Rollback / wrong-key publish by B must be rejected.
	wrongKey, _ := c.SignPeerPolicy(privRogue, c.PeerPolicyManifest{
		Machine: mB.ID, Revision: 2, AllowSameOwner: true, IssuedAt: env.clk.Now(),
	})
	badEnv, _ := c.NewEnvelope(c.MsgPeerPolicyPublish, c.PeerPolicyPublish{Manifest: wrongKey})
	_ = wsjson.Write(ctx, wsB, badEnv)
	_ = wsjson.Read(ctx, wsB, &ackEnv)
	ack = c.PeerPolicyAck{}
	_ = ackEnv.Decode(&ack)
	if ack.Accepted || !c.IsCode(ack.Error, c.CodeUnauthenticated) {
		t.Fatalf("expected CodeUnauthenticated for wrong key, got %+v", ack)
	}

	// Offline peer C connects later and receives B's manifest in Welcome.
	wsC, welcomeC := dialMachine(t, env.httpSrv.URL, tokC, c.Hello{Machine: mC.ID})
	defer wsC.CloseNow()
	foundB := false
	for _, p := range welcomeC.PeerPolicies {
		if p.Machine == mB.ID && p.Revision == 1 {
			foundB = true
		}
	}
	if !foundB {
		t.Fatalf("expected Welcome.PeerPolicies to include B rev1, got %+v", welcomeC.PeerPolicies)
	}

	// mesh_machine_list exposes only granted tools on B to A.
	task, _ := env.tasks.Submit(ctx, c.SubmitRequest{
		CreatedBy: alice.ID, Project: c.NewProjectID(), Prompt: "check", TargetMachine: mA.ID,
	})
	claimed, _ := env.tasks.Claim(ctx, mA.ID, task.ID)
	_ = env.tasks.Start(ctx, mA.ID, task.ID, claimed.Lease.Epoch)

	listResp := callMesh(t, wsA, task.ID, claimed.Lease.Epoch, c.ToolMachineList, c.MachineListArgs{OnlineOnly: true})
	if listResp.Error != nil || listResp.Result == nil || len(listResp.Result.Content) == 0 {
		t.Fatalf("machine_list failed: %+v", listResp)
	}
	var infos []c.MachineInfo
	if err := json.Unmarshal([]byte(listResp.Result.Content[0].Text), &infos); err != nil {
		t.Fatalf("decode machine_list: %v", err)
	}
	var sawB bool
	for _, info := range infos {
		if info.ID == mB.ID {
			sawB = true
			if !slices.Equal(info.Tools, []string{c.ToolConsoleExec}) {
				t.Fatalf("expected only console_exec exposed on B, got %v", info.Tools)
			}
		}
	}
	if !sawB {
		t.Fatalf("expected B in machine_list for A, got %+v", infos)
	}
}

func TestBrokerAdminCannotBypassDeniedConsoleTunnel(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	admin, _ := env.dir.CreateUser(ctx, "admin", c.RoleAdmin)
	mA, tokA, _ := env.dir.RegisterMachine(ctx, "adm-a", admin.ID)
	mA.Tools = []string{c.ToolConsoleExec}
	_ = env.dir.UpdateMachine(ctx, mA)
	mB, tokB, _ := env.dir.RegisterMachine(ctx, "adm-b", admin.ID)
	mB.Tools = []string{c.ToolConsoleExec}
	_ = env.dir.UpdateMachine(ctx, mB)

	pubB, privB, _ := ed25519.GenerateKey(rand.Reader)
	wsA, _ := dialMachine(t, env.httpSrv.URL, tokA, c.Hello{Machine: mA.ID, Tools: mA.Tools})
	defer wsA.CloseNow()
	wsB, _ := dialMachine(t, env.httpSrv.URL, tokB, c.Hello{
		Machine: mB.ID, Tools: mB.Tools,
		AuthPubKey: pubB, AuthKeyProof: c.SignMachineKeyProof(privB),
	})
	defer wsB.CloseNow()

	// Even for same-owner admin, explicit deny on B blocks P2P tunnel open (including console_attach).
	denyB, _ := c.SignPeerPolicy(privB, c.PeerPolicyManifest{
		Machine: mB.ID, Revision: 1, AllowSameOwner: true,
		Rules:    []c.PeerPolicyEntry{{From: mA.ID, Tools: []string{}}},
		IssuedAt: env.clk.Now(),
	})
	pubEnv, _ := c.NewEnvelope(c.MsgPeerPolicyPublish, c.PeerPolicyPublish{Manifest: denyB})
	_ = wsjson.Write(ctx, wsB, pubEnv)
	var ackEnv c.Envelope
	_ = wsjson.Read(ctx, wsB, &ackEnv)
	// Drain broadcast on A.
	var syncEnv c.Envelope
	_ = wsjson.Read(ctx, wsA, &syncEnv)

	openEnv, _ := c.NewEnvelope(c.MsgTunnelOpen, c.TunnelOpenRequest{
		TunnelID: c.NewTunnelID(), Target: mB.ID, Origin: c.OriginLocal,
	})
	_ = wsjson.Write(ctx, wsA, openEnv)
	var errEnv c.Envelope
	if err := wsjson.Read(ctx, wsA, &errEnv); err != nil {
		t.Fatal(err)
	}
	if errEnv.Type != c.MsgError {
		t.Fatalf("expected MsgError when target denies admin caller, got %s", errEnv.Type)
	}
}

func TestBrokerTamperedStoredPolicyFailsClosed(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	alice, _ := env.dir.CreateUser(ctx, "alice", c.RoleMember)
	mA, tokA, _ := env.dir.RegisterMachine(ctx, "a", alice.ID)
	mB, tokB, _ := env.dir.RegisterMachine(ctx, "b", alice.ID)
	mB.Tools = []string{c.ToolConsoleExec}
	_ = env.dir.UpdateMachine(ctx, mB)

	_, privB, _ := ed25519.GenerateKey(rand.Reader)
	pB, _ := c.SignPeerPolicy(privB, c.PeerPolicyManifest{
		Machine: mB.ID, Revision: 1, AllowSameOwner: true, IssuedAt: env.clk.Now(),
	})
	_ = env.dir.UpsertPeerPolicy(ctx, pB)
	env.dir.CorruptPeerPolicyForTest(mB.ID, func(m *c.PeerPolicyManifest) {
		m.AllowSameOwner = false
	})

	wsA, _ := dialMachine(t, env.httpSrv.URL, tokA, c.Hello{Machine: mA.ID})
	defer wsA.CloseNow()
	wsB, _ := dialMachine(t, env.httpSrv.URL, tokB, c.Hello{Machine: mB.ID, Tools: mB.Tools})
	defer wsB.CloseNow()

	task, _ := env.tasks.Submit(ctx, c.SubmitRequest{
		CreatedBy: alice.ID, Project: c.NewProjectID(), Prompt: "call", TargetMachine: mA.ID,
	})
	claimed, _ := env.tasks.Claim(ctx, mA.ID, task.ID)
	_ = env.tasks.Start(ctx, mA.ID, task.ID, claimed.Lease.Epoch)

	ctxT, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	_, err := env.router.Call(ctxT, mA.ID, c.CallRequest{
		Call: c.NewToolCallID(), Task: task.ID, Epoch: claimed.Lease.Epoch,
		Target: mB.ID, Tool: c.ToolConsoleExec,
	})
	if !c.IsCode(err, c.CodeUnauthenticated) {
		t.Fatalf("expected CodeUnauthenticated on tampered DB policy, got %v", err)
	}
}
