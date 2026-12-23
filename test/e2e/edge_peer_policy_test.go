package e2e_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/machine-mesh/mesh/cloud/broker"
	"github.com/machine-mesh/mesh/cloud/stun"
	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/contracts/fakes"
	"github.com/machine-mesh/mesh/machine/daemon"
	"github.com/machine-mesh/mesh/machine/wsclient"
)

func TestE2EEdgePeerPolicySovereigntyBroadcastAndTamperDefense(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	clk := c.SystemClock{}
	dir := fakes.NewDirectory()
	tasks := fakes.NewTasks(clk, dir)
	mem := fakes.NewMemory(clk)
	audit := fakes.NewAudit(clk)
	grants := fakes.NewGrantStore(clk)
	wsFake := wsclient.NewInMemory(clk)

	stunSrv, err := stun.Start(ctx, stun.Config{PrimaryAddr: "127.0.0.1:0", SecondaryAddr: "127.0.0.1:0"})
	if err != nil {
		t.Fatal(err)
	}
	defer stunSrv.Close()

	alice, _ := dir.CreateUser(ctx, "alice", c.RoleMember)
	bob, _ := dir.CreateUser(ctx, "bob", c.RoleMember)

	mA1, tokA1, _ := dir.RegisterMachine(ctx, "alice-1", alice.ID)
	mA2, tokA2, _ := dir.RegisterMachine(ctx, "alice-2", alice.ID)
	mB, tokB, _ := dir.RegisterMachine(ctx, "bob-shared", bob.ID)
	mB.Shared = true
	_ = dir.UpdateMachine(ctx, mB)
	mC, tokC, _ := dir.RegisterMachine(ctx, "alice-offline", alice.ID)

	deps := broker.Deps{
		Dir:         dir,
		Tasks:       tasks,
		Mem:         mem,
		Audit:       audit,
		Clock:       clk,
		Grants:      grants,
		STUNServers: stunSrv.Addrs(),
	}
	router := broker.NewRouter(deps)
	srv := broker.NewServer(deps, router)
	mux := http.NewServeMux()
	srv.RegisterRoutes(mux)
	httpSrv := httptest.NewServer(mux)
	defer func() {
		srv.Close()
		httpSrv.Close()
	}()
	wsURL := "ws" + strings.TrimPrefix(httpSrv.URL, "http") + "/v1/machine/connect"

	newDaemon := func(m c.Machine, tok, wd string) *daemon.Daemon {
		return daemon.New(daemon.Config{
			CloudURL:      wsURL,
			Token:         tok,
			MachineID:     m.ID,
			Owner:         m.Owner,
			WorkDir:       wd,
			Provider:      "script",
			STUNServers:   stunSrv.Addrs(),
			ReconnectBase: 100 * time.Millisecond,
			ReconnectMax:  500 * time.Millisecond,
		}, wsFake)
	}
	wdA2 := t.TempDir()
	dA1 := newDaemon(mA1, tokA1, t.TempDir())
	dA2 := newDaemon(mA2, tokA2, wdA2)
	dB := newDaemon(mB, tokB, t.TempDir())
	dC := newDaemon(mC, tokC, t.TempDir())

	runCtx, runCancel := context.WithCancel(ctx)
	doneA1, doneA2, doneB := make(chan error, 1), make(chan error, 1), make(chan error, 1)
	go func() { doneA1 <- dA1.Run(runCtx) }()
	go func() { doneA2 <- dA2.Run(runCtx) }()
	go func() { doneB <- dB.Run(runCtx) }()
	defer func() {
		runCancel()
		<-doneA1
		<-doneA2
		<-doneB
	}()

	waitUntil(t, 5*time.Second, "A1, A2, B online and policies published", func() bool {
		if !router.Online(mA1.ID) || !router.Online(mA2.ID) || !router.Online(mB.ID) {
			return false
		}
		_, errB := dir.PeerPolicy(ctx, mB.ID)
		_, errA2 := dir.PeerPolicy(ctx, mA2.ID)
		return errB == nil && errA2 == nil
	})

	// 1. Cross-owner default DENY (even though B.Shared=true).
	echoArgs, _ := json.Marshal(c.ConsoleExecArgs{Command: "echo hi"})
	callA1ToB, _ := json.Marshal(c.MachineCallArgs{Machine: mB.ID, Tool: c.ToolConsoleExec, Arguments: echoArgs})
	if _, err := dA1.ToolCallForTest(ctx, c.ToolMachineCall, callA1ToB); !c.IsCode(err, c.CodeDenied) {
		t.Fatalf("expected cross-owner default CodeDenied A1->B, got %v", err)
	}

	// 2. Same-owner default ALLOW (A1 -> A2).
	callA1ToA2, _ := json.Marshal(c.MachineCallArgs{Machine: mA2.ID, Tool: c.ToolConsoleExec, Arguments: echoArgs})
	if _, err := dA1.ToolCallForTest(ctx, c.ToolMachineCall, callA1ToA2); err != nil {
		t.Fatalf("expected same-owner default allow A1->A2, got %v", err)
	}

	// 3. Forged policy for B signed by attacker rejected by cloud.
	_, roguePriv, _ := ed25519.GenerateKey(rand.Reader)
	forged, _ := c.SignPeerPolicy(roguePriv, c.PeerPolicyManifest{
		Machine: mB.ID, Revision: 9, AllowSameOwner: true,
		Rules:    []c.PeerPolicyEntry{{From: mA1.ID, Tools: []string{"*"}}},
		IssuedAt: clk.Now(),
	})
	if err := dir.UpsertPeerPolicy(ctx, forged); !c.IsCode(err, c.CodeUnauthenticated) {
		t.Fatalf("expected forged policy rejected, got %v", err)
	}

	// 4. Target machine B locally grants A1 console_exec only -> cloud broadcasts to A1.
	oldB, _ := dB.LocalPeerPolicy()
	if _, err := dB.UpdateLocalPeerPolicy(ctx, func(m *c.PeerPolicyManifest) {
		m.Rules = []c.PeerPolicyEntry{{From: mA1.ID, Tools: []string{c.ToolConsoleExec}}}
	}); err != nil {
		t.Fatalf("dB.UpdateLocalPeerPolicy: %v", err)
	}
	waitUntil(t, 5*time.Second, "A1 caches B rev2", func() bool {
		for _, acc := range dA1.PeerPolicyStatus().Accessible {
			if acc.MachineID == mB.ID && acc.Revision == oldB.Revision+1 && slices.Equal(acc.Tools, []string{c.ToolConsoleExec}) {
				return true
			}
		}
		return false
	})

	// Granted tool succeeds; ungranted tool fails.
	if _, err := dA1.ToolCallForTest(ctx, c.ToolMachineCall, callA1ToB); err != nil {
		t.Fatalf("expected granted A1->B console_exec to succeed, got %v", err)
	}
	spawnArgs, _ := json.Marshal(c.MachineCallArgs{Machine: mB.ID, Tool: c.ToolAgentSpawn, Arguments: json.RawMessage(`{"provider":"script","prompt":"x"}`)})
	if _, err := dA1.ToolCallForTest(ctx, c.ToolMachineCall, spawnArgs); !c.IsCode(err, c.CodeDenied) {
		t.Fatalf("expected ungranted A1->B agent_spawn denied, got %v", err)
	}

	// 5. Rollback replay of B's older rev1 rejected by cloud.
	if err := dir.UpsertPeerPolicy(ctx, oldB); !c.IsCode(err, c.CodeConflict) {
		t.Fatalf("expected rollback conflict on cloud, got %v", err)
	}

	// 6. Same-owner explicit deny: A2 blocks A1 -> A1->A2 immediately denied and P2P tunnel closed.
	if _, err := dA2.UpdateLocalPeerPolicy(ctx, func(m *c.PeerPolicyManifest) {
		m.Rules = []c.PeerPolicyEntry{{From: mA1.ID, Tools: []string{}}}
	}); err != nil {
		t.Fatalf("dA2.UpdateLocalPeerPolicy deny: %v", err)
	}
	waitUntil(t, 5*time.Second, "A2 deny propagated and tunnel closed", func() bool {
		p, err := dir.PeerPolicy(ctx, mA2.ID)
		if err != nil || p.Revision < 2 {
			return false
		}
		if dA1.TunnelManager() != nil && dA1.TunnelManager().HasActiveTunnel(mA2.ID) {
			return false
		}
		return true
	})
	if _, err := dA1.ToolCallForTest(ctx, c.ToolMachineCall, callA1ToA2); !c.IsCode(err, c.CodeDenied) {
		t.Fatalf("expected explicit deny A1->A2 CodeDenied, got %v", err)
	}

	// 7. Defense-in-depth: even if cloud forwards MsgCallInvoke bypassing broker policy, A2 denies locally
	// and never executes the command.
	sentinelArgs, _ := json.Marshal(c.ConsoleExecArgs{Command: writeFileShellCmd("pwned.txt", "bypassed")})
	invEnv, _ := c.NewEnvelope(c.MsgCallInvoke, c.CallInvoke{
		Call: c.NewToolCallID(), Caller: mA1.ID, OnBehalfOf: alice.ID,
		Tool: c.ToolConsoleExec, Arguments: sentinelArgs, Hop: 1,
	})
	if err := router.Send(ctx, mA2.ID, invEnv); err != nil {
		t.Fatalf("router.Send raw CallInvoke: %v", err)
	}
	time.Sleep(300 * time.Millisecond)
	if _, statErr := os.Stat(filepath.Join(wdA2, "pwned.txt")); statErr == nil {
		t.Fatal("compromised cloud CallInvoke bypassed A2 local peer policy and created pwned.txt")
	}

	// 8. Offline machine C connects later and receives B's verified policy via Welcome.
	cCtx, cCancel := context.WithCancel(runCtx)
	doneC := make(chan error, 1)
	go func() { doneC <- dC.Run(cCtx) }()
	defer func() {
		cCancel()
		<-doneC
	}()
	waitUntil(t, 5*time.Second, "offline C catches up B policy via Welcome", func() bool {
		for _, cp := range dC.PeerPolicyStatus().CachedPeers {
			if cp.MachineID == mB.ID && cp.Manifest.Revision == oldB.Revision+1 {
				return true
			}
		}
		return false
	})

	// 9. Admin HTTP API: POST /v1/admin/peer-rules returns 403 Denied; GET returns verified manifests.
	// Placed last because newRealStack skips when TEST_DATABASE_URL is not configured.
	stack := newRealStack(t)
	if err := runMeshctlErr(stack.httpSrv.URL, stack.adminToken, "machine", "grant-peer", "--from", "a", "--to", "b", "--tools", "console_exec"); !c.IsCode(err, c.CodeDenied) {
		t.Fatalf("expected meshctl grant-peer CodeDenied, got %v", err)
	}
	reqPost, _ := http.NewRequestWithContext(ctx, http.MethodPost, stack.httpSrv.URL+c.RouteAdminPeerRules, strings.NewReader(`{"from":"a","to":"b","tools":["*"]}`))
	reqPost.Header.Set("Authorization", "Bearer "+stack.adminToken)
	respPost, err := http.DefaultClient.Do(reqPost)
	if err != nil {
		t.Fatal(err)
	}
	respPost.Body.Close()
	if respPost.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 on POST %s, got %d", c.RouteAdminPeerRules, respPost.StatusCode)
	}
	reqGet, _ := http.NewRequestWithContext(ctx, http.MethodGet, stack.httpSrv.URL+c.RouteAdminPeerRules, nil)
	reqGet.Header.Set("Authorization", "Bearer "+stack.adminToken)
	respGet, err := http.DefaultClient.Do(reqGet)
	if err != nil {
		t.Fatal(err)
	}
	respGet.Body.Close()
	if respGet.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on GET %s, got %d", c.RouteAdminPeerRules, respGet.StatusCode)
	}
}
