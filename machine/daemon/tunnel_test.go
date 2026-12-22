package daemon

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/machine-mesh/mesh/cloud/broker"
	"github.com/machine-mesh/mesh/cloud/stun"
	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/contracts/fakes"
	"github.com/machine-mesh/mesh/machine/wsclient"
)

func TestDaemonHybridP2PRPCFileAndCloudOutageSurvival(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	clk := c.SystemClock{}
	dir := fakes.NewDirectory()
	tasks := fakes.NewTasks(clk, dir)
	audit := fakes.NewAudit(clk)
	mem := fakes.NewMemory(clk)
	grants := fakes.NewGrantStore(clk)
	wsFake := wsclient.NewInMemory(clk)

	stunSrv, err := stun.Start(ctx, stun.Config{PrimaryAddr: "127.0.0.1:0", SecondaryAddr: "127.0.0.1:0"})
	if err != nil {
		t.Fatal(err)
	}
	defer stunSrv.Close()

	u, err := dir.CreateUser(ctx, "alice", c.RoleMember)
	if err != nil {
		t.Fatal(err)
	}
	mA, tokA, err := dir.RegisterMachine(ctx, "m-a", u.ID)
	if err != nil {
		t.Fatal(err)
	}
	mA.Tools = append([]string(nil), c.LocalTools...)
	_ = dir.UpdateMachine(ctx, mA)
	mB, tokB, err := dir.RegisterMachine(ctx, "m-b", u.ID)
	if err != nil {
		t.Fatal(err)
	}
	mB.Tools = append([]string(nil), c.LocalTools...)
	_ = dir.UpdateMachine(ctx, mB)

	bMetrics := c.NewMetricsRegistry("meshd", "cloud", "cloud", clk)
	deps := broker.Deps{
		Dir:         dir,
		Tasks:       tasks,
		Mem:         mem,
		Audit:       audit,
		Clock:       clk,
		Grants:      grants,
		Metrics:     bMetrics,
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

	dirA := t.TempDir()
	dirB := t.TempDir()
	metricsA := c.NewMetricsRegistry("meshagent", string(mA.ID), "m-a", clk)
	dA := New(Config{
		CloudURL:      wsURL,
		Token:         tokA,
		MachineID:     mA.ID,
		WorkDir:       dirA,
		STUNServers:   stunSrv.Addrs(),
		Metrics:       metricsA,
		ReconnectBase: 100 * time.Millisecond,
		ReconnectMax:  500 * time.Millisecond,
	}, wsFake)
	dB := New(Config{
		CloudURL:      wsURL,
		Token:         tokB,
		MachineID:     mB.ID,
		WorkDir:       dirB,
		STUNServers:   stunSrv.Addrs(),
		ReconnectBase: 100 * time.Millisecond,
		ReconnectMax:  500 * time.Millisecond,
	}, wsFake)

	runCtx, runCancel := context.WithCancel(ctx)
	doneA := make(chan error, 1)
	doneB := make(chan error, 1)
	go func() { doneA <- dA.Run(runCtx) }()
	go func() { doneB <- dB.Run(runCtx) }()
	defer func() {
		runCancel()
		<-doneA
		<-doneB
	}()

	waitFor(t, 5*time.Second, func() bool {
		return router.Online(mA.ID) && router.Online(mB.ID) && dA.isCloudOnline() && dB.isCloudOnline()
	})
	// Allow async STUN report to land on broker.
	time.Sleep(250 * time.Millisecond)

	// 1. First RPC triggers cloud fallback AND background P2P upgrade.
	callArgs, _ := json.Marshal(c.MachineCallArgs{
		Machine:   mB.ID,
		Tool:      c.ToolAgentList,
		Arguments: json.RawMessage(`{}`),
	})
	if _, err := dA.execMachineCall(ctx, nil, c.RoleTeamLead, callArgs); err != nil {
		t.Fatalf("first machine_call via cloud failed: %v", err)
	}
	waitFor(t, 5*time.Second, func() bool {
		return dA.TunnelManager() != nil && dA.TunnelManager().HasActiveTunnel(mB.ID)
	})

	// 2. Second RPC rides directly over P2P QUIC tunnel.
	if _, err := dA.execMachineCall(ctx, nil, c.RoleTeamLead, callArgs); err != nil {
		t.Fatalf("second machine_call via P2P failed: %v", err)
	}
	var p2pCount int64
	for _, ls := range dA.MetricsSnapshot().Latency {
		if ls.Series == c.MetricP2PRPC {
			p2pCount = ls.Count
		}
	}
	if p2pCount < 1 {
		t.Fatalf("expected p2p_rpc count >= 1, got %d", p2pCount)
	}

	// 3. Direct file push & pull bypass cloud /v1/xfer entirely (no XferURL configured!).
	srcPath := filepath.Join(dirA, "hello.txt")
	if err := os.WriteFile(srcPath, []byte("direct-p2p-file"), 0o600); err != nil {
		t.Fatal(err)
	}
	pushRes, err := dA.toolFilePush(ctx, nil, json.RawMessage(`{"target":"`+string(mB.ID)+`","src":"hello.txt","dst":"got.txt"}`))
	if err != nil {
		t.Fatalf("direct toolFilePush failed: %v", err)
	}
	if got, err := os.ReadFile(filepath.Join(dirB, "got.txt")); err != nil || string(got) != "direct-p2p-file" {
		t.Fatalf("pushed file mismatch: %q err=%v", string(got), err)
	}
	if pushRes.Size != int64(len("direct-p2p-file")) {
		t.Fatalf("unexpected push size: %+v", pushRes)
	}

	// 4. Close cloud server completely: existing direct P2P RPC must keep working!
	srv.Close()
	httpSrv.Close()
	waitFor(t, 3*time.Second, func() bool {
		return !dA.isCloudOnline()
	})
	if _, err := dA.execMachineCall(ctx, nil, c.RoleTeamLead, callArgs); err != nil {
		t.Fatalf("P2P RPC during cloud outage failed: %v", err)
	}
}

func waitFor(t *testing.T, timeout time.Duration, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("condition not met within %s", timeout)
}
