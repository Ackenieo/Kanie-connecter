package e2e_test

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
	"github.com/machine-mesh/mesh/cloud/imgw"
	"github.com/machine-mesh/mesh/cloud/stun"
	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/contracts/fakes"
	"github.com/machine-mesh/mesh/machine/daemon"
	"github.com/machine-mesh/mesh/machine/wsclient"
)

func TestE2EP2PTunnelObservabilityAndIMSession(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	clk := c.SystemClock{}
	dir := fakes.NewDirectory()
	tasks := fakes.NewTasks(clk, dir)
	mem := fakes.NewMemory(clk)
	audit := fakes.NewAudit(clk)
	grants := fakes.NewGrantStore(clk)
	imSessions := fakes.NewIMSessions()
	metrics := c.NewMetricsRegistry("meshd", "cloud", "meshd", clk)
	wsFake := wsclient.NewInMemory(clk)

	stunSrv, err := stun.Start(ctx, stun.Config{PrimaryAddr: "127.0.0.1:0", SecondaryAddr: "127.0.0.1:0"})
	if err != nil {
		t.Fatal(err)
	}
	defer stunSrv.Close()

	alice, err := dir.CreateUser(ctx, "alice", c.RoleMember)
	if err != nil {
		t.Fatal(err)
	}
	mA, tokA, err := dir.RegisterMachine(ctx, "peer-a", alice.ID)
	if err != nil {
		t.Fatal(err)
	}
	mA.Tools = append([]string(nil), c.LocalTools...)
	_ = dir.UpdateMachine(ctx, mA)
	mB, tokB, err := dir.RegisterMachine(ctx, "peer-b", alice.ID)
	if err != nil {
		t.Fatal(err)
	}
	mB.Tools = append([]string(nil), c.LocalTools...)
	_ = dir.UpdateMachine(ctx, mB)

	im := fakes.NewIM()
	gw := imgw.NewGateway(imgw.Config{}, imgw.Deps{
		IM:         im,
		Dir:        dir,
		Tasks:      tasks,
		Mem:        mem,
		IMSessions: imSessions,
		Audit:      audit,
		Clock:      clk,
		Routing:    dir,
	})

	deps := broker.Deps{
		Dir:            dir,
		Tasks:          tasks,
		Mem:            mem,
		Audit:          audit,
		Clock:          clk,
		Grants:         grants,
		Metrics:        metrics,
		STUNServers:    stunSrv.Addrs(),
		OnTaskTerminal: gw.RecordTaskTerminal,
	}
	router := broker.NewRouter(deps)
	srv := broker.NewServer(deps, router)
	metrics.SetProviders(
		func() c.QueueSnapshot {
			qs := tasks.QueueStats()
			d, capV, _, _ := router.QueueAndSessionStats()
			qs.OutboundQueueDepth = d
			qs.OutboundQueueCap = capV
			return qs
		},
		func() c.ActiveSessionsSnapshot {
			_, _, onlineM, consoles := router.QueueAndSessionStats()
			tunnels := router.ActiveTunnelSnapshots()
			imList, _ := imSessions.ListActiveIMSessions(ctx, 50)
			return c.ActiveSessionsSnapshot{
				OnlineMachines:   onlineM,
				ActiveP2PTunnels: len(tunnels),
				ActiveConsoles:   consoles,
				ActiveIMSessions: len(imList),
				Tunnels:          tunnels,
			}
		},
		func() string { return "online" },
	)

	mux := http.NewServeMux()
	srv.RegisterRoutes(mux)
	mux.HandleFunc("GET "+c.RouteMetrics, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		_, _ = w.Write([]byte(c.FormatPrometheus(metrics.Snapshot())))
	})
	httpSrv := httptest.NewServer(mux)
	defer func() {
		srv.Close()
		httpSrv.Close()
	}()
	wsURL := "ws" + strings.TrimPrefix(httpSrv.URL, "http") + "/v1/machine/connect"

	dirA := t.TempDir()
	dirB := t.TempDir()
	dA := daemon.New(daemon.Config{
		CloudURL:      wsURL,
		Token:         tokA,
		MachineID:     mA.ID,
		WorkDir:       dirA,
		STUNServers:   stunSrv.Addrs(),
		Metrics:       c.NewMetricsRegistry("meshagent", string(mA.ID), "peer-a", clk),
		ReconnectBase: 100 * time.Millisecond,
		ReconnectMax:  500 * time.Millisecond,
	}, wsFake)
	dB := daemon.New(daemon.Config{
		CloudURL:      wsURL,
		Token:         tokB,
		MachineID:     mB.ID,
		WorkDir:       dirB,
		STUNServers:   stunSrv.Addrs(),
		Metrics:       c.NewMetricsRegistry("meshagent", string(mB.ID), "peer-b", clk),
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

	waitUntil(t, 5*time.Second, "both peers online", func() bool {
		return router.Online(mA.ID) && router.Online(mB.ID)
	})
	time.Sleep(250 * time.Millisecond)

	// 1. Hybrid P2P upgrade & direct RPC.
	args, _ := json.Marshal(c.MachineCallArgs{Machine: mB.ID, Tool: c.ToolAgentList, Arguments: json.RawMessage(`{}`)})
	if _, err := dA.ToolCallForTest(ctx, c.ToolMachineCall, args); err != nil {
		t.Fatalf("first machine_call failed: %v", err)
	}
	waitUntil(t, 5*time.Second, "active P2P tunnel A->B", func() bool {
		return dA.TunnelManager() != nil && dA.TunnelManager().HasActiveTunnel(mB.ID)
	})
	if _, err := dA.ToolCallForTest(ctx, c.ToolMachineCall, args); err != nil {
		t.Fatalf("second direct P2P machine_call failed: %v", err)
	}

	// 2. Direct P2P file push bypassing cloud disk staging.
	if err := os.WriteFile(filepath.Join(dirA, "doc.txt"), []byte("e2e-p2p-payload"), 0o600); err != nil {
		t.Fatal(err)
	}
	pushArgs, _ := json.Marshal(c.FilePushArgs{Target: mB.ID, Src: "doc.txt", Dst: "doc.txt"})
	if _, err := dA.ToolCallForTest(ctx, c.ToolFilePush, pushArgs); err != nil {
		t.Fatalf("direct file_push failed: %v", err)
	}
	if got, err := os.ReadFile(filepath.Join(dirB, "doc.txt")); err != nil || string(got) != "e2e-p2p-payload" {
		t.Fatalf("file content mismatch: %q err=%v", string(got), err)
	}

	// 3. Prometheus /metrics reports quantiles, throughput, queues, active tunnels.
	resp, err := http.Get(httpSrv.URL + c.RouteMetrics)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("/metrics status = %d", resp.StatusCode)
	}
	buf := make([]byte, 16384)
	n, _ := resp.Body.Read(buf)
	body := string(buf[:n])
	for _, want := range []string{"mesh_latency_ms", "mesh_throughput_bytes_total", "mesh_queue_depth", "mesh_active_sessions"} {
		if !strings.Contains(body, want) {
			t.Fatalf("/metrics missing %q:\n%s", want, body)
		}
	}

	// 4. Broker Revoke immediately closes active P2P tunnel on peer A.
	srv.Revoke(mB.ID, "e2e revoke")
	waitUntil(t, 3*time.Second, "P2P tunnel closed after revoke", func() bool {
		return !dA.TunnelManager().HasActiveTunnel(mB.ID)
	})
}
