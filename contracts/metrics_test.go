package contracts

import (
	"strings"
	"testing"
	"time"
)

type staticClock struct{ now time.Time }

func (c staticClock) Now() time.Time                         { return c.now }
func (c staticClock) After(d time.Duration) <-chan time.Time { return time.After(d) }

func TestMetricsRegistryPercentilesAndPrometheus(t *testing.T) {
	now := time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC)
	clk := staticClock{now: now}
	reg := NewMetricsRegistry("meshd", "m_1", "cloud-1", clk)
	reg.SetProviders(
		func() QueueSnapshot {
			return QueueSnapshot{QueuedTasks: 3, LeasedTasks: 1, RunningTasks: 2, OutboundQueueDepth: 5, OutboundQueueCap: 64}
		},
		func() ActiveSessionsSnapshot {
			return ActiveSessionsSnapshot{OnlineMachines: 4, ActiveP2PTunnels: 2, ActiveConsoles: 1, ActiveIMSessions: 3}
		},
		func() string { return "online" },
	)

	for i := 1; i <= 100; i++ {
		reg.ObserveLatency(MetricP2PRPC, time.Duration(i)*time.Millisecond)
	}
	reg.ObserveThroughput("p2p", 1200, 2400, 10, 12)
	reg.ObserveThroughput("cloud", 600, 600, 4, 4)
	reg.IncError(string(CodeMachineOffline))

	snap := reg.Snapshot()
	var p2p LatencySummary
	for _, s := range snap.Latency {
		if s.Series == MetricP2PRPC {
			p2p = s
		}
	}
	if p2p.Count != 100 || p2p.P50Ms != 50 || p2p.P95Ms != 95 || p2p.P99Ms != 99 {
		t.Fatalf("unexpected p2p latency summary: %+v", p2p)
	}
	if snap.Throughput[0].Channel != "p2p" || snap.Throughput[0].TotalInBytes != 1200 {
		t.Fatalf("unexpected p2p throughput: %+v", snap.Throughput[0])
	}
	prom := FormatPrometheus(snap)
	for _, want := range []string{
		`mesh_latency_ms{role="meshd",series="p2p_rpc",quantile="0.5"} 50.00`,
		`mesh_latency_ms{role="meshd",series="p2p_rpc",quantile="0.95"} 95.00`,
		`mesh_latency_ms{role="meshd",series="p2p_rpc",quantile="0.99"} 99.00`,
		`mesh_throughput_bytes_total{role="meshd",channel="p2p",dir="in"} 1200`,
		`mesh_queue_depth{role="meshd",queue="queued_tasks"} 3`,
		`mesh_active_sessions{role="meshd",kind="p2p_tunnels"} 2`,
		`mesh_errors_total{role="meshd",code="machine_offline"} 1`,
	} {
		if !strings.Contains(prom, want) {
			t.Fatalf("prometheus output missing %q:\n%s", want, prom)
		}
	}
}
