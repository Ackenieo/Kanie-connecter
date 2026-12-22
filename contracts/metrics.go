package contracts

import (
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	metricsRingCap       = 1024
	metricsWindowSeconds = 60
)

// Fixed-cardinality latency series names.
const (
	MetricP2PRPC       = "p2p_rpc"
	MetricCloudRPC     = "cloud_rpc"
	MetricP2PXfer      = "p2p_xfer"
	MetricCloudXfer    = "cloud_xfer"
	MetricP2PConsole   = "p2p_console"
	MetricCloudConsole = "cloud_console"
	MetricWSControl    = "ws_control"
)

var defaultLatencySeries = []string{
	MetricP2PRPC,
	MetricCloudRPC,
	MetricP2PXfer,
	MetricCloudXfer,
	MetricP2PConsole,
	MetricCloudConsole,
	MetricWSControl,
}

// LatencySummary holds exact percentile statistics over a bounded ring buffer.
type LatencySummary struct {
	Series string  `json:"series"`
	Count  int64   `json:"count"`
	P50Ms  float64 `json:"p50_ms"`
	P95Ms  float64 `json:"p95_ms"`
	P99Ms  float64 `json:"p99_ms"`
	AvgMs  float64 `json:"avg_ms"`
	MaxMs  float64 `json:"max_ms"`
}

// ThroughputSummary holds rolling-window rates and monotonic totals.
type ThroughputSummary struct {
	Channel        string  `json:"channel"` // "p2p" | "cloud"
	InBytesPerSec  float64 `json:"in_bytes_per_sec"`
	OutBytesPerSec float64 `json:"out_bytes_per_sec"`
	InMsgsPerSec   float64 `json:"in_msgs_per_sec"`
	OutMsgsPerSec  float64 `json:"out_msgs_per_sec"`
	TotalInBytes   int64   `json:"total_in_bytes"`
	TotalOutBytes  int64   `json:"total_out_bytes"`
	TotalInMsgs    int64   `json:"total_in_msgs"`
	TotalOutMsgs   int64   `json:"total_out_msgs"`
}

// QueueSnapshot reports task queue and outbound control queue depths.
type QueueSnapshot struct {
	QueuedTasks        int `json:"queued_tasks"`
	LeasedTasks        int `json:"leased_tasks"`
	RunningTasks       int `json:"running_tasks"`
	OutboundQueueDepth int `json:"outbound_queue_depth"`
	OutboundQueueCap   int `json:"outbound_queue_cap"`
}

// ActiveSessionsSnapshot reports current active machine, tunnel, and session counts.
type ActiveSessionsSnapshot struct {
	OnlineMachines      int                `json:"online_machines"`
	ActiveP2PTunnels    int                `json:"active_p2p_tunnels"`
	ActiveAgentSessions int                `json:"active_agent_sessions"`
	ActiveConsoles      int                `json:"active_consoles"`
	ActiveIMSessions    int                `json:"active_im_sessions"`
	Tunnels             []TunnelStatusItem `json:"tunnels,omitempty"`
}

// MetricsSnapshot is the credential-free JSON DTO served by /v1/metrics/snapshot
// and rendered by the built-in dashboards.
type MetricsSnapshot struct {
	Role        string                 `json:"role"` // "meshd" | "meshagent"
	NodeID      string                 `json:"node_id,omitempty"`
	NodeName    string                 `json:"node_name,omitempty"`
	CloudState  string                 `json:"cloud_state,omitempty"`
	Timestamp   time.Time              `json:"timestamp"`
	UptimeSecs  int64                  `json:"uptime_seconds"`
	Latency     []LatencySummary       `json:"latency"`
	Throughput  []ThroughputSummary    `json:"throughput"`
	Queue       QueueSnapshot          `json:"queue"`
	Sessions    ActiveSessionsSnapshot `json:"sessions"`
	ErrorCounts map[string]int64       `json:"error_counts,omitempty"`
}

// QueueStatsProvider is optionally implemented by TaskService stores.
type QueueStatsProvider interface {
	QueueStats() QueueSnapshot
}

type ringLatency struct {
	mu      sync.Mutex
	samples [metricsRingCap]float64
	head    int
	filled  int
	count   int64
	sum     float64
	maxVal  float64
}

func (r *ringLatency) observe(ms float64) {
	if ms < 0 || math.IsNaN(ms) || math.IsInf(ms, 0) {
		return
	}
	r.mu.Lock()
	r.samples[r.head] = ms
	r.head = (r.head + 1) % metricsRingCap
	if r.filled < metricsRingCap {
		r.filled++
	}
	r.count++
	r.sum += ms
	if ms > r.maxVal {
		r.maxVal = ms
	}
	r.mu.Unlock()
}

func (r *ringLatency) summary(name string) LatencySummary {
	r.mu.Lock()
	n := r.filled
	count := r.count
	sum := r.sum
	maxVal := r.maxVal
	if n == 0 {
		r.mu.Unlock()
		return LatencySummary{Series: name}
	}
	buf := make([]float64, n)
	copy(buf, r.samples[:n])
	r.mu.Unlock()

	sort.Float64s(buf)
	return LatencySummary{
		Series: name,
		Count:  count,
		P50Ms:  round2(percentile(buf, 0.50)),
		P95Ms:  round2(percentile(buf, 0.95)),
		P99Ms:  round2(percentile(buf, 0.99)),
		AvgMs:  round2(sum / float64(count)),
		MaxMs:  round2(maxVal),
	}
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func round2(v float64) float64 {
	return math.Round(v*100) / 100
}

type bucketSecond struct {
	sec      int64
	inBytes  int64
	outBytes int64
	inMsgs   int64
	outMsgs  int64
}

type throughputTracker struct {
	mu      sync.Mutex
	buckets [metricsWindowSeconds]bucketSecond
	totInB  int64
	totOutB int64
	totInM  int64
	totOutM int64
}

func (t *throughputTracker) record(nowSec, inBytes, outBytes, inMsgs, outMsgs int64) {
	idx := int(((nowSec % metricsWindowSeconds) + metricsWindowSeconds) % metricsWindowSeconds)
	t.mu.Lock()
	b := &t.buckets[idx]
	if b.sec != nowSec {
		*b = bucketSecond{sec: nowSec}
	}
	b.inBytes += inBytes
	b.outBytes += outBytes
	b.inMsgs += inMsgs
	b.outMsgs += outMsgs
	t.totInB += inBytes
	t.totOutB += outBytes
	t.totInM += inMsgs
	t.totOutM += outMsgs
	t.mu.Unlock()
}

func (t *throughputTracker) summary(channel string, nowSec int64) ThroughputSummary {
	const window = int64(metricsWindowSeconds)
	var inB, outB, inM, outM int64
	t.mu.Lock()
	for i := range t.buckets {
		b := t.buckets[i]
		if b.sec > 0 && nowSec-b.sec >= 0 && nowSec-b.sec < window {
			inB += b.inBytes
			outB += b.outBytes
			inM += b.inMsgs
			outM += b.outMsgs
		}
	}
	totInB, totOutB, totInM, totOutM := t.totInB, t.totOutB, t.totInM, t.totOutM
	t.mu.Unlock()

	denom := float64(metricsWindowSeconds)
	return ThroughputSummary{
		Channel:        channel,
		InBytesPerSec:  round2(float64(inB) / denom),
		OutBytesPerSec: round2(float64(outB) / denom),
		InMsgsPerSec:   round2(float64(inM) / denom),
		OutMsgsPerSec:  round2(float64(outM) / denom),
		TotalInBytes:   totInB,
		TotalOutBytes:  totOutB,
		TotalInMsgs:    totInM,
		TotalOutMsgs:   totOutM,
	}
}

// MetricsRegistry collects low-overhead latency, throughput, queue, and session metrics.
type MetricsRegistry struct {
	role      string
	nodeID    string
	nodeName  string
	clock     Clock
	startedAt time.Time

	latencies  map[string]*ringLatency
	throughput map[string]*throughputTracker

	mu           sync.RWMutex
	errors       map[string]int64
	queueFn      func() QueueSnapshot
	sessionsFn   func() ActiveSessionsSnapshot
	cloudStateFn func() string
}

// NewMetricsRegistry creates a fixed-cardinality metrics collector.
func NewMetricsRegistry(role, nodeID, nodeName string, clock Clock) *MetricsRegistry {
	if clock == nil {
		clock = SystemClock{}
	}
	lats := make(map[string]*ringLatency, len(defaultLatencySeries))
	for _, s := range defaultLatencySeries {
		lats[s] = &ringLatency{}
	}
	return &MetricsRegistry{
		role:      role,
		nodeID:    nodeID,
		nodeName:  nodeName,
		clock:     clock,
		startedAt: clock.Now(),
		latencies: lats,
		throughput: map[string]*throughputTracker{
			"p2p":   {},
			"cloud": {},
		},
		errors: make(map[string]int64),
	}
}

// SetProviders binds dynamic snapshot callbacks for queues, active sessions, and state.
func (m *MetricsRegistry) SetProviders(
	queueFn func() QueueSnapshot,
	sessionsFn func() ActiveSessionsSnapshot,
	cloudStateFn func() string,
) {
	m.mu.Lock()
	m.queueFn = queueFn
	m.sessionsFn = sessionsFn
	m.cloudStateFn = cloudStateFn
	m.mu.Unlock()
}

// SetNodeMeta updates node identity metadata once registration completes.
func (m *MetricsRegistry) SetNodeMeta(nodeID, nodeName string) {
	m.mu.Lock()
	m.nodeID = nodeID
	m.nodeName = nodeName
	m.mu.Unlock()
}

// ObserveLatency records a duration sample for a known series.
func (m *MetricsRegistry) ObserveLatency(series string, d time.Duration) {
	if m == nil {
		return
	}
	r := m.latencies[series]
	if r == nil {
		return
	}
	r.observe(float64(d) / float64(time.Millisecond))
}

// ObserveThroughput records bytes and message counts on channel "p2p" or "cloud".
func (m *MetricsRegistry) ObserveThroughput(channel string, inBytes, outBytes, inMsgs, outMsgs int64) {
	if m == nil {
		return
	}
	tr := m.throughput[channel]
	if tr == nil {
		return
	}
	tr.record(m.clock.Now().Unix(), inBytes, outBytes, inMsgs, outMsgs)
}

// IncError increments a bounded error counter by contract code.
func (m *MetricsRegistry) IncError(code string) {
	if m == nil || code == "" {
		return
	}
	m.mu.Lock()
	if len(m.errors) < 64 {
		m.errors[code]++
	} else if _, ok := m.errors[code]; ok {
		m.errors[code]++
	}
	m.mu.Unlock()
}

// Snapshot builds a point-in-time MetricsSnapshot.
func (m *MetricsRegistry) Snapshot() MetricsSnapshot {
	now := m.clock.Now()
	nowSec := now.Unix()

	m.mu.RLock()
	nodeID, nodeName := m.nodeID, m.nodeName
	qFn, sFn, csFn := m.queueFn, m.sessionsFn, m.cloudStateFn
	errs := make(map[string]int64, len(m.errors))
	for k, v := range m.errors {
		errs[k] = v
	}
	m.mu.RUnlock()

	lats := make([]LatencySummary, 0, len(defaultLatencySeries))
	for _, s := range defaultLatencySeries {
		lats = append(lats, m.latencies[s].summary(s))
	}
	tp := []ThroughputSummary{
		m.throughput["p2p"].summary("p2p", nowSec),
		m.throughput["cloud"].summary("cloud", nowSec),
	}

	var q QueueSnapshot
	if qFn != nil {
		q = qFn()
	}
	var sess ActiveSessionsSnapshot
	if sFn != nil {
		sess = sFn()
		sess.Tunnels = slices.Clone(sess.Tunnels)
	}
	cloudState := ""
	if csFn != nil {
		cloudState = csFn()
	}

	return MetricsSnapshot{
		Role:        m.role,
		NodeID:      nodeID,
		NodeName:    nodeName,
		CloudState:  cloudState,
		Timestamp:   now.UTC(),
		UptimeSecs:  int64(now.Sub(m.startedAt).Seconds()),
		Latency:     lats,
		Throughput:  tp,
		Queue:       q,
		Sessions:    sess,
		ErrorCounts: errs,
	}
}

// FormatPrometheus renders snap in standard Prometheus text exposition format (0.0.4).
func FormatPrometheus(snap MetricsSnapshot) string {
	var b strings.Builder
	role := sanitizePromLabel(snap.Role)

	b.WriteString("# HELP mesh_uptime_seconds Process uptime in seconds.\n")
	b.WriteString("# TYPE mesh_uptime_seconds gauge\n")
	fmt.Fprintf(&b, "mesh_uptime_seconds{role=%q} %d\n", role, snap.UptimeSecs)

	b.WriteString("# HELP mesh_latency_ms Message latency quantiles in milliseconds.\n")
	b.WriteString("# TYPE mesh_latency_ms gauge\n")
	b.WriteString("# HELP mesh_latency_count Total observed latency samples.\n")
	b.WriteString("# TYPE mesh_latency_count counter\n")
	for _, ls := range snap.Latency {
		s := sanitizePromLabel(ls.Series)
		fmt.Fprintf(&b, "mesh_latency_ms{role=%q,series=%q,quantile=\"0.5\"} %.2f\n", role, s, ls.P50Ms)
		fmt.Fprintf(&b, "mesh_latency_ms{role=%q,series=%q,quantile=\"0.95\"} %.2f\n", role, s, ls.P95Ms)
		fmt.Fprintf(&b, "mesh_latency_ms{role=%q,series=%q,quantile=\"0.99\"} %.2f\n", role, s, ls.P99Ms)
		fmt.Fprintf(&b, "mesh_latency_ms{role=%q,series=%q,quantile=\"avg\"} %.2f\n", role, s, ls.AvgMs)
		fmt.Fprintf(&b, "mesh_latency_count{role=%q,series=%q} %d\n", role, s, ls.Count)
	}

	b.WriteString("# HELP mesh_throughput_bytes_total Cumulative bytes transferred by channel.\n")
	b.WriteString("# TYPE mesh_throughput_bytes_total counter\n")
	b.WriteString("# HELP mesh_throughput_bytes_per_sec Rolling 60s byte throughput by channel.\n")
	b.WriteString("# TYPE mesh_throughput_bytes_per_sec gauge\n")
	b.WriteString("# HELP mesh_throughput_msgs_total Cumulative messages transferred by channel.\n")
	b.WriteString("# TYPE mesh_throughput_msgs_total counter\n")
	b.WriteString("# HELP mesh_throughput_msgs_per_sec Rolling 60s message rate by channel.\n")
	b.WriteString("# TYPE mesh_throughput_msgs_per_sec gauge\n")
	for _, tp := range snap.Throughput {
		ch := sanitizePromLabel(tp.Channel)
		fmt.Fprintf(&b, "mesh_throughput_bytes_total{role=%q,channel=%q,dir=\"in\"} %d\n", role, ch, tp.TotalInBytes)
		fmt.Fprintf(&b, "mesh_throughput_bytes_total{role=%q,channel=%q,dir=\"out\"} %d\n", role, ch, tp.TotalOutBytes)
		fmt.Fprintf(&b, "mesh_throughput_bytes_per_sec{role=%q,channel=%q,dir=\"in\"} %.2f\n", role, ch, tp.InBytesPerSec)
		fmt.Fprintf(&b, "mesh_throughput_bytes_per_sec{role=%q,channel=%q,dir=\"out\"} %.2f\n", role, ch, tp.OutBytesPerSec)
		fmt.Fprintf(&b, "mesh_throughput_msgs_total{role=%q,channel=%q,dir=\"in\"} %d\n", role, ch, tp.TotalInMsgs)
		fmt.Fprintf(&b, "mesh_throughput_msgs_total{role=%q,channel=%q,dir=\"out\"} %d\n", role, ch, tp.TotalOutMsgs)
		fmt.Fprintf(&b, "mesh_throughput_msgs_per_sec{role=%q,channel=%q,dir=\"in\"} %.2f\n", role, ch, tp.InMsgsPerSec)
		fmt.Fprintf(&b, "mesh_throughput_msgs_per_sec{role=%q,channel=%q,dir=\"out\"} %.2f\n", role, ch, tp.OutMsgsPerSec)
	}

	b.WriteString("# HELP mesh_queue_depth Queue depth gauges.\n")
	b.WriteString("# TYPE mesh_queue_depth gauge\n")
	fmt.Fprintf(&b, "mesh_queue_depth{role=%q,queue=\"queued_tasks\"} %d\n", role, snap.Queue.QueuedTasks)
	fmt.Fprintf(&b, "mesh_queue_depth{role=%q,queue=\"leased_tasks\"} %d\n", role, snap.Queue.LeasedTasks)
	fmt.Fprintf(&b, "mesh_queue_depth{role=%q,queue=\"running_tasks\"} %d\n", role, snap.Queue.RunningTasks)
	fmt.Fprintf(&b, "mesh_queue_depth{role=%q,queue=\"outbound\"} %d\n", role, snap.Queue.OutboundQueueDepth)
	fmt.Fprintf(&b, "mesh_queue_depth{role=%q,queue=\"outbound_cap\"} %d\n", role, snap.Queue.OutboundQueueCap)

	b.WriteString("# HELP mesh_active_sessions Active machine, tunnel, console, and agent sessions.\n")
	b.WriteString("# TYPE mesh_active_sessions gauge\n")
	fmt.Fprintf(&b, "mesh_active_sessions{role=%q,kind=\"online_machines\"} %d\n", role, snap.Sessions.OnlineMachines)
	fmt.Fprintf(&b, "mesh_active_sessions{role=%q,kind=\"p2p_tunnels\"} %d\n", role, snap.Sessions.ActiveP2PTunnels)
	fmt.Fprintf(&b, "mesh_active_sessions{role=%q,kind=\"agent_sessions\"} %d\n", role, snap.Sessions.ActiveAgentSessions)
	fmt.Fprintf(&b, "mesh_active_sessions{role=%q,kind=\"consoles\"} %d\n", role, snap.Sessions.ActiveConsoles)
	fmt.Fprintf(&b, "mesh_active_sessions{role=%q,kind=\"im_sessions\"} %d\n", role, snap.Sessions.ActiveIMSessions)

	if len(snap.ErrorCounts) > 0 {
		keys := make([]string, 0, len(snap.ErrorCounts))
		for k := range snap.ErrorCounts {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		b.WriteString("# HELP mesh_errors_total Total errors by contract code.\n")
		b.WriteString("# TYPE mesh_errors_total counter\n")
		for _, k := range keys {
			fmt.Fprintf(&b, "mesh_errors_total{role=%q,code=%q} %d\n", role, sanitizePromLabel(k), snap.ErrorCounts[k])
		}
	}
	return b.String()
}

func sanitizePromLabel(v string) string {
	return strings.ReplaceAll(strings.ReplaceAll(v, `\`, `_`), `"`, `_`)
}
