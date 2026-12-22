package main

import (
	"context"
	"crypto/subtle"
	"embed"
	"net/http"
	"strings"
	"sync"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/contracts/fakes"
)

//go:embed static/dashboard.html
var meshdDashboardFS embed.FS

func (a *apiServer) registerObservabilityRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET "+c.RouteMetrics, a.handlePrometheusMetrics)
	mux.HandleFunc("GET "+c.RouteMetricsSnapshot, a.handleMetricsSnapshot)
	mux.HandleFunc("GET "+c.RouteDashboard, a.handleDashboard)
}

func (a *apiServer) metricsAuthorized(r *http.Request) bool {
	if a.metricsPublic || a.devNoAuth || a.isAdminRequest(r) {
		return true
	}
	if a.adminToken != "" && subtle.ConstantTimeCompare([]byte(r.URL.Query().Get("token")), []byte(a.adminToken)) == 1 {
		return true
	}
	tok, ok := bearerToken(r.Header.Get("Authorization"))
	if !ok || a.dir == nil {
		return false
	}
	if ust, ok := a.dir.(c.UserTokenStore); ok {
		if u, err := ust.AuthenticateUser(r.Context(), tok); err == nil && !u.Disabled {
			return true
		}
	}
	return false
}

func (a *apiServer) handlePrometheusMetrics(w http.ResponseWriter, r *http.Request) {
	if !a.metricsAuthorized(r) {
		writeContractErr(w, c.Errorf(c.CodeUnauthenticated, "metrics auth required"))
		return
	}
	snap := c.MetricsSnapshot{Role: "meshd", Timestamp: a.clock.Now().UTC()}
	if a.metrics != nil {
		snap = a.metrics.Snapshot()
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write([]byte(c.FormatPrometheus(snap)))
}

func (a *apiServer) handleMetricsSnapshot(w http.ResponseWriter, r *http.Request) {
	if !a.metricsAuthorized(r) {
		writeContractErr(w, c.Errorf(c.CodeUnauthenticated, "metrics auth required"))
		return
	}
	snap := c.MetricsSnapshot{Role: "meshd", Timestamp: a.clock.Now().UTC()}
	if a.metrics != nil {
		snap = a.metrics.Snapshot()
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, snap)
}

func (a *apiServer) handleDashboard(w http.ResponseWriter, _ *http.Request) {
	raw, err := meshdDashboardFS.ReadFile("static/dashboard.html")
	if err != nil {
		http.Error(w, "dashboard unavailable", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Security-Policy", "default-src 'self'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; connect-src 'self'; frame-ancestors 'none'")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	_, _ = w.Write(raw)
}

type cachedQueueStats struct {
	mu      sync.Mutex
	lastAt  time.Time
	lastVal c.QueueSnapshot
}

func (q *cachedQueueStats) get(ctx context.Context, fetch func(context.Context) (c.QueueSnapshot, error)) c.QueueSnapshot {
	q.mu.Lock()
	if time.Since(q.lastAt) < 2*time.Second {
		val := q.lastVal
		q.mu.Unlock()
		return val
	}
	q.mu.Unlock()

	val, err := fetch(ctx)
	if err != nil {
		q.mu.Lock()
		prev := q.lastVal
		q.mu.Unlock()
		return prev
	}
	q.mu.Lock()
	q.lastVal = val
	q.lastAt = time.Now()
	q.mu.Unlock()
	return val
}

func (a *meshApp) queryTaskQueueStats(ctx context.Context) (c.QueueSnapshot, error) {
	if a.pool != nil {
		var qs c.QueueSnapshot
		err := a.pool.QueryRow(ctx, `
			SELECT
				COUNT(*) FILTER (WHERE state = 'queued'),
				COUNT(*) FILTER (WHERE state = 'leased'),
				COUNT(*) FILTER (WHERE state = 'running')
			FROM tasks
		`).Scan(&qs.QueuedTasks, &qs.LeasedTasks, &qs.RunningTasks)
		return qs, err
	}
	if ft, ok := a.tasks.(*fakes.Tasks); ok {
		return ft.QueueStats(), nil
	}
	return c.QueueSnapshot{}, nil
}

func (a *meshApp) countActiveIMSessions(ctx context.Context) int {
	if a.imSessions == nil {
		return 0
	}
	list, err := a.imSessions.ListActiveIMSessions(ctx, 200)
	if err != nil {
		return 0
	}
	return len(list)
}

func splitSTUNFlag(raw string) []string {
	var out []string
	for _, p := range strings.Split(raw, ",") {
		if t := strings.TrimSpace(p); t != "" {
			out = append(out, t)
		}
	}
	return out
}
