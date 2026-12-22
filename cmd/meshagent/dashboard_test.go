package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
)

func TestAgentDashboardHostAndCSP(t *testing.T) {
	snapFn := func() c.MetricsSnapshot {
		return c.MetricsSnapshot{
			Role:       "meshagent",
			NodeName:   "dev-pc",
			CloudState: "online",
			Timestamp:  time.Now().UTC(),
		}
	}
	h := newAgentDashboardHandler("127.0.0.1:18761", snapFn)

	// Reject foreign Host header (DNS rebinding guard).
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/metrics", nil)
	req.Host = "evil.example.com"
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for foreign Host, got %d", rec.Code)
	}

	// Valid Host returns JSON snapshot and Prometheus /metrics.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/metrics", nil)
	req.Host = "127.0.0.1:18761"
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "mesh_active_sessions") {
		t.Fatalf("unexpected /metrics: %d %s", rec.Code, rec.Body.String())
	}

	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/", nil)
	req.Host = "127.0.0.1:18761"
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Header().Get("Content-Security-Policy"), "default-src 'self'") {
		t.Fatalf("unexpected /: %d", rec.Code)
	}
}
