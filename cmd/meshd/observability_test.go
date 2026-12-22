package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
)

func TestObservabilityEndpointsAndAuth(t *testing.T) {
	ctx := context.Background()
	app, err := buildMeshApp(ctx, appConfig{
		ReposRoot:  t.TempDir(),
		XferDir:    t.TempDir(),
		InMemory:   true,
		AdminToken: "secret-adm",
		STUNAddr:   "127.0.0.1:0",
		STUNAddr2:  "127.0.0.1:0",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer app.close()

	app.metrics.ObserveLatency(c.MetricP2PRPC, 12*time.Millisecond)
	app.metrics.ObserveThroughput("p2p", 512, 1024, 2, 3)

	// Unauthenticated /metrics rejected when AdminToken is configured.
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, c.RouteMetrics, nil)
	app.mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 unauthenticated /metrics, got %d", rec.Code)
	}

	// Authenticated /metrics returns Prometheus exposition.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, c.RouteMetrics, nil)
	req.Header.Set("Authorization", "Bearer secret-adm")
	app.mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "mesh_latency_ms") {
		t.Fatalf("unexpected /metrics response: %d %s", rec.Code, rec.Body.String())
	}

	// Authenticated /v1/metrics/snapshot returns valid JSON.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, c.RouteMetricsSnapshot, nil)
	req.Header.Set("Authorization", "Bearer secret-adm")
	app.mux.ServeHTTP(rec, req)
	var snap c.MetricsSnapshot
	if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &snap) != nil || snap.Role != "meshd" {
		t.Fatalf("unexpected snapshot: %d %s", rec.Code, rec.Body.String())
	}

	// Built-in /dashboard returns HTML with strict CSP.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, c.RouteDashboard, nil)
	app.mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Header().Get("Content-Security-Policy"), "default-src 'self'") {
		t.Fatalf("unexpected /dashboard response: %d csp=%q", rec.Code, rec.Header().Get("Content-Security-Policy"))
	}
}
