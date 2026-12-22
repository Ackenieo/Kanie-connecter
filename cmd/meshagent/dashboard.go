package main

import (
	"context"
	"embed"
	"encoding/json"
	"log"
	"net"
	"net/http"
	"strings"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
)

//go:embed static/dashboard.html
var agentDashboardFS embed.FS

func startAgentDashboard(ctx context.Context, addr string, snapshot func() c.MetricsSnapshot) (func(), error) {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		return func() {}, nil
	}
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	// Strictly bind loopback only so local metrics never expose to LAN/WAN.
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		addr = "127.0.0.1:18761"
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	boundAddr := ln.Addr().String()
	srv := &http.Server{
		Handler:           newAgentDashboardHandler(boundAddr, snapshot),
		ReadHeaderTimeout: 3 * time.Second,
		WriteTimeout:      5 * time.Second,
		IdleTimeout:       30 * time.Second,
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
			log.Printf("meshagent dashboard error: %v", err)
		}
	}()
	log.Printf("meshagent dashboard listening on http://%s", boundAddr)
	return func() {
		sCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(sCtx)
		<-done
	}, nil
}

func newAgentDashboardHandler(expectedHost string, snapshot func() c.MetricsSnapshot) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; connect-src 'self'; frame-ancestors 'none'")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		if r.Host != expectedHost {
			http.Error(w, "forbidden host", http.StatusForbidden)
			return
		}
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		switch r.URL.Path {
		case "/":
			raw, err := agentDashboardFS.ReadFile("static/dashboard.html")
			if err != nil {
				http.Error(w, "dashboard missing", http.StatusInternalServerError)
				return
			}
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write(raw)
		case "/api/metrics", "/v1/metrics/snapshot":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(snapshot())
		case "/metrics":
			w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
			_, _ = w.Write([]byte(c.FormatPrometheus(snapshot())))
		default:
			http.NotFound(w, r)
		}
	})
}
