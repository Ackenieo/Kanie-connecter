// Package dashboard serves the local, read-only agent UI.
package dashboard

import (
	"context"
	"embed"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"time"

	"github.com/machine-mesh/mesh/machine/daemon"
)

//go:embed index.html style.css app.js vendor/bootstrap.min.css
var assets embed.FS

// Run serves loopback only. A custom directory may override individual assets.
func Run(ctx context.Context, port int, dir, name, cloud string, monitor bool, snapshot func() daemon.ConnectionStatus) error {
	ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil {
		return err
	}
	addr := ln.Addr().String()
	server := &http.Server{Handler: handler(addr, dir, name, cloud, monitor, snapshot), ReadHeaderTimeout: 3 * time.Second, WriteTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second}
	slog.Info("meshagent GUI", "url", "http://"+addr)
	done := make(chan error, 1)
	go func() { done <- server.Serve(ln) }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		err := server.Close()
		<-done
		return err
	}
}

func handler(addr, dir, name, cloud string, monitor bool, snapshot func() daemon.ConnectionStatus) http.Handler {
	host := ""
	if u, err := url.Parse(cloud); err == nil {
		host = u.Host
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; frame-ancestors 'none'; object-src 'none'; base-uri 'none'")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		if r.Host != addr {
			http.Error(w, "forbidden", 403)
			return
		}
		if r.Method != "GET" {
			http.Error(w, "read only", 405)
			return
		}
		if r.URL.Path == "/api/status" {
			s := snapshot()
			var last int64
			if !s.LastReply.IsZero() {
				last = s.LastReply.UnixMilli()
			}
			w.Header().Set("Content-Type", "application/json")
			if err := json.NewEncoder(w).Encode(map[string]any{"name": name, "host": host, "monitorOnly": monitor, "state": s.State, "lastReply": last, "heartbeatSeconds": s.HeartbeatInterval.Seconds()}); err != nil {
				slog.Debug("dashboard response", "err", err)
			}
			return
		}
		var file, mime string
		switch r.URL.Path {
		case "/", "/index.html":
			file, mime = "index.html", "text/html"
		case "/style.css":
			file, mime = "style.css", "text/css"
		case "/app.js":
			file, mime = "app.js", "text/javascript"
		case "/vendor/bootstrap.min.css":
			file, mime = "vendor/bootstrap.min.css", "text/css"
		default:
			http.NotFound(w, r)
			return
		}
		data, err := assets.ReadFile(file)
		if dir != "" {
			custom, e := os.ReadFile(filepath.Join(dir, file))
			if e == nil {
				data, err = custom, nil
			} else if !os.IsNotExist(e) {
				err = e
			}
		}
		if err != nil {
			http.Error(w, "cannot load asset", 500)
			return
		}
		w.Header().Set("Content-Type", mime+"; charset=utf-8")
		if _, err = w.Write(data); err != nil {
			slog.Debug("dashboard asset", "err", err)
		}
	})
}
