package dashboard

import (
	"github.com/machine-mesh/mesh/machine/daemon"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestDashboardLocalReadOnly(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "index.html"), []byte("custom dashboard"), 0600); err != nil {
		t.Fatal(err)
	}
	h := handler("127.0.0.1:8654", dir, "desk", "wss://user:secret@cloud.example:443/path?token=hidden", true, func() daemon.ConnectionStatus {
		return daemon.ConnectionStatus{State: daemon.Online, HeartbeatInterval: 15 * time.Second, LastReply: time.Unix(12, 0)}
	})
	for _, tc := range []struct {
		method, host, path string
		code               int
		want               string
	}{
		{"GET", "127.0.0.1:8654", "/api/status", 200, `"heartbeatSeconds":15`},
		{"GET", "127.0.0.1:8654", "/api/status", 200, "cloud.example:443"},
		{"GET", "127.0.0.1:8654", "/", 200, "custom dashboard"},
		{"GET", "127.0.0.1:8654", "/style.css", 200, "--"},
		{"GET", "127.0.0.1:8654", "/app.js", 200, "/api/status"},
		{"GET", "127.0.0.1:8654", "/machine.json", 404, ""},
		{"GET", "other.example", "/api/status", 403, ""},
		{"POST", "127.0.0.1:8654", "/api/status", 405, ""},
	} {
		r := httptest.NewRequest(tc.method, "http://"+tc.host+tc.path, nil)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		s := w.Body.String()
		if w.Code != tc.code || !strings.Contains(s, tc.want) || strings.Contains(s, "secret") || strings.Contains(s, "hidden") && tc.path == "/api/status" {
			t.Errorf("%s %s: %d %.100s", tc.method, tc.path, w.Code, s)
		}
	}
}
