package daemon

import (
	"bytes"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/contracts/fakes"
)

func TestReconnectLoggerRateLimitAndReconnect(t *testing.T) {
	clk := fakes.NewClock()
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo}))
	d := New(Config{
		MachineID: "mch_01testlog000000000000001",
		Clock:     clk,
		Logger:    logger,
	}, nil)

	// First dial failure logs immediately.
	d.logDialFailure(errors.New("dial tcp: refused Bearer super-secret-tok"), 0, false, time.Second)
	if got := buf.String(); !strings.Contains(got, "cloud dial failed") || strings.Contains(got, "super-secret-tok") || !strings.Contains(got, "[redacted]") {
		t.Fatalf("unexpected first dial log: %s", got)
	}

	// Same error within 30s is suppressed.
	clk.Advance(10 * time.Second)
	before := buf.Len()
	d.logDialFailure(errors.New("dial tcp: refused Bearer super-secret-tok"), 0, false, 2*time.Second)
	if buf.Len() != before {
		t.Fatalf("expected identical dial error suppressed, got: %s", buf.String()[before:])
	}

	// Different error logs immediately with suppressed=1.
	clk.Advance(5 * time.Second)
	d.logDialFailure(errors.New("tls handshake timeout"), 502, true, 4*time.Second)
	chunk := buf.String()[before:]
	if !strings.Contains(chunk, "tls handshake timeout") || !strings.Contains(chunk, "suppressed=1") || !strings.Contains(chunk, "http_status=502") || !strings.Contains(chunk, "boot_auth=true") {
		t.Fatalf("expected changed error logged with metadata, got: %s", chunk)
	}

	// Same error after interval logs again.
	before = buf.Len()
	clk.Advance(31 * time.Second)
	d.logDialFailure(errors.New("tls handshake timeout"), 502, true, 8*time.Second)
	if buf.Len() == before {
		t.Fatalf("expected error logged after rate-limit interval")
	}

	// Reconnect logs downtime and clears error state.
	before = buf.Len()
	clk.Advance(4 * time.Second)
	d.logWelcomeConnected(c.Welcome{
		Session: "ses_1",
		Machine: "mch_01testlog000000000000001",
		Owner:   "usr_01owner",
	})
	chunk = buf.String()[before:]
	if !strings.Contains(chunk, "cloud reconnected") || !strings.Contains(chunk, "downtime=50s") || !strings.Contains(chunk, "ses_1") {
		t.Fatalf("unexpected reconnect log: %s", chunk)
	}
}

func TestReconnectLoggerPeerPolicyAndSanitize(t *testing.T) {
	clk := fakes.NewClock()
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo}))
	d := New(Config{
		MachineID: "mch_01testlog000000000000002",
		Clock:     clk,
		Logger:    logger,
	}, nil)

	// Accepted ack is silent.
	d.logPeerPolicyAck(c.PeerPolicyAck{Machine: "mch_01testlog000000000000002", Revision: 2, Accepted: true})
	if buf.Len() != 0 {
		t.Fatalf("accepted peer policy ack should not log, got: %s", buf.String())
	}

	// Rejected ack logs code + sanitized error.
	d.logPeerPolicyAck(c.PeerPolicyAck{
		Machine:  "mch_01testlog000000000000002",
		Revision: 3,
		Accepted: false,
		Error:    c.Errorf(c.CodeConflict, "stale rev; token=abc123\nretry"),
	})
	got := buf.String()
	if !strings.Contains(got, "peer policy rejected by cloud") || !strings.Contains(got, "revision=3") || !strings.Contains(got, "conflict") || strings.Contains(got, "abc123") || strings.Contains(got, "retry\n") {
		t.Fatalf("unexpected rejected ack log: %s", got)
	}

	// First ever welcome logs "cloud connected".
	buf.Reset()
	d.logWelcomeConnected(c.Welcome{Session: "ses_init", Machine: "mch_01testlog000000000000002"})
	if !strings.Contains(buf.String(), "cloud connected") {
		t.Fatalf("expected initial cloud connected log, got: %s", buf.String())
	}

	// Long error is capped.
	long := sanitizeConnErr(errors.New(strings.Repeat("x", 400)))
	if len(long) > maxConnErrLogBytes+3 {
		t.Fatalf("expected capped error string, got len=%d", len(long))
	}
}
