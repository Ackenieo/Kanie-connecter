package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	c "github.com/Ackenieo/ssrconnecter/contracts"
	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

func TestBuildConsoleWSURLAndAttachStream(t *testing.T) {
	wsURL, err := buildConsoleWSURL("https://mesh.example:8443", "mch_1", "/bin/sh", "/tmp", 100, 30)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(wsURL, "wss://mesh.example:8443/v1/console/attach?") ||
		!strings.Contains(wsURL, "machine=mch_1") ||
		!strings.Contains(wsURL, "cols=100") {
		t.Fatalf("unexpected wsURL: %q", wsURL)
	}

	var gotAuth string
	var gotAck atomicInt
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		ctx := r.Context()

		var inEnv c.Envelope
		if err := wsjson.Read(ctx, conn, &inEnv); err != nil {
			t.Errorf("read input: %v", err)
			return
		}
		var dt c.ConsoleData
		_ = inEnv.Decode(&dt)

		outEnv, _ := c.NewEnvelope(c.MsgConsoleData, c.ConsoleData{
			Session: "cns_1", Stream: "out", Data: []byte("OUT:" + string(dt.Data)),
		})
		_ = wsjson.Write(ctx, conn, outEnv)

		var ackEnv c.Envelope
		if err := wsjson.Read(ctx, conn, &ackEnv); err == nil && ackEnv.Type == c.MsgConsoleAck {
			gotAck.add(1)
		}

		exEnv, _ := c.NewEnvelope(c.MsgConsoleExit, c.ConsoleExit{Session: "cns_1", ExitCode: 0})
		_ = wsjson.Write(ctx, conn, exEnv)
	}))
	defer srv.Close()

	wsEndpoint := "ws" + strings.TrimPrefix(srv.URL, "http") + c.RouteConsoleAttach + "?machine=mch_1"
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var out bytes.Buffer
	if err := attachConsoleStream(ctx, wsEndpoint, "ut_test_tok", strings.NewReader("echo hi\n"), &out, srv.Client(), true); err != nil {
		t.Fatalf("attachConsoleStream: %v", err)
	}
	if gotAuth != "Bearer ut_test_tok" {
		t.Fatalf("unexpected auth header: %q", gotAuth)
	}
	if out.String() != "OUT:echo hi\n" {
		t.Fatalf("unexpected stdout: %q", out.String())
	}
	if gotAck.load() != 1 {
		t.Fatalf("expected 1 ConsoleAck frame, got %d", gotAck.load())
	}

	// Verify validation errors on CLI args.
	var errBuf bytes.Buffer
	if err := Run([]string{"console", "attach"}, &errBuf); !c.IsCode(err, c.CodeInvalidArgument) {
		t.Fatalf("expected CodeInvalidArgument without --machine, got %v", err)
	}
	// Avoid unused json import if not needed; ensure json still tested via Envelope.
	_ = json.Valid([]byte("{}"))
}

type atomicInt struct {
	ch chan int
}

func (a *atomicInt) add(delta int) {
	if a.ch == nil {
		a.ch = make(chan int, 8)
	}
	a.ch <- delta
}

func (a *atomicInt) load() int {
	return len(a.ch)
}
