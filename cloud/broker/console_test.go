package broker_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"

	"github.com/Ackenieo/ssrconnecter/cloud/broker"
	c "github.com/Ackenieo/ssrconnecter/contracts"
	"github.com/Ackenieo/ssrconnecter/contracts/fakes"
)

type fakeConfirmGate struct {
	calls    atomic.Int32
	approved bool
	err      error
}

func (f *fakeConfirmGate) RequestConfirm(_ context.Context, req c.ConfirmRequest, _ c.Task, _ c.Machine) (c.ConfirmResult, error) {
	f.calls.Add(1)
	if f.err != nil {
		return c.ConfirmResult{Confirm: req.Confirm, Approved: false}, f.err
	}
	return c.ConfirmResult{Confirm: req.Confirm, Approved: f.approved}, nil
}

func TestBrokerConsoleAttachStreamAuthCapAndDisconnect(t *testing.T) {
	gate := &fakeConfirmGate{approved: false}
	clk := fakes.NewClock()
	dir := fakes.NewDirectory()
	audit := fakes.NewAudit(clk)
	tasks := fakes.NewTasks(clk, dir)
	deps := broker.Deps{Dir: dir, Tasks: tasks, Audit: audit, Clock: clk, Confirm: gate}
	router := broker.NewRouter(deps)
	srv := broker.NewServer(deps, router)

	var actor atomic.Value
	mux := http.NewServeMux()
	srv.RegisterRoutes(mux)
	mux.HandleFunc("GET "+c.RouteConsoleAttach, func(w http.ResponseWriter, r *http.Request) {
		srv.ServeConsoleAttach(w, r, actor.Load().(c.User))
	})
	httpSrv := httptest.NewServer(mux)
	defer func() {
		srv.Close()
		httpSrv.Close()
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	alice, _ := dir.CreateUser(ctx, "alice", c.RoleMember)
	bob, _ := dir.CreateUser(ctx, "bob", c.RoleMember)
	admin, _ := dir.CreateUser(ctx, "admin", c.RoleAdmin)
	mA, tokA, _ := dir.RegisterMachine(ctx, "mA", alice.ID)
	mShared, tokShared, _ := dir.RegisterMachine(ctx, "mShared", alice.ID)
	mShared.Shared = true
	_ = dir.UpdateMachine(ctx, mShared)

	machConn, _ := dialMachine(t, httpSrv.URL, tokA, c.Hello{Machine: mA.ID})
	defer machConn.CloseNow()
	sharedConn, _ := dialMachine(t, httpSrv.URL, tokShared, c.Hello{Machine: mShared.ID})
	defer sharedConn.CloseNow()

	wsBase := "ws" + strings.TrimPrefix(httpSrv.URL, "http") + c.RouteConsoleAttach

	// 1. Non-owner member rejected with 403 even on shared machine.
	actor.Store(bob)
	_, resp1, err := websocket.Dial(ctx, wsBase+"?machine="+string(mShared.ID), nil)
	if err == nil || resp1 == nil || resp1.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 for non-owner member, got err=%v resp=%+v", err, resp1)
	}

	// 2. Non-owner admin triggers ConfirmGate; denied when gate rejects.
	actor.Store(admin)
	_, resp2, err := websocket.Dial(ctx, wsBase+"?machine="+string(mA.ID), nil)
	if err == nil || resp2 == nil || resp2.StatusCode != http.StatusForbidden || gate.calls.Load() != 1 {
		t.Fatalf("expected 403 & 1 confirm call, got err=%v resp=%+v calls=%d", err, resp2, gate.calls.Load())
	}

	// 3. Owner attach succeeds, streams data/resize/ack/exit, audits without terminal output.
	doneMach := make(chan struct{})
	go func() {
		defer close(doneMach)
		openEnv := readEnv(t, machConn)
		if openEnv.Type != c.MsgConsoleOpen {
			t.Errorf("expected MsgConsoleOpen, got %s", openEnv.Type)
			return
		}
		var op c.ConsoleOpen
		_ = openEnv.Decode(&op)
		writeEnv(t, machConn, c.MsgConsoleOpened, c.ConsoleOpened{Session: op.Session})

		dataEnv := readEnv(t, machConn)
		var dt c.ConsoleData
		_ = dataEnv.Decode(&dt)
		rszEnv := readEnv(t, machConn)
		if rszEnv.Type != c.MsgConsoleResize {
			t.Errorf("expected MsgConsoleResize, got %s", rszEnv.Type)
			return
		}
		writeEnv(t, machConn, c.MsgConsoleData, c.ConsoleData{
			Session: op.Session, Stream: "out", Data: []byte("SECRET_OUTPUT:" + string(dt.Data)),
		})
		ackEnv := readEnv(t, machConn)
		if ackEnv.Type != c.MsgConsoleAck {
			t.Errorf("expected MsgConsoleAck, got %s", ackEnv.Type)
			return
		}
		writeEnv(t, machConn, c.MsgConsoleExit, c.ConsoleExit{Session: op.Session, ExitCode: 0})
	}()

	actor.Store(alice)
	clientConn, _, err := websocket.Dial(ctx, wsBase+"?machine="+string(mA.ID)+"&cols=100&rows=30", nil)
	if err != nil {
		t.Fatalf("owner attach dial: %v", err)
	}
	writeEnv(t, clientConn, c.MsgConsoleData, c.ConsoleData{Stream: "in", Data: []byte("ls")})
	writeEnv(t, clientConn, c.MsgConsoleResize, c.ConsoleResize{Cols: 120, Rows: 40})
	outEnv := readEnv(t, clientConn)
	if outEnv.Type != c.MsgConsoleData {
		t.Fatalf("expected MsgConsoleData, got %s", outEnv.Type)
	}
	var outDt c.ConsoleData
	_ = outEnv.Decode(&outDt)
	if string(outDt.Data) != "SECRET_OUTPUT:ls" {
		t.Fatalf("unexpected console output: %q", string(outDt.Data))
	}
	writeEnv(t, clientConn, c.MsgConsoleAck, c.ConsoleAck{Bytes: len(outDt.Data)})
	exitEnv := readEnv(t, clientConn)
	if exitEnv.Type != c.MsgConsoleExit {
		t.Fatalf("expected MsgConsoleExit, got %s", exitEnv.Type)
	}
	clientConn.Close(websocket.StatusNormalClosure, "ok")
	<-doneMach

	// Verify audit recorded open+close without leaking terminal output text.
	var sawOpen, sawClose bool
	for _, ev := range audit.Events() {
		if strings.Contains(ev.Detail, "SECRET_OUTPUT") {
			t.Fatalf("audit leaked terminal output: %+v", ev)
		}
		if ev.Kind == c.AuditConsoleOpen {
			sawOpen = true
		}
		if ev.Kind == c.AuditConsoleClose {
			sawClose = true
		}
	}
	if !sawOpen || !sawClose {
		t.Fatalf("expected AuditConsoleOpen & AuditConsoleClose, got %+v", audit.Events())
	}

	// 4. Per-machine cap (4) -> 5th attach rejected with 429, plus target disconnect closes client cleanly.
	go func() {
		for {
			var env c.Envelope
			if wsjson.Read(ctx, sharedConn, &env) != nil {
				return
			}
			if env.Type == c.MsgConsoleOpen {
				var op c.ConsoleOpen
				_ = env.Decode(&op)
				writeEnv(t, sharedConn, c.MsgConsoleOpened, c.ConsoleOpened{Session: op.Session})
			}
		}
	}()
	var held []*websocket.Conn
	for i := 0; i < 4; i++ {
		cConn, _, dErr := websocket.Dial(ctx, wsBase+"?machine="+string(mShared.ID), nil)
		if dErr != nil {
			t.Fatalf("attach %d: %v", i, dErr)
		}
		held = append(held, cConn)
	}
	_, respCap, capErr := websocket.Dial(ctx, wsBase+"?machine="+string(mShared.ID), nil)
	if capErr == nil || respCap == nil || respCap.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("expected 429 on 5th console attach, got err=%v resp=%+v", capErr, respCap)
	}

	// 5. Disconnecting target machine closes attached clients with MsgConsoleExit.
	_ = sharedConn.Close(websocket.StatusNormalClosure, "drop")
	for i, hc := range held {
		ex := readEnv(t, hc)
		if ex.Type != c.MsgConsoleExit {
			t.Fatalf("client %d expected MsgConsoleExit on machine drop, got %s", i, ex.Type)
		}
		_ = hc.Close(websocket.StatusNormalClosure, "done")
	}

	// 6. Non-owner admin approved via ConfirmGate succeeds.
	gate.approved = true
	actor.Store(admin)
	go func() {
		env := readEnv(t, machConn)
		var op c.ConsoleOpen
		_ = env.Decode(&op)
		writeEnv(t, machConn, c.MsgConsoleOpened, c.ConsoleOpened{Session: op.Session})
		writeEnv(t, machConn, c.MsgConsoleExit, c.ConsoleExit{Session: op.Session, ExitCode: 0})
	}()
	admConn, _, err := websocket.Dial(ctx, wsBase+"?machine="+string(mA.ID), nil)
	if err != nil {
		t.Fatalf("approved admin attach failed: %v", err)
	}
	exAdm := readEnv(t, admConn)
	if exAdm.Type != c.MsgConsoleExit {
		t.Fatalf("expected MsgConsoleExit, got %s", exAdm.Type)
	}
	_ = admConn.Close(websocket.StatusNormalClosure, "done")
}
