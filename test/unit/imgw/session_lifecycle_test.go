package imgw_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/machine-mesh/mesh/cloud/imgw"
	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/contracts/fakes"
)

func TestIMSessionReuseRotationHandoffAndNewCommand(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	clk := fakes.NewClock()
	dir := fakes.NewDirectory()
	tasks := fakes.NewTasks(clk, dir)
	tasks.Quota = 10
	mem := fakes.NewMemory(clk)
	imSessions := fakes.NewIMSessions()
	im := newTestIM()

	alice, err := dir.CreateUser(ctx, "alice", c.RoleMember)
	if err != nil {
		t.Fatal(err)
	}
	code, err := dir.CreateBindCode(ctx, alice.ID)
	if err != nil {
		t.Fatal(err)
	}
	var submitted []c.Task
	gw := imgw.NewGateway(imgw.Config{
		SessionIdleTTL:  30 * time.Minute,
		SessionMaxBytes: 120,
		SessionMaxTurns: 3,
	}, imgw.Deps{
		IM:              im,
		Dir:             dir,
		Tasks:           tasks,
		Mem:             mem,
		IMSessions:      imSessions,
		Clock:           clk,
		Routing:         dir,
		OnTaskSubmitted: func(_ context.Context, task c.Task) { submitted = append(submitted, task) },
	})
	done := make(chan error, 1)
	go func() { done <- gw.Run(ctx) }()
	defer func() { cancel(); <-done }()

	who := c.IMIdentity{Platform: "telegram", UserID: "u1"}
	chat := c.IMChat{Platform: "telegram", ChatID: "c1"}
	deadline := time.Now().Add(2 * time.Second)
	bound := false
	for time.Now().Before(deadline) {
		im.SimulateInbound(ctx, c.IMInbound{From: who, Chat: chat, Command: "bind", Args: code})
		select {
		case msg := <-im.sent:
			if !strings.Contains(msg.Text, "bound") {
				t.Fatalf("bind reply: %s", msg.Text)
			}
			bound = true
		case <-time.After(5 * time.Millisecond):
		}
		if bound {
			break
		}
	}
	if !bound {
		t.Fatal("gateway did not attach inbound handler in time")
	}
	send := func(cmd, args string) string {
		im.SimulateInbound(ctx, c.IMInbound{From: who, Chat: chat, Command: cmd, Args: args})
		select {
		case msg := <-im.sent:
			return msg.Text
		case <-time.After(2 * time.Second):
			t.Fatalf("timeout waiting reply for /%s", cmd)
			return ""
		}
	}

	send("task", "first turn")
	if len(submitted) != 1 {
		t.Fatalf("expected 1 submitted task, got %d", len(submitted))
	}
	t1 := submitted[0]
	if t1.IMSessionID == "" || t1.Project == "" {
		t.Fatalf("expected session and project assigned on turn 1: %+v", t1)
	}

	// Simulate task 1 finishing with a native provider session ID.
	t1.State = c.TaskSucceeded
	t1.Result = &c.TaskResult{Summary: "turn1 ok", ProviderSessionID: "conv-native-1", ContextBytes: 30}
	gw.RecordTaskTerminal(ctx, t1)

	// Turn 2 within idle TTL reuses IMSessionID, ProjectID, and ResumeSessionID.
	clk.Advance(5 * time.Minute)
	send("task", "second turn")
	t2 := submitted[1]
	if t2.IMSessionID != t1.IMSessionID || t2.Project != t1.Project || t2.ResumeSessionID != "conv-native-1" {
		t.Fatalf("turn 2 did not reuse session: t1=%+v t2=%+v", t1, t2)
	}

	// /ctx shows active session details.
	if last := send("ctx", ""); !strings.Contains(last, "conv-native-1") || !strings.Contains(last, string(t1.IMSessionID)) {
		t.Fatalf("expected /ctx to show active session, got: %s", last)
	}

	// Turn 3 after idle timeout rotates to a fresh session & writes handoff memory.
	clk.Advance(31 * time.Minute)
	send("task", "after idle")
	t3 := submitted[2]
	if t3.IMSessionID == t1.IMSessionID || t3.Project == t1.Project || t3.ResumeSessionID != "" {
		t.Fatalf("expected rotated session after idle timeout: t1=%+v t3=%+v", t1, t3)
	}
	entries, err := mem.Search(ctx, c.MemoryQuery{
		Scopes: []c.MemoryScope{{Kind: c.ScopeUser, Ref: string(alice.ID)}},
		Text:   "Session Handoff",
		Limit:  5,
	})
	if err != nil || len(entries) == 0 {
		t.Fatalf("expected handoff memory after rotation, got entries=%v err=%v", entries, err)
	}

	// /new manually rotates immediately.
	if last := send("new", ""); !strings.Contains(last, "已开启新会话") {
		t.Fatalf("expected /new confirmation, got: %s", last)
	}
	send("task", "after manual new")
	t4 := submitted[3]
	if t4.IMSessionID == t3.IMSessionID {
		t.Fatalf("expected new session after /new")
	}
}
