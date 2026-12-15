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

func TestIMRoutingCommandsAndTaskSubmission(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	clk := fakes.NewClock()
	dir := fakes.NewDirectory()
	tasks := fakes.NewTasks(clk, dir)
	im := newTestIM()

	alice, err := dir.CreateUser(ctx, "alice", c.RoleMember)
	if err != nil {
		t.Fatal(err)
	}
	code, err := dir.CreateBindCode(ctx, alice.ID)
	if err != nil {
		t.Fatal(err)
	}

	mBlue, _, _ := dir.RegisterMachine(ctx, "BLUEACHIEVE", alice.ID)
	mBlue.CreatedAt = clk.Now()
	mBlue.Capabilities = []string{"os:windows", "cli:opencode", "ide:agyide"}
	mBlue.ClientCatalog = []c.ClientCapability{
		{
			Client:       "opencode",
			Kind:         "cli",
			Backend:      "opencode",
			Available:    true,
			DefaultModel: "opencode/big-pickle",
			Models:       []string{"opencode/big-pickle", "opencode/deepseek-v4.1-flash-free"},
			Efforts:      []string{"low", "medium", "high"},
		},
		{
			Client:    "agyide",
			Kind:      "ide",
			Backend:   "agy",
			Available: false,
			Models:    []string{"claude-5.5"},
			Efforts:   []string{"low", "high"},
		},
	}
	_ = dir.UpdateMachine(ctx, mBlue)

	mAc1, _, _ := dir.RegisterMachine(ctx, "Ackenieo-Desk", alice.ID)
	mAc1.CreatedAt = clk.Now().Add(time.Minute)
	mAc1.ClientCatalog = []c.ClientCapability{
		{
			Client:       "agy",
			Kind:         "cli",
			Backend:      "agy",
			Available:    true,
			DefaultModel: "gemini-4-neon",
			Models:       []string{"gemini-4-neon", "claude-5.5", "gemini-hydrogen"},
			Efforts:      []string{"low", "medium", "high", "xhigh"},
		},
		{
			Client:    "gemini",
			Kind:      "cli",
			Backend:   "gemini",
			Available: true,
			Models:    []string{"gemini-2.5-pro"},
			Efforts:   nil,
		},
	}
	_ = dir.UpdateMachine(ctx, mAc1)

	mAc2, _, _ := dir.RegisterMachine(ctx, "Ackenieo-Laptop", alice.ID)
	mAc2.CreatedAt = clk.Now().Add(2 * time.Minute)
	mAc2.ClientCatalog = []c.ClientCapability{
		{
			Client:       "codex",
			Kind:         "cli",
			Backend:      "codex",
			Available:    true,
			DefaultModel: "gpt-5.4",
			Models:       []string{"gpt-5.4"},
			Efforts:      []string{"low", "high", "xhigh"},
		},
	}
	_ = dir.UpdateMachine(ctx, mAc2)

	var submitted []c.Task
	gw := imgw.NewGateway(imgw.Config{DefaultProject: c.NewProjectID()}, imgw.Deps{
		IM:      im,
		Dir:     dir,
		Tasks:   tasks,
		Clock:   clk,
		Routing: dir,
		OnlineFn: func(id c.MachineID) bool {
			return id == mBlue.ID || id == mAc1.ID
		},
		OnTaskSubmitted: func(_ context.Context, task c.Task) {
			submitted = append(submitted, task)
		},
	})

	errCh := make(chan error, 1)
	go func() { errCh <- gw.Run(ctx) }()

	from := c.IMIdentity{Platform: "telegram", UserID: "tg_route"}
	chat := c.IMChat{Platform: "telegram", ChatID: "chat_route"}
	deadline := time.Now().Add(2 * time.Second)
	bound := false
	for time.Now().Before(deadline) {
		im.SimulateInbound(ctx, c.IMInbound{From: from, Chat: chat, Command: "bind", Args: code})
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
		im.SimulateInbound(ctx, c.IMInbound{From: from, Chat: chat, Command: cmd, Args: args})
		select {
		case msg := <-im.sent:
			return msg.Text
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting reply for /%s %s", cmd, args)
			return ""
		}
	}

	// Typo /mesh shows alias table with /bl, /ac1, /ac2.
	if got := send("mesh", "unknown-pc"); !strings.Contains(got, "/bl") || !strings.Contains(got, "/ac1") || !strings.Contains(got, "/ac2") {
		t.Fatalf("expected machine list on /mesh typo, got: %s", got)
	}

	// Switch to /ac1, select agy, claude-5.5, xhigh.
	if got := send("mesh", "ac1"); !strings.Contains(got, "Ackenieo-Desk") {
		t.Fatalf("/mesh ac1 reply: %s", got)
	}
	if got := send("clt", "agy"); !strings.Contains(got, "agy") {
		t.Fatalf("/clt agy reply: %s", got)
	}
	// Model typo gives suggestions & available list.
	if got := send("md", "claude-5"); !strings.Contains(got, "claude-5.5") || !strings.Contains(got, "gemini-4-neon") {
		t.Fatalf("/md typo reply: %s", got)
	}
	if got := send("md", "claude-5.5"); !strings.Contains(got, "model=claude-5.5") {
		t.Fatalf("/md exact reply: %s", got)
	}
	if got := send("eft", "xhigh"); !strings.Contains(got, "effort=xhigh") {
		t.Fatalf("/eft xhigh reply: %s", got)
	}
	if got := send("ctx", ""); !strings.Contains(got, "ac1") || !strings.Contains(got, "claude-5.5") || !strings.Contains(got, "xhigh") {
		t.Fatalf("/ctx reply: %s", got)
	}

	// Switch to /bl (which lacks agy -> cascade reset to opencode + clears model/effort).
	gotSwitch := send("mesh", "bl")
	if !strings.Contains(gotSwitch, "opencode") || !strings.Contains(gotSwitch, "重置") {
		t.Fatalf("expected cascade reset when switching to /bl, got: %s", gotSwitch)
	}

	// Selecting unavailable agyide gives helpful backend message.
	if got := send("clt", "agyide"); !strings.Contains(got, "agy CLI") || !strings.Contains(got, "opencode") {
		t.Fatalf("expected agyide unavailable hint + client list, got: %s", got)
	}

	// Switch to /ac1 + gemini -> /eft reports unsupported.
	_ = send("mesh", "ac1")
	_ = send("clt", "gemini")
	if got := send("eft", "high"); !strings.Contains(got, "不支持") {
		t.Fatalf("expected gemini effort unsupported message, got: %s", got)
	}

	// Switch back to /ac1 + agy + gemini-hydrogen + high, then submit /task.
	_ = send("clt", "agy")
	_ = send("md", "gemini-hydrogen")
	_ = send("eft", "high")
	taskMsg := send("task", "implement feature X")
	if !strings.Contains(taskMsg, "client=agy") || !strings.Contains(taskMsg, "model=gemini-hydrogen") || !strings.Contains(taskMsg, "effort=high") {
		t.Fatalf("expected task summary to carry routing, got: %s", taskMsg)
	}
	if len(submitted) != 1 {
		t.Fatalf("expected 1 submitted task, got %d", len(submitted))
	}
	if submitted[0].TargetMachine != mAc1.ID || submitted[0].Client != "agy" || submitted[0].Model != "gemini-hydrogen" || submitted[0].Effort != "high" {
		t.Fatalf("unexpected submitted task routing: %+v", submitted[0])
	}
	offersAc1, err := tasks.Offers(ctx, mAc1.ID)
	if err != nil || len(offersAc1) != 1 || offersAc1[0].ID != submitted[0].ID {
		t.Fatalf("expected Offers(mAc1) to contain submitted task, got %+v err=%v", offersAc1, err)
	}
	offersBlue, err := tasks.Offers(ctx, mBlue.ID)
	if err != nil || len(offersBlue) != 0 {
		t.Fatalf("expected Offers(mBlue) to be empty, got %+v err=%v", offersBlue, err)
	}

	// /mesh auto clears pinned machine/client/model/effort.
	if got := send("mesh", "auto"); !strings.Contains(got, "auto") {
		t.Fatalf("/mesh auto reply: %s", got)
	}
	_ = send("task", "run auto task")
	if len(submitted) != 2 || submitted[1].TargetMachine != "" || submitted[1].Client != "" {
		t.Fatalf("expected second task to use auto routing: %+v", submitted[1])
	}

	cancel()
	<-errCh
}
