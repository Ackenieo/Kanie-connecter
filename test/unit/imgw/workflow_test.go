package imgw_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/machine-mesh/mesh/cloud/imgw"
	"github.com/machine-mesh/mesh/cloud/workflow"
	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/contracts/fakes"
)

func TestIMWorkflowCommandsAndDefaultRouting(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	clk := fakes.NewClock()
	dir := fakes.NewDirectory()
	tasks := fakes.NewTasks(clk, dir)
	im := newTestIM()

	user, err := dir.CreateUser(ctx, "ackenieo", c.RoleAdmin)
	if err != nil {
		t.Fatal(err)
	}
	code, err := dir.CreateBindCode(ctx, user.ID)
	if err != nil {
		t.Fatal(err)
	}
	mWork, _, _ := dir.RegisterMachine(ctx, "WorkPC", user.ID)
	mWork.CreatedAt = clk.Now()
	mWork.ClientCatalog = []c.ClientCapability{
		{Client: "agyide", Kind: "ide", Backend: "agy", Available: true, Models: []string{"claude5.5", "gemini-4-neon", "gemini-hydrogen"}, Efforts: []string{"low", "high"}},
	}
	_ = dir.UpdateMachine(ctx, mWork)

	var submitted []c.Task
	var gw *imgw.Gateway
	wfSvc := workflow.NewInMemory(workflow.Deps{
		Dir:   dir,
		Tasks: tasks,
		Clock: clk,
		OnTaskSubmitted: func(_ context.Context, task c.Task) {
			submitted = append(submitted, task)
		},
		OnProgress: func(ctx context.Context, runID c.WorkflowRunID, text string) {
			if gw != nil {
				_ = gw.NotifyWorkflowProgress(ctx, runID, text)
			}
		},
	})

	gw = imgw.NewGateway(imgw.Config{DefaultProject: "proj_wf"}, imgw.Deps{
		IM:        im,
		Dir:       dir,
		Tasks:     tasks,
		Clock:     clk,
		Routing:   dir,
		Workflows: wfSvc,
		OnlineFn:  func(id c.MachineID) bool { return id == mWork.ID },
		OnTaskSubmitted: func(_ context.Context, task c.Task) {
			submitted = append(submitted, task)
		},
	})
	go func() { _ = gw.Run(ctx) }()

	from := c.IMIdentity{Platform: "telegram", UserID: "tg_wf"}
	chat := c.IMChat{Platform: "telegram", ChatID: "chat_wf"}
	deadline := time.Now().Add(2 * time.Second)
	bound := false
	for time.Now().Before(deadline) {
		im.SimulateInbound(ctx, c.IMInbound{From: from, Chat: chat, Command: "bind", Args: code})
		select {
		case msg := <-im.sent:
			if strings.Contains(msg.Text, "bound") {
				bound = true
			}
		case <-time.After(5 * time.Millisecond):
		}
		if bound {
			break
		}
	}
	if !bound {
		t.Fatal("failed to bind IM")
	}

	sendAndRead := func(cmd, args string) string {
		t.Helper()
		im.SimulateInbound(ctx, c.IMInbound{From: from, Chat: chat, Command: cmd, Args: args})
		select {
		case msg := <-im.sent:
			return msg.Text
		case <-time.After(2 * time.Second):
			t.Fatalf("timeout waiting reply for /%s %s", cmd, args)
			return ""
		}
	}

	// /flowcreate dispatches direct authority task even if default workflow will later be enabled.
	out := sendAndRead("flowcreate", "dev-pipe 用agyide的claude5.5编排，hydrogen实现，4 neon审查")
	if !strings.Contains(out, "dev-pipe") || len(submitted) != 1 || submitted[0].Source != c.SourceUser {
		t.Fatalf("unexpected /flowcreate output=%q submitted=%+v", out, submitted)
	}

	// Save workflow via service (simulating authority calling mesh_workflow_save).
	_, err = wfSvc.Save(ctx, user.ID, c.WorkflowSpec{
		Name:        "dev-pipe",
		Description: "3-stage pipeline",
		Steps: []c.WorkflowStep{
			{ID: "plan", Role: c.StepPlan, Machine: "wo", Client: "agyide", Model: "claude5.5", Effort: "high"},
			{ID: "impl", Role: c.StepImplement, Machine: "wo", Client: "agyide", Model: "gemini-hydrogen"},
			{ID: "rev", Role: c.StepReview, Machine: "wo", Client: "agyide", Model: "gemini-4-neon", OnRevise: "impl", OnSuccess: "done"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	listOut := sendAndRead("flowlist", "")
	if !strings.Contains(listOut, "dev-pipe") {
		t.Fatalf("/flowlist missing dev-pipe: %s", listOut)
	}
	detailOut := sendAndRead("flowlist", "dev-pipe")
	if !strings.Contains(detailOut, "claude5.5") || !strings.Contains(detailOut, "revise->impl") {
		t.Fatalf("/flowlist dev-pipe missing details: %s", detailOut)
	}

	// Set default workflow and verify /ctx + plain-message routing.
	defOut := sendAndRead("flow", "default dev-pipe")
	if !strings.Contains(defOut, "dev-pipe") {
		t.Fatalf("/flow default output: %s", defOut)
	}
	ctxOut := sendAndRead("ctx", "")
	if !strings.Contains(ctxOut, "default_workflow: dev-pipe") {
		t.Fatalf("/ctx missing default_workflow: %s", ctxOut)
	}

	runMsg := sendAndRead("task", "implement snake game")
	if !strings.Contains(runMsg, "wfr_") {
		t.Fatalf("expected default workflow run wfr_ id, got: %s", runMsg)
	}
	runsIdx := strings.Index(runMsg, "wfr_")
	runID := c.WorkflowRunID(strings.Fields(runMsg[runsIdx:])[0])
	runID = c.WorkflowRunID(strings.TrimRight(string(runID), ")]:"))

	statusOut := sendAndRead("status", string(runID))
	if !strings.Contains(statusOut, string(runID)) || !strings.Contains(statusOut, "plan") {
		t.Fatalf("/status wfr_ unexpected: %s", statusOut)
	}

	cancelOut := sendAndRead("cancel", string(runID))
	if !strings.Contains(cancelOut, "cancelled") {
		t.Fatalf("/cancel wfr_ unexpected: %s", cancelOut)
	}

	// Disable default workflow and verify /flowdel clears it if re-set.
	_ = sendAndRead("flow", "default off")
	if out := sendAndRead("flow", "default dev-pipe"); !strings.Contains(out, "dev-pipe") {
		t.Fatal(out)
	}
	delOut := sendAndRead("flowdel", "dev-pipe")
	if !strings.Contains(delOut, "dev-pipe") {
		t.Fatalf("/flowdel output: %s", delOut)
	}
	if ctxAfter := sendAndRead("ctx", ""); !strings.Contains(ctxAfter, "default_workflow: off") {
		t.Fatalf("expected default_workflow: off after /flowdel, got: %s", ctxAfter)
	}
}
