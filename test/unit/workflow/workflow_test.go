package workflow_test

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/machine-mesh/mesh/cloud/workflow"
	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/contracts/fakes"
)

func setupWorkflowHarness(t *testing.T) (*workflow.Service, *fakes.Directory, *fakes.Tasks, *fakes.Clock, c.User, []c.Machine, func() []string) {
	t.Helper()
	ctx := context.Background()
	clk := fakes.NewClock()
	dir := fakes.NewDirectory()
	user, err := dir.CreateUser(ctx, "ackenieo", c.RoleAdmin)
	if err != nil {
		t.Fatal(err)
	}
	m1, _, err := dir.RegisterMachine(ctx, "work-pc", user.ID)
	if err != nil {
		t.Fatal(err)
	}
	m1.CreatedAt = clk.Now()
	m1.ClientCatalog = []c.ClientCapability{
		{Client: "agyide", Kind: "ide", Backend: "agy", Available: true, Models: []string{"claude5.5", "gemini-4-neon", "gemini-hydrogen"}},
		{Client: "codex", Kind: "cli", Backend: "codex", Available: true, Models: []string{"gpt-5.2"}},
	}
	if err := dir.UpdateMachine(ctx, m1); err != nil {
		t.Fatal(err)
	}

	m2, _, err := dir.RegisterMachine(ctx, "win-box", user.ID)
	if err != nil {
		t.Fatal(err)
	}
	m2.CreatedAt = clk.Now().Add(time.Minute)
	m2.ClientCatalog = []c.ClientCapability{
		{Client: "claude", Kind: "cli", Backend: "claude", Available: true, Models: []string{"claude-sonnet-4"}},
	}
	if err := dir.UpdateMachine(ctx, m2); err != nil {
		t.Fatal(err)
	}

	tasks := fakes.NewTasks(clk, dir)
	var mu sync.Mutex
	var progress []string
	svc := workflow.NewInMemory(workflow.Deps{
		Dir:   dir,
		Tasks: tasks,
		Clock: clk,
		OnProgress: func(_ context.Context, _ c.WorkflowRunID, text string) {
			mu.Lock()
			progress = append(progress, text)
			mu.Unlock()
		},
	})
	getProgress := func() []string {
		mu.Lock()
		defer mu.Unlock()
		out := make([]string, len(progress))
		copy(out, progress)
		return out
	}
	return svc, dir, tasks, clk, user, []c.Machine{m1, m2}, getProgress
}

func finishTask(t *testing.T, ctx context.Context, tasks *fakes.Tasks, svc *workflow.Service, clk *fakes.Clock, tid c.TaskID, machine c.MachineID, state c.TaskState, summary string, cs c.ChangesetID) {
	t.Helper()
	task, err := tasks.Get(ctx, tid)
	if err != nil {
		t.Fatal(err)
	}
	claimer := task.TargetMachine
	if claimer == "" {
		claimer = machine
	}
	leased, err := tasks.Claim(ctx, claimer, tid)
	if err != nil {
		t.Fatalf("claim task %s: %v", tid, err)
	}
	if err := tasks.Transition(ctx, leased.Lease.Holder, leased.ID, leased.Lease.Epoch, c.TaskRunning, nil); err != nil {
		t.Fatal(err)
	}
	clk.Advance(time.Second)
	res := &c.TaskResult{Summary: summary, Changeset: cs}
	if state == c.TaskFailed {
		res.Error = c.Errorf(c.CodeInternal, "%s", summary)
	}
	if err := tasks.Transition(ctx, leased.Lease.Holder, leased.ID, leased.Lease.Epoch, state, res); err != nil {
		t.Fatal(err)
	}
	updated, err := tasks.Get(ctx, tid)
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.OnTaskTerminal(ctx, updated); err != nil {
		t.Fatalf("OnTaskTerminal: %v", err)
	}
}

func TestCompilerValidation(t *testing.T) {
	svc, _, _, _, user, machines, _ := setupWorkflowHarness(t)
	ctx := context.Background()

	cases := []struct {
		name    string
		spec    c.WorkflowSpec
		wantErr c.Code
	}{
		{
			name: "invalid name",
			spec: c.WorkflowSpec{
				Name:  "bad/name",
				Steps: []c.WorkflowStep{{ID: "plan", Role: c.StepPlan}},
			},
			wantErr: c.CodeInvalidArgument,
		},
		{
			name: "unsupported effort",
			spec: c.WorkflowSpec{
				Name: "bad-effort",
				Steps: []c.WorkflowStep{
					{ID: "plan", Role: c.StepPlan, Machine: "wo", Client: "agyide", Effort: "ultra"},
				},
			},
			wantErr: c.CodeInvalidArgument,
		},
		{
			name: "unsupported client on machine",
			spec: c.WorkflowSpec{
				Name: "bad-client",
				Steps: []c.WorkflowStep{
					{ID: "plan", Role: c.StepPlan, Machine: "wi", Client: "agyide"},
				},
			},
			wantErr: c.CodeInvalidArgument,
		},
		{
			name: "unknown machine alias",
			spec: c.WorkflowSpec{
				Name: "bad-machine",
				Steps: []c.WorkflowStep{
					{ID: "plan", Role: c.StepPlan, Machine: "zz"},
				},
			},
			wantErr: c.CodeNotFound,
		},
		{
			name: "unconditional on_success cycle",
			spec: c.WorkflowSpec{
				Name: "cycle",
				Steps: []c.WorkflowStep{
					{ID: "a", Role: c.StepPlan, OnSuccess: "b"},
					{ID: "b", Role: c.StepImplement, OnSuccess: "a"},
				},
			},
			wantErr: c.CodeInvalidArgument,
		},
		{
			name: "missing on_revise target",
			spec: c.WorkflowSpec{
				Name: "bad-revise",
				Steps: []c.WorkflowStep{
					{ID: "rev", Role: c.StepReview, OnRevise: "nope", OnSuccess: "done"},
				},
			},
			wantErr: c.CodeInvalidArgument,
		},
		{
			name: "valid loop with revise edge",
			spec: c.WorkflowSpec{
				Name: "good-flow",
				Steps: []c.WorkflowStep{
					{ID: "plan", Role: c.StepPlan, Machine: "wo", Client: "agyide", Model: "claude5.5", Effort: "HIGH"},
					{ID: "impl", Role: c.StepImplement, Machine: "wo", Client: "agyide", Model: "gemini-hydrogen", PassChangeset: true},
					{ID: "rev", Role: c.StepReview, Machine: "wo", Client: "agyide", Model: "gemini-4-neon", OnRevise: "impl", OnSuccess: "done"},
				},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec, err := svc.Save(ctx, user.ID, tc.spec)
			if tc.wantErr != "" {
				if !c.IsCode(err, tc.wantErr) {
					t.Fatalf("got err=%v (code=%s), want %s", err, c.CodeOf(err), tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected err: %v", err)
			}
			if rec.Spec.Steps[0].Machine != string(machines[0].ID) {
				t.Fatalf("alias not resolved to machine ID: %s", rec.Spec.Steps[0].Machine)
			}
			if rec.Spec.Steps[0].Effort != "high" {
				t.Fatalf("effort not normalized: %s", rec.Spec.Steps[0].Effort)
			}
			if len(rec.Hooks) != 7 {
				t.Fatalf("compiled hooks len=%d, want 7", len(rec.Hooks))
			}
		})
	}
}

func TestWorkflowExecutionPlanImplReviewApprove(t *testing.T) {
	svc, _, tasks, clk, user, machines, progress := setupWorkflowHarness(t)
	ctx := context.Background()

	_, err := svc.Save(ctx, user.ID, c.WorkflowSpec{
		Name: "full-dev",
		Steps: []c.WorkflowStep{
			{ID: "plan", Role: c.StepPlan, Machine: "wo", Client: "agyide", Model: "claude5.5", Effort: "high"},
			{ID: "impl", Role: c.StepImplement, Machine: "wo", Client: "agyide", Model: "gemini-hydrogen", PassChangeset: true},
			{ID: "rev", Role: c.StepReview, Machine: "wo", Client: "agyide", Model: "gemini-4-neon", PassChangeset: true, OnRevise: "impl", OnSuccess: "done"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	run, err := svc.StartRun(ctx, user.ID, "full-dev", "proj1", "build auth module")
	if err != nil {
		t.Fatal(err)
	}
	if run.CurrentStep != "plan" || run.StepCount != 1 {
		t.Fatalf("unexpected initial run: %+v", run)
	}

	t1, err := tasks.Get(ctx, run.CurrentTaskID)
	if err != nil {
		t.Fatal(err)
	}
	if t1.Source != c.SourceHookWorker || t1.Client != "agyide" || t1.Model != "claude5.5" || t1.Effort != "high" {
		t.Fatalf("step 1 task metadata mismatch: %+v", t1)
	}

	// Step 1 -> plan finishes
	finishTask(t, ctx, tasks, svc, clk, t1.ID, machines[0].ID, c.TaskSucceeded, "plan complete: step A, step B", "")

	run, err = svc.GetRun(ctx, user, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if run.CurrentStep != "impl" || run.StepCount != 2 {
		t.Fatalf("expected step impl, got %+v", run)
	}

	// Step 2 -> impl produces changeset
	csImpl := c.ChangesetID("chg_" + strings.Repeat("a", 40))
	finishTask(t, ctx, tasks, svc, clk, run.CurrentTaskID, machines[0].ID, c.TaskSucceeded, "implemented auth", csImpl)

	run, err = svc.GetRun(ctx, user, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if run.CurrentStep != "rev" || run.HeadChangeset != csImpl {
		t.Fatalf("expected rev step with changeset %s, got step=%s cs=%s", csImpl, run.CurrentStep, run.HeadChangeset)
	}
	revTask, err := tasks.Get(ctx, run.CurrentTaskID)
	if err != nil {
		t.Fatal(err)
	}
	if revTask.BaseChangeset != csImpl {
		t.Fatalf("changeset did not propagate to review step: got %s want %s", revTask.BaseChangeset, csImpl)
	}

	// Step 3 -> review approves
	finishTask(t, ctx, tasks, svc, clk, revTask.ID, machines[0].ID, c.TaskSucceeded,
		"looks solid\nMESH_VERDICT: {\"verdict\":\"approve\",\"feedback\":\"lgtm\"}", csImpl)

	run, err = svc.GetRun(ctx, user, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if run.State != c.WorkflowRunSucceeded || len(run.StepRuns) != 3 {
		t.Fatalf("expected succeeded run with 3 steps, got state=%s steps=%d", run.State, len(run.StepRuns))
	}
	if len(progress()) == 0 {
		t.Fatal("expected progress callbacks")
	}
}

func TestWorkflowReviseLoopAndMaxLoopsFailure(t *testing.T) {
	svc, _, tasks, clk, user, machines, _ := setupWorkflowHarness(t)
	ctx := context.Background()

	_, err := svc.Save(ctx, user.ID, c.WorkflowSpec{
		Name:     "loop-flow",
		MaxLoops: 1,
		Steps: []c.WorkflowStep{
			{ID: "impl", Role: c.StepImplement, Machine: "wo", Client: "agyide"},
			{ID: "rev", Role: c.StepReview, Machine: "wo", Client: "agyide", OnRevise: "impl", OnSuccess: "done"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	run, err := svc.StartRun(ctx, user.ID, "loop-flow", "proj1", "fix bug")
	if err != nil {
		t.Fatal(err)
	}

	// impl 1 -> rev 1 (revise, loop 1 allowed)
	finishTask(t, ctx, tasks, svc, clk, run.CurrentTaskID, machines[0].ID, c.TaskSucceeded, "attempt 1", "")
	run, _ = svc.GetRun(ctx, user, run.ID)
	finishTask(t, ctx, tasks, svc, clk, run.CurrentTaskID, machines[0].ID, c.TaskSucceeded,
		`MESH_VERDICT: {"verdict":"revise","feedback":"add unit tests"}`, "")

	run, err = svc.GetRun(ctx, user, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if run.State != c.WorkflowRunRunning || run.CurrentStep != "impl" || run.LoopCount != 1 {
		t.Fatalf("expected loop back to impl with loop=1, got %+v", run)
	}
	if run.LastFeedback != "add unit tests" {
		t.Fatalf("expected feedback saved, got %q", run.LastFeedback)
	}

	// impl 2 -> rev 2 (second revise exceeds MaxLoops=1 -> failed)
	finishTask(t, ctx, tasks, svc, clk, run.CurrentTaskID, machines[0].ID, c.TaskSucceeded, "attempt 2", "")
	run, _ = svc.GetRun(ctx, user, run.ID)
	finishTask(t, ctx, tasks, svc, clk, run.CurrentTaskID, machines[0].ID, c.TaskSucceeded,
		`MESH_VERDICT: {"verdict":"revise","feedback":"still broken"}`, "")

	run, err = svc.GetRun(ctx, user, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if run.State != c.WorkflowRunFailed {
		t.Fatalf("expected failed run on max_loops, got %s", run.State)
	}
}

func TestWorkflowOnFailureFallbackAndCancel(t *testing.T) {
	svc, _, tasks, clk, user, machines, _ := setupWorkflowHarness(t)
	ctx := context.Background()

	_, err := svc.Save(ctx, user.ID, c.WorkflowSpec{
		Name: "fallback-flow",
		Steps: []c.WorkflowStep{
			{ID: "primary", Role: c.StepImplement, Machine: "wo", Client: "agyide", OnFailure: "rescue", OnSuccess: "done"},
			{ID: "rescue", Role: c.StepImplement, Machine: "wi", Client: "claude", OnSuccess: "done"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	run, err := svc.StartRun(ctx, user.ID, "fallback-flow", "proj1", "deploy")
	if err != nil {
		t.Fatal(err)
	}
	finishTask(t, ctx, tasks, svc, clk, run.CurrentTaskID, machines[0].ID, c.TaskFailed, "primary failed", "")

	run, err = svc.GetRun(ctx, user, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if run.State != c.WorkflowRunRunning || run.CurrentStep != "rescue" {
		t.Fatalf("expected fallback to rescue, got %+v", run)
	}

	if err := svc.CancelRun(ctx, user, run.ID); err != nil {
		t.Fatalf("CancelRun: %v", err)
	}
	run, err = svc.GetRun(ctx, user, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if run.State != c.WorkflowRunCancelled {
		t.Fatalf("expected cancelled state, got %s", run.State)
	}
}
