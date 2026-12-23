package e2e_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"strings"
	"testing"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/contracts/fakes"
)

// TestP0EndToEndMeshFlow exercises the complete v1 contract chain across
// Telegram bind -> task submit -> workspace snapshot -> cross-machine
// delegation by changeset ID -> authorized machine_call (plus outcome_unknown &
// transitive-call rejection) -> tier-2 IM confirmation + promote -> durable
// memory brief compilation.
func TestP0EndToEndMeshFlow(t *testing.T) {
	ctx := context.Background()
	clk := fakes.NewClock()
	dir := fakes.NewDirectory()
	tasks := fakes.NewTasks(clk, dir)
	ws := fakes.NewWorkspace(clk)
	mem := fakes.NewMemory(clk)
	audit := fakes.NewAudit(clk)
	broker := fakes.NewBroker(dir, tasks, audit)
	im := fakes.NewIM()

	// 1. Multi-user setup + Telegram /bind.
	alice, _ := dir.CreateUser(ctx, "alice", c.RoleMember)
	bob, _ := dir.CreateUser(ctx, "bob", c.RoleMember)
	stranger, _ := dir.CreateUser(ctx, "eve", c.RoleMember)

	bindCode, _ := dir.CreateBindCode(ctx, alice.ID)
	aliceTG := c.IMIdentity{Platform: "telegram", UserID: "tg_alice"}
	if _, err := dir.BindIM(ctx, bindCode, aliceTG); err != nil {
		t.Fatalf("bind alice telegram: %v", err)
	}

	// 2. Register machines A (Alice's) and B (Bob's, granting Alice dispatch).
	mA, _, _ := dir.RegisterMachine(ctx, "alice-laptop", alice.ID)
	mB, _, _ := dir.RegisterMachine(ctx, "bob-gpu-rig", bob.ID)
	mB.Capabilities = []string{"gpu"}
	mB.Dispatchers = []c.UserID{alice.ID}
	_ = dir.UpdateMachine(ctx, mB)
	_, privB, _ := ed25519.GenerateKey(rand.Reader)
	pB, _ := c.SignPeerPolicy(privB, c.PeerPolicyManifest{
		Machine: mB.ID, Revision: 1, AllowSameOwner: true,
		Rules:    []c.PeerPolicyEntry{{From: mA.ID, Tools: []string{c.ToolConsoleExec}}},
		IssuedAt: clk.Now(),
	})
	_ = dir.UpsertPeerPolicy(ctx, pB)

	broker.Connect(mA.ID, nil)
	broker.Connect(mB.ID, func(ctx context.Context, inv c.CallInvoke) (*c.ToolResult, error) {
		var args c.ConsoleExecArgs
		_ = json.Unmarshal(inv.Arguments, &args)
		if args.Command == "hang-after-delivery" {
			return nil, fakes.ErrDropReply
		}
		// Verify Hop==1 prevents transitive calls back into broker.
		if _, err := broker.CallWithHop(ctx, mB.ID, c.CallRequest{
			Call: c.NewToolCallID(), Task: inv.Task, Epoch: 1, Target: mA.ID, Tool: c.ToolConsoleExec,
		}, inv.Hop); !c.IsCode(err, c.CodeDenied) {
			t.Errorf("transitive machine_call must be denied, got %v", err)
		}
		return &c.ToolResult{Content: []c.ToolContent{{Type: "text", Text: "gpu-test-ok"}}}, nil
	})

	// 3. Alice submits top-level task -> Machine A claims, opens workspace, snapshots X.
	proj := c.NewProjectID()
	rootTask, err := tasks.Submit(ctx, c.SubmitRequest{
		CreatedBy: alice.ID, Project: proj, Prompt: "implement api and run gpu check",
	})
	if err != nil {
		t.Fatal(err)
	}
	claimedA, err := tasks.Claim(ctx, mA.ID, rootTask.ID)
	if err != nil {
		t.Fatal(err)
	}
	_ = tasks.Start(ctx, mA.ID, rootTask.ID, claimedA.Lease.Epoch)

	wsA, _ := ws.Open(ctx, c.OpenRequest{Project: proj, Task: rootTask.ID, Machine: mA.ID, User: alice.ID})
	_ = ws.WriteFile(wsA.ID, "api/server.go", "package api // v1")
	_ = ws.WriteFile(wsA.ID, "worker/gpu.go", "package worker // stub")
	snapX, _ := ws.Snapshot(ctx, wsA.ID, c.SnapshotMeta{Reason: "api v1"})

	// 4. Machine A delegates GPU work to Machine B by passing changeset X only!
	childTask, err := tasks.Submit(ctx, c.SubmitRequest{
		CreatedBy:     alice.ID,
		Project:       proj,
		Prompt:        "implement worker/gpu.go",
		RequiredCaps:  []string{"gpu"},
		BaseChangeset: snapX.Changeset,
		ParentID:      rootTask.ID,
	})
	if err != nil {
		t.Fatalf("delegate submit: %v", err)
	}
	_ = tasks.Transition(ctx, mA.ID, rootTask.ID, claimedA.Lease.Epoch, c.TaskDelegated, nil)

	offersB, _ := tasks.Offers(ctx, mB.ID)
	if len(offersB) != 1 || offersB[0].ID != childTask.ID {
		t.Fatalf("expected childTask offered to mB, got %+v", offersB)
	}
	claimedB, _ := tasks.Claim(ctx, mB.ID, childTask.ID)
	_ = tasks.Start(ctx, mB.ID, childTask.ID, claimedB.Lease.Epoch)

	// Depth-1 child cannot delegate further.
	if _, err := tasks.Submit(ctx, c.SubmitRequest{
		CreatedBy: alice.ID, Project: proj, Prompt: "grandchild", ParentID: childTask.ID,
	}); !c.IsCode(err, c.CodeDenied) {
		t.Fatalf("expected depth-2 delegation denied, got %v", err)
	}

	wsB, _ := ws.Open(ctx, c.OpenRequest{
		Project: proj, Base: snapX.Changeset, Paths: []string{"worker"},
		Task: childTask.ID, Machine: mB.ID, User: alice.ID,
	})
	_ = ws.WriteFile(wsB.ID, "worker/gpu.go", "package worker // cuda kernel")
	snapY, _ := ws.Snapshot(ctx, wsB.ID, c.SnapshotMeta{Reason: "gpu kernel"})
	_ = tasks.Transition(ctx, mB.ID, childTask.ID, claimedB.Lease.Epoch, c.TaskSucceeded, &c.TaskResult{
		Summary: "gpu worker ready", Changeset: snapY.Changeset,
	})
	// Sparse safety: api/server.go from snapX must still exist in snapY!
	if ws.ChangesetFiles(proj, snapY.Changeset)["api/server.go"] != "package api // v1" {
		t.Fatal("sparse handoff lost untouched files")
	}

	// 5. Machine A resumes, calls Machine B via mesh_machine_call, and checks outcome_unknown.
	_ = tasks.Transition(ctx, mA.ID, rootTask.ID, claimedA.Lease.Epoch, c.TaskRunning, nil)
	okArgs, _ := json.Marshal(c.ConsoleExecArgs{Command: "nvidia-smi"})
	res, err := broker.Call(ctx, mA.ID, c.CallRequest{
		Call: c.NewToolCallID(), Task: rootTask.ID, Epoch: claimedA.Lease.Epoch,
		Target: mB.ID, Tool: c.ToolConsoleExec, Arguments: okArgs,
	})
	if err != nil || res.Content[0].Text != "gpu-test-ok" {
		t.Fatalf("machine_call failed: %+v %v", res, err)
	}

	hangArgs, _ := json.Marshal(c.ConsoleExecArgs{Command: "hang-after-delivery"})
	_, unkErr := broker.Call(ctx, mA.ID, c.CallRequest{
		Call: c.NewToolCallID(), Task: rootTask.ID, Epoch: claimedA.Lease.Epoch,
		Target: mB.ID, Tool: c.ToolConsoleExec, Arguments: hangArgs,
	})
	if !c.IsCode(unkErr, c.CodeOutcomeUnknown) || c.CodeOf(unkErr).Retryable() {
		t.Fatalf("expected non-retryable outcome_unknown, got %v", unkErr)
	}

	// 6. Tag milestone + Tier-2 Promote requiring Telegram confirmation.
	if err := ws.Tag(ctx, proj, snapY.Changeset, "v0.1.0"); err != nil {
		t.Fatal(err)
	}
	cfmID := c.NewConfirmID()
	_, _ = im.AskConfirm(ctx, c.ConfirmPrompt{
		Confirm: cfmID,
		Chat:    c.IMChat{Platform: "telegram", ChatID: "chat_team"},
		Text:    "Approve promote v0.1.0 -> main?",
	})
	if c.CanConfirm(stranger, rootTask, mA) {
		t.Fatal("stranger must not be allowed to confirm")
	}
	if !c.CanConfirm(alice, rootTask, mA) {
		t.Fatal("task creator alice must be allowed to confirm")
	}
	grant := ws.IssuePromoteGrant(proj, snapY.Changeset, "main", 2*time.Minute)
	if err := ws.Promote(ctx, proj, snapY.Changeset, "main", grant); err != nil {
		t.Fatalf("Promote with grant: %v", err)
	}
	// Reusing single-use grant must fail.
	if !c.IsCode(ws.Promote(ctx, proj, snapY.Changeset, "main", grant), c.CodeDenied) {
		t.Fatal("reused promote grant must fail")
	}

	// 7. Complete task, write durable memory citing snapY, verify next task's brief.
	_ = tasks.Transition(ctx, mA.ID, rootTask.ID, claimedA.Lease.Epoch, c.TaskSucceeded, &c.TaskResult{
		Summary: "shipped v0.1.0", Changeset: snapY.Changeset,
	})
	_, _ = mem.Write(ctx, c.MemoryEntry{
		Scope:           c.MemoryScope{Kind: c.ScopeProject, Ref: string(proj)},
		Text:            "GPU worker lives in worker/gpu.go on bob-gpu-rig",
		SourceTask:      rootTask.ID,
		SourceChangeset: snapY.Changeset,
		CreatedBy:       alice.ID,
	})
	nextTask, _ := tasks.Submit(ctx, c.SubmitRequest{
		CreatedBy: alice.ID, Project: proj, Prompt: "optimize gpu worker",
	})
	brief, _ := mem.Compile(ctx, c.BriefRequest{Task: nextTask, Machine: mA.ID})
	if !strings.Contains(brief.Text, "worker/gpu.go") {
		t.Fatalf("expected compiled brief to cite prior task memory, got %q", brief.Text)
	}
}
