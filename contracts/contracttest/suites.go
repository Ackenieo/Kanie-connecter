// Package contracttest provides reusable conformance suites for contracts
// interfaces. Every production implementation (Postgres scheduler, Git/Scion
// workspace, Postgres memory, Postgres identity) MUST pass its corresponding
// Run* suite before merging to main.
package contracttest

import (
	"context"
	"encoding/json"
	"slices"
	"sync"
	"testing"
	"time"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

// RunDirectory verifies contracts.Directory + contracts.DirectoryAdmin invariants.
func RunDirectory(t *testing.T, dir interface {
	c.Directory
	c.DirectoryAdmin
	c.MachineMetadataAdmin
}) {
	t.Helper()
	ctx := context.Background()

	alice, err := dir.CreateUser(ctx, "alice", c.RoleMember)
	if err != nil || !alice.ID.Valid() {
		t.Fatalf("CreateUser: %v %+v", err, alice)
	}
	code, err := dir.CreateBindCode(ctx, alice.ID)
	if err != nil || code == "" {
		t.Fatalf("CreateBindCode: %v", err)
	}
	tg := c.IMIdentity{Platform: "telegram", UserID: "tg_1001"}
	bound, err := dir.BindIM(ctx, code, tg)
	if err != nil || bound.ID != alice.ID {
		t.Fatalf("BindIM: %v %+v", err, bound)
	}
	// Bind codes must be single-use.
	if _, err := dir.BindIM(ctx, code, tg); err == nil {
		t.Fatal("reused bind code must fail")
	}
	gotU, err := dir.ResolveIM(ctx, tg)
	if err != nil || gotU.ID != alice.ID {
		t.Fatalf("ResolveIM: %v", err)
	}

	m, tok, err := dir.RegisterMachine(ctx, "win-box-1", alice.ID)
	if err != nil || !m.ID.Valid() || tok == "" {
		t.Fatalf("RegisterMachine: %v", err)
	}
	authM, err := dir.AuthenticateMachine(ctx, tok)
	if err != nil || authM.ID != m.ID {
		t.Fatalf("AuthenticateMachine: %v", err)
	}
	testMachineNameAndMetadata(t, ctx, dir, m.ID, tok)
	// Kill switch must immediately invalidate token.
	if err := dir.RevokeMachine(ctx, m.ID); err != nil {
		t.Fatalf("RevokeMachine: %v", err)
	}
	if _, err := dir.AuthenticateMachine(ctx, tok); !c.IsCode(err, c.CodeUnauthenticated) {
		t.Fatalf("revoked machine token still authenticated: %v", err)
	}
}

func testMachineNameAndMetadata(t *testing.T, ctx context.Context, dir interface {
	c.Directory
	c.MachineMetadataAdmin
}, id c.MachineID, token string) {
	t.Helper()
	if err := dir.RenameMachine(ctx, id, " office "); err != nil {
		t.Fatal(err)
	}
	if err := dir.UpdateMachineMetadata(ctx, id, []string{"gpu"}, nil); err != nil {
		t.Fatal(err)
	}
	m, err := dir.AuthenticateMachine(ctx, token)
	if err != nil || m.ID != id || m.Name != "office" ||
		!slices.Equal(m.Capabilities, []string{"gpu"}) || !slices.Equal(m.Tools, c.LocalTools) {
		t.Fatalf("machine after rename and Hello metadata update: %+v, %v", m, err)
	}
	if err := dir.UpdateMachineMetadata(ctx, id, []string{}, nil); err != nil {
		t.Fatal(err)
	}
	m, err = dir.Machine(ctx, id)
	if err != nil || len(m.Capabilities) != 0 {
		t.Fatalf("explicitly empty capabilities should clear the field: %+v, %v", m, err)
	}
}

// TaskEnv wires a TaskService under test with a controllable clock and directory.
type TaskEnv struct {
	Tasks c.TaskService
	Dir   interface {
		c.Directory
		c.DirectoryAdmin
	}
	Advance func(time.Duration)
}

// RunTaskService verifies fencing epochs, exclusive claims, quota, and
// OnLeaseExpiry (leased -> queued, running -> outcome_unknown, never re-queued).
func RunTaskService(t *testing.T, newEnv func(t *testing.T) TaskEnv) {
	t.Helper()
	ctx := context.Background()

	t.Run("exclusive claim and fencing epoch", func(t *testing.T) {
		env := newEnv(t)
		u, _ := env.Dir.CreateUser(ctx, "alice", c.RoleMember)
		m1, _, _ := env.Dir.RegisterMachine(ctx, "m1", u.ID)
		m2, _, _ := env.Dir.RegisterMachine(ctx, "m2", u.ID)

		task, err := env.Tasks.Submit(ctx, c.SubmitRequest{
			CreatedBy: u.ID, Project: c.NewProjectID(), Prompt: "build it",
		})
		if err != nil {
			t.Fatal(err)
		}

		// Race two machines claiming the same task.
		var wg sync.WaitGroup
		wins := make(chan c.Task, 2)
		for _, mid := range []c.MachineID{m1.ID, m2.ID} {
			wg.Add(1)
			go func(id c.MachineID) {
				defer wg.Done()
				if claimed, err := env.Tasks.Claim(ctx, id, task.ID); err == nil {
					wins <- claimed
				}
			}(mid)
		}
		wg.Wait()
		close(wins)
		if len(wins) != 1 {
			t.Fatalf("expected exactly 1 claim winner, got %d", len(wins))
		}
		won := <-wins

		// Lease expires BEFORE Start -> must return to queued, bumping epoch on next claim.
		env.Advance(c.LeaseDuration + time.Second)
		expired, err := env.Tasks.ExpireLeases(ctx)
		if err != nil || len(expired) != 1 {
			t.Fatalf("ExpireLeases: %v %v", expired, err)
		}
		reclaimed, err := env.Tasks.Claim(ctx, m2.ID, task.ID)
		if err != nil {
			t.Fatalf("reclaim after leased expiry: %v", err)
		}
		if reclaimed.Lease.Epoch <= won.Lease.Epoch {
			t.Fatalf("epoch did not advance: %d -> %d", won.Lease.Epoch, reclaimed.Lease.Epoch)
		}
		// Stale holder/epoch MUST be rejected with CodeLeaseLost.
		if err := env.Tasks.Start(ctx, won.Lease.Holder, task.ID, won.Lease.Epoch); !c.IsCode(err, c.CodeLeaseLost) {
			t.Fatalf("stale epoch Start expected lease_lost, got %v", err)
		}
	})

	t.Run("telegram chat reply round trip", func(t *testing.T) {
		env := newEnv(t)
		u, err := env.Dir.CreateUser(ctx, "chat-user", c.RoleMember)
		if err != nil {
			t.Fatal(err)
		}
		m, _, err := env.Dir.RegisterMachine(ctx, "chat-machine", u.ID)
		if err != nil {
			t.Fatal(err)
		}
		task, err := env.Tasks.Submit(ctx, c.SubmitRequest{
			CreatedBy: u.ID, Project: c.NewProjectID(), Prompt: "show status", ReplyFormat: c.ReplyTelegramCard,
		})
		if err != nil {
			t.Fatal(err)
		}
		claimed, err := env.Tasks.Claim(ctx, m.ID, task.ID)
		if err != nil {
			t.Fatal(err)
		}
		if claimed.ReplyFormat != c.ReplyTelegramCard {
			t.Fatalf("claimed reply format = %q", claimed.ReplyFormat)
		}
		if err := env.Tasks.Start(ctx, m.ID, task.ID, claimed.Lease.Epoch); err != nil {
			t.Fatal(err)
		}
		res := &c.TaskResult{Summary: "All done", TelegramCard: &c.TelegramCard{Title: "Completed"}}
		if err := env.Tasks.Transition(ctx, m.ID, task.ID, claimed.Lease.Epoch, c.TaskSucceeded, res); err != nil {
			t.Fatal(err)
		}
		got, err := env.Tasks.Get(ctx, task.ID)
		if err != nil {
			t.Fatal(err)
		}
		if got.Result == nil || got.Result.Summary != "All done" || got.Result.TelegramCard == nil || got.Result.TelegramCard.Title != "Completed" {
			t.Fatalf("unexpected chat result: %+v", got.Result)
		}
	})

	t.Run("running lease expiry becomes outcome_unknown and never re-queues", func(t *testing.T) {
		env := newEnv(t)
		u, _ := env.Dir.CreateUser(ctx, "bob", c.RoleMember)
		m, _, _ := env.Dir.RegisterMachine(ctx, "m1", u.ID)

		task, _ := env.Tasks.Submit(ctx, c.SubmitRequest{
			CreatedBy: u.ID, Project: c.NewProjectID(), Prompt: "deploy step",
		})
		claimed, _ := env.Tasks.Claim(ctx, m.ID, task.ID)
		if err := env.Tasks.Start(ctx, m.ID, task.ID, claimed.Lease.Epoch); err != nil {
			t.Fatal(err)
		}

		// Record a snapshot event, then check dedupe on (task, epoch, seq).
		snapData, _ := json.Marshal(c.SnapshotEvent{Changeset: c.ChangesetFromHash("0123456789abcdef"), Reason: "edit"})
		ev := c.TaskEvent{Task: task.ID, Epoch: claimed.Lease.Epoch, Seq: 1, Kind: c.EventSnapshot, Data: snapData}
		if err := env.Tasks.RecordEvent(ctx, m.ID, ev); err != nil {
			t.Fatal(err)
		}
		if err := env.Tasks.RecordEvent(ctx, m.ID, ev); err != nil {
			t.Fatal(err)
		}
		evs, _, _ := env.Tasks.Events(ctx, task.ID, 0)
		if len(evs) != 1 {
			t.Fatalf("expected idempotent event dedupe, got %d events", len(evs))
		}

		env.Advance(c.LeaseDuration + time.Second)
		if _, err := env.Tasks.ExpireLeases(ctx); err != nil {
			t.Fatal(err)
		}
		after, _ := env.Tasks.Get(ctx, task.ID)
		if after.State != c.TaskOutcomeUnknown {
			t.Fatalf("expected outcome_unknown, got %s", after.State)
		}
		offers, _ := env.Tasks.Offers(ctx, m.ID)
		if len(offers) != 0 {
			t.Fatalf("outcome_unknown task was re-offered: %+v", offers)
		}
	})
}

// WorkspaceMutator writes/reads files inside a workspace under test (disk for
// Git/Scion, map for in-memory fake).
type WorkspaceMutator struct {
	WS    c.Workspace
	Write func(ws c.WorkspaceID, path, content string) error
	Read  func(ws c.WorkspaceID, path string) (string, error)
}

// RunWorkspace verifies immutable changesets, no-op snapshots, sparse safety,
// restore, diff, and immutable milestone tags.
func RunWorkspace(t *testing.T, newWS func(t *testing.T) WorkspaceMutator) {
	t.Helper()
	ctx := context.Background()
	m := newWS(t)
	proj := c.NewProjectID()
	user := c.NewUserID()
	mach := c.NewMachineID()
	task := c.NewTaskID()

	// Seed full workspace with two subdirectories.
	w0, err := m.WS.Open(ctx, c.OpenRequest{Project: proj, Task: task, Machine: mach, User: user})
	if err != nil {
		t.Fatal(err)
	}
	_ = m.Write(w0.ID, "svcA/main.go", "package a // v1")
	_ = m.Write(w0.ID, "svcB/main.go", "package b // v1")
	s1, err := m.WS.Snapshot(ctx, w0.ID, c.SnapshotMeta{Reason: "seed"})
	if err != nil || !s1.Created {
		t.Fatalf("seed snapshot: %+v %v", s1, err)
	}
	// Second snapshot with no edits must be a no-op.
	sNoop, err := m.WS.Snapshot(ctx, w0.ID, c.SnapshotMeta{Reason: "noop"})
	if err != nil || sNoop.Created || sNoop.Changeset != s1.Changeset {
		t.Fatalf("expected no-op snapshot, got %+v %v", sNoop, err)
	}
	_ = m.WS.Close(ctx, w0.ID, true)

	// Open sparse workspace over svcA only; editing svcA must NOT delete svcB!
	wSparse, err := m.WS.Open(ctx, c.OpenRequest{
		Project: proj, Base: s1.Changeset, Paths: []string{"svcA"},
		Task: task, Machine: mach, User: user,
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = m.Write(wSparse.ID, "svcA/main.go", "package a // v2")
	s2, err := m.WS.Snapshot(ctx, wSparse.ID, c.SnapshotMeta{Reason: "update svcA"})
	if err != nil || !s2.Created {
		t.Fatalf("sparse snapshot: %+v %v", s2, err)
	}
	diff, err := m.WS.Diff(ctx, proj, s1.Changeset, s2.Changeset)
	if err != nil || len(diff.Files) != 1 || diff.Files[0].Path != "svcA/main.go" || diff.Files[0].Op != c.FileModified {
		t.Fatalf("sparse diff corrupted untouched paths: %+v %v", diff, err)
	}

	// Restore back to s1.
	if err := m.WS.Restore(ctx, wSparse.ID, s1.Changeset); err != nil {
		t.Fatal(err)
	}
	got, err := m.Read(wSparse.ID, "svcA/main.go")
	if err != nil || got != "package a // v1" {
		t.Fatalf("after restore got %q (%v)", got, err)
	}

	// Immutable milestone tags.
	if err := m.WS.Tag(ctx, proj, s2.Changeset, "m1-rc1"); err != nil {
		t.Fatal(err)
	}
	if !c.IsCode(m.WS.Tag(ctx, proj, s1.Changeset, "m1-rc1"), c.CodeConflict) {
		t.Fatal("overwriting milestone tag must fail with conflict")
	}
	resolved, err := m.WS.ResolveTag(ctx, proj, "m1-rc1")
	if err != nil || resolved != s2.Changeset {
		t.Fatalf("ResolveTag: %v %v", resolved, err)
	}
}

// RunMemory verifies scope isolation, budget cap, and delete authorization.
func RunMemory(t *testing.T, mem c.Memory) {
	t.Helper()
	ctx := context.Background()
	alice := c.User{ID: c.NewUserID(), Name: "alice", Role: c.RoleMember}
	bob := c.User{ID: c.NewUserID(), Name: "bob", Role: c.RoleMember}
	proj := c.NewProjectID()
	mach := c.NewMachineID()

	idA, err := mem.Write(ctx, c.MemoryEntry{
		Scope:     c.MemoryScope{Kind: c.ScopeUser, Ref: string(alice.ID)},
		Text:      "alice prefers table-driven tests",
		CreatedBy: alice.ID,
	})
	if err != nil {
		t.Fatal(err)
	}
	_, _ = mem.Write(ctx, c.MemoryEntry{
		Scope:     c.MemoryScope{Kind: c.ScopeUser, Ref: string(bob.ID)},
		Text:      "bob secret preference",
		CreatedBy: bob.ID,
	})
	_, _ = mem.Write(ctx, c.MemoryEntry{
		Scope:           c.MemoryScope{Kind: c.ScopeProject, Ref: string(proj)},
		Text:            "database migrations live in deploy/migrations",
		SourceChangeset: c.ChangesetFromHash("deadbeef"),
		CreatedBy:       alice.ID,
	})

	brief, err := mem.Compile(ctx, c.BriefRequest{
		Task:        c.Task{ID: c.NewTaskID(), CreatedBy: alice.ID, Project: proj, Prompt: "write migrations and tests"},
		Machine:     mach,
		BudgetBytes: 256,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(brief.Text) > 256 {
		t.Fatalf("brief exceeded budget: %d > 256", len(brief.Text))
	}
	// Bob's user-scoped memory must NEVER leak into Alice's brief.
	if contains(brief.Text, "bob secret") {
		t.Fatalf("leaked other user's memory into brief: %s", brief.Text)
	}
	// Bob cannot delete Alice's memory.
	if !c.IsCode(mem.Delete(ctx, idA, bob), c.CodeDenied) {
		t.Fatal("bob deleted alice's memory")
	}
	if err := mem.Delete(ctx, idA, alice); err != nil {
		t.Fatalf("alice delete own memory: %v", err)
	}
}

func contains(s, sub string) bool {
	return len(sub) > 0 && len(s) >= len(sub) && indexOf(s, sub) >= 0
}

func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}
