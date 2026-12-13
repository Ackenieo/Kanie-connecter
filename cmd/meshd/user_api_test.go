package main

import (
	"context"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/Ackenieo/ssrconnecter/cli"
	c "github.com/Ackenieo/ssrconnecter/contracts"
)

func TestMeshdUserTokenAndScopedRoutes(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	dsn := os.Getenv("TEST_DATABASE_URL")
	app, err := buildMeshApp(ctx, appConfig{
		ReposRoot:   t.TempDir(),
		MaxGitPacks: 2,
		DSN:         dsn,
		AdminToken:  "adm_test_secret",
		InMemory:    dsn == "",
	})
	if err != nil {
		t.Fatalf("buildMeshApp: %v", err)
	}
	defer app.close()
	app.startBackground(ctx)

	if app.pool != nil {
		if _, err := app.pool.Exec(ctx, `TRUNCATE TABLE audit_events, grants, task_events, tasks, peer_rules, machines, user_tokens, bind_codes, im_bindings, users, memories CASCADE`); err != nil {
			t.Fatalf("truncate postgres: %v", err)
		}
	}

	ts := httptest.NewServer(app.mux)
	defer ts.Close()

	admin := cli.NewClient(ts.URL, "adm_test_secret", ts.Client())
	alice, err := admin.CreateUser(ctx, c.CreateUserRequest{Name: "alice", Role: c.RoleMember})
	if err != nil {
		t.Fatal(err)
	}
	bob, err := admin.CreateUser(ctx, c.CreateUserRequest{Name: "bob", Role: c.RoleMember})
	if err != nil {
		t.Fatal(err)
	}
	mAlice, err := admin.RegisterMachine(ctx, c.RegisterMachineRequest{Name: "alice-pc", Owner: alice.ID})
	if err != nil {
		t.Fatal(err)
	}
	mShared, err := admin.RegisterMachine(ctx, c.RegisterMachineRequest{Name: "shared-pc", Owner: bob.ID, Shared: true})
	if err != nil {
		t.Fatal(err)
	}
	mBobPriv, err := admin.RegisterMachine(ctx, c.RegisterMachineRequest{Name: "bob-priv", Owner: bob.ID})
	if err != nil {
		t.Fatal(err)
	}

	tokResp, err := admin.CreateUserToken(ctx, alice.ID, "laptop")
	if err != nil {
		t.Fatal(err)
	}
	bobTask, err := admin.SubmitTask(ctx, c.SubmitRequest{
		CreatedBy: bob.ID, Project: c.NewProjectID(), Prompt: "bob private", TargetMachine: mBobPriv.Machine.ID,
	})
	if err != nil {
		t.Fatal(err)
	}

	aliceCl := cli.NewClient(ts.URL, tokResp.RawToken, ts.Client())

	// 1. User token rejected on /v1/admin/* endpoints.
	if _, err := aliceCl.CreateUser(ctx, c.CreateUserRequest{Name: "x", Role: c.RoleMember}); !c.IsCode(err, c.CodeUnauthenticated) {
		t.Fatalf("expected CodeUnauthenticated on admin endpoint with user token, got %v", err)
	}

	// 2. /v1/user/me returns alice.
	me, err := aliceCl.UserMe(ctx)
	if err != nil || me.ID != alice.ID {
		t.Fatalf("UserMe: %+v err=%v", me, err)
	}

	// 3. /v1/user/machines exposes alice's + shared machines, hiding bob's private machine.
	machinesResp, err := aliceCl.UserMachines(ctx)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[c.MachineID]bool{}
	for _, m := range machinesResp.Machines {
		seen[m.ID] = true
	}
	if !seen[mAlice.Machine.ID] || !seen[mShared.Machine.ID] || seen[mBobPriv.Machine.ID] {
		t.Fatalf("unexpected user machine visibility: %+v", seen)
	}

	// 4. /v1/user/tasks forces CreatedBy = alice.ID even if request tries to spoof bob.ID.
	sub, err := aliceCl.UserSubmitTask(ctx, c.SubmitRequest{
		CreatedBy: bob.ID, Project: c.NewProjectID(), Prompt: "spoof attempt", TargetMachine: mAlice.Machine.ID,
	})
	if err != nil {
		t.Fatal(err)
	}
	if sub.CreatedBy != alice.ID {
		t.Fatalf("expected CreatedBy forced to %s, got %s", alice.ID, sub.CreatedBy)
	}

	// 5. Alice cannot view bob's task.
	if _, err := aliceCl.UserTaskStatus(ctx, bobTask.ID, 0, 0); !c.IsCode(err, c.CodeDenied) {
		t.Fatalf("expected CodeDenied reading bob's task, got %v", err)
	}

	// 6. Alice can read and cancel her own task.
	st, err := aliceCl.UserTaskStatus(ctx, sub.ID, 0, 0)
	if err != nil || st.Task.ID != sub.ID {
		t.Fatalf("UserTaskStatus: %+v err=%v", st, err)
	}
	if _, err := aliceCl.UserCancelTask(ctx, sub.ID); err != nil {
		t.Fatalf("UserCancelTask: %v", err)
	}

	// 7. Revoking user token invalidates it immediately.
	if _, err := admin.RevokeUserToken(ctx, tokResp.Token.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := aliceCl.UserMe(ctx); !c.IsCode(err, c.CodeUnauthenticated) {
		t.Fatalf("expected CodeUnauthenticated after revoke, got %v", err)
	}
}
