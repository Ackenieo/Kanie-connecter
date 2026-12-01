package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/machine-mesh/mesh/cli"
	c "github.com/machine-mesh/mesh/contracts"
)

func TestMeshdAppRESTAndAuth(t *testing.T) {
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
		if _, err := app.pool.Exec(ctx, `TRUNCATE TABLE audit_events, grants, task_events, tasks, peer_rules, machines, bind_codes, im_bindings, users, memories CASCADE`); err != nil {
			t.Fatalf("truncate postgres: %v", err)
		}
		// Verify idempotent re-run of migrations.
		if err := runMigrations(ctx, app.pool); err != nil {
			t.Fatalf("idempotent runMigrations: %v", err)
		}
	}

	ts := httptest.NewServer(app.mux)
	defer ts.Close()

	// Healthcheck without auth must succeed.
	resp, err := http.Get(ts.URL + c.RouteHealthz)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("healthz status = %d", resp.StatusCode)
	}

	// Admin API without token must fail closed with CodeUnauthenticated.
	badClient := cli.NewClient(ts.URL, "wrong_token", ts.Client())
	if _, err := badClient.CreateUser(ctx, c.CreateUserRequest{Name: "eve", Role: c.RoleMember}); !c.IsCode(err, c.CodeUnauthenticated) {
		t.Fatalf("expected CodeUnauthenticated, got %v", err)
	}

	// Admin API with valid token works end-to-end.
	admin := cli.NewClient(ts.URL, "adm_test_secret", ts.Client())
	u, err := admin.CreateUser(ctx, c.CreateUserRequest{Name: "alice", Role: c.RoleMember})
	if err != nil || !u.ID.Valid() {
		t.Fatalf("CreateUser: %v %+v", err, u)
	}
	bc, err := admin.CreateBindCode(ctx, u.ID)
	if err != nil || bc.Code == "" {
		t.Fatalf("CreateBindCode: %v", err)
	}
	reg, err := admin.RegisterMachine(ctx, c.RegisterMachineRequest{
		Name: "box-1", Owner: u.ID, Capabilities: []string{"os:windows"},
	})
	if err != nil || reg.Token == "" {
		t.Fatalf("RegisterMachine: %v", err)
	}
	list, err := admin.ListMachines(ctx)
	if err != nil || len(list.Machines) != 1 || list.Machines[0].ID != reg.Machine.ID {
		t.Fatalf("ListMachines: %v %+v", err, list)
	}

	task, err := admin.SubmitTask(ctx, c.SubmitRequest{
		CreatedBy: u.ID, Project: c.NewProjectID(), Prompt: "check build",
	})
	if err != nil || task.State != c.TaskQueued {
		t.Fatalf("SubmitTask: %v %+v", err, task)
	}
	st, err := admin.TaskStatus(ctx, task.ID, 0, 0)
	if err != nil || st.Task.ID != task.ID {
		t.Fatalf("TaskStatus: %v", err)
	}
	if _, err := admin.CancelTask(ctx, task.ID, u.ID); err != nil {
		t.Fatalf("CancelTask: %v", err)
	}

	// Verify Grants store single-use & AuditSink append.
	scope := c.GrantScope{
		Project:    c.NewProjectID(),
		Changeset:  c.ChangesetFromHash("0123456789abcdef0123456789abcdef01234567"),
		Target:     "main",
		ApprovedBy: u.ID,
	}
	tok, _, err := app.grants.Issue(ctx, scope, time.Minute)
	if err != nil {
		t.Fatalf("grants.Issue: %v", err)
	}
	if err := app.grants.Consume(ctx, scope, tok); err != nil {
		t.Fatalf("grants.Consume: %v", err)
	}
	if err := app.grants.Consume(ctx, scope, tok); !c.IsCode(err, c.CodeDenied) {
		t.Fatalf("reused grant must fail with CodeDenied, got %v", err)
	}
	if err := app.audit.Append(ctx, c.AuditEvent{
		Kind: c.AuditPromote, Actor: string(u.ID), Allowed: true, Detail: "smoke",
	}); err != nil {
		t.Fatalf("audit.Append: %v", err)
	}
}
