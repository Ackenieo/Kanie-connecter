package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"sync"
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

func TestMeshdOpenSelfRegister(t *testing.T) {
	modes := []struct {
		name     string
		dsn      string
		inMemory bool
	}{
		{name: "inmemory", inMemory: true},
	}
	if dsn := os.Getenv("TEST_DATABASE_URL"); dsn != "" {
		modes = append(modes, struct {
			name     string
			dsn      string
			inMemory bool
		}{name: "postgres", dsn: dsn, inMemory: false})
	}

	for _, mode := range modes {
		t.Run(mode.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			app, err := buildMeshApp(ctx, appConfig{
				ReposRoot:   t.TempDir(),
				MaxGitPacks: 2,
				DSN:         mode.dsn,
				AdminToken:  "adm_test_secret",
				InMemory:    mode.inMemory,
			})
			if err != nil {
				t.Fatalf("buildMeshApp: %v", err)
			}
			defer app.close()

			if app.pool != nil {
				if _, err := app.pool.Exec(ctx, `TRUNCATE TABLE audit_events, grants, task_events, tasks, peer_rules, machines, bind_codes, im_bindings, users, memories CASCADE`); err != nil {
					t.Fatalf("truncate postgres: %v", err)
				}
			}

			ts := httptest.NewServer(app.mux)
			defer ts.Close()

			solveChallenge := func(targetTS *httptest.Server, targetApp *meshApp) (string, string) {
				resp, err := targetTS.Client().Get(targetTS.URL + c.RouteMachineChallenge)
				if err != nil {
					t.Fatalf("GET %s: %v", c.RouteMachineChallenge, err)
				}
				defer resp.Body.Close()
				if resp.StatusCode != http.StatusOK {
					t.Fatalf("challenge status = %d", resp.StatusCode)
				}
				var ch c.BootKeyChallenge
				if err := json.NewDecoder(resp.Body).Decode(&ch); err != nil {
					t.Fatalf("decode challenge: %v", err)
				}
				priv, _, err := c.ParseBootPrivateKeyPEM([]byte(targetApp.bootKey.PrivateKeyPEM()))
				if err != nil {
					t.Fatalf("ParseBootPrivateKeyPEM: %v", err)
				}
				plain, err := c.DecryptBootChallenge(priv, ch.Ciphertext)
				if err != nil {
					t.Fatalf("DecryptBootChallenge: %v", err)
				}
				return ch.ChallengeID, plain
			}

			postSelfRegister := func(req c.SelfRegisterMachineRequest) (*http.Response, []byte) {
				if req.ChallengeID == "" && req.ChallengePlaintext == "" {
					req.ChallengeID, req.ChallengePlaintext = solveChallenge(ts, app)
				}
				body, err := json.Marshal(req)
				if err != nil {
					t.Fatalf("marshal request: %v", err)
				}
				resp, err := ts.Client().Post(ts.URL+c.RouteMachineSelfRegister, "application/json", bytes.NewReader(body))
				if err != nil {
					t.Fatalf("POST %s: %v", c.RouteMachineSelfRegister, err)
				}
				defer resp.Body.Close()
				var buf bytes.Buffer
				if _, err := buf.ReadFrom(resp.Body); err != nil {
					t.Fatalf("read response: %v", err)
				}
				return resp, buf.Bytes()
			}

			// 0. Registering without boot-key challenge proof must fail with 401.
			rawNoKey, _ := json.Marshal(c.SelfRegisterMachineRequest{Name: "unverified-box"})
			respNoKey, err := ts.Client().Post(ts.URL+c.RouteMachineSelfRegister, "application/json", bytes.NewReader(rawNoKey))
			if err != nil {
				t.Fatalf("POST no-key: %v", err)
			}
			respNoKey.Body.Close()
			if respNoKey.StatusCode != http.StatusUnauthorized {
				t.Fatalf("expected 401 without boot key proof, got %d", respNoKey.StatusCode)
			}

			// 1. Completely empty DB (0 users): key-verified register succeeds.
			resp1, raw1 := postSelfRegister(c.SelfRegisterMachineRequest{
				Name:         "box-self-1",
				Capabilities: []string{"os:windows", "gpu:none"},
			})
			if resp1.StatusCode != http.StatusOK {
				t.Fatalf("first self-register status = %d, body = %s", resp1.StatusCode, string(raw1))
			}
			var reg1 c.RegisterMachineResponse
			if err := json.Unmarshal(raw1, &reg1); err != nil {
				t.Fatalf("unmarshal reg1: %v", err)
			}
			if !reg1.Machine.ID.Valid() {
				t.Fatalf("invalid Machine.ID: %q", reg1.Machine.ID)
			}
			if !reg1.Machine.Shared {
				t.Fatalf("expected Machine.Shared == true, got false")
			}
			if reg1.Token == "" {
				t.Fatalf("expected non-empty token")
			}
			authM, err := app.dir.AuthenticateMachine(ctx, reg1.Token)
			if err != nil || authM.ID != reg1.Machine.ID {
				t.Fatalf("AuthenticateMachine: err=%v machine=%+v", err, authM)
			}

			// 2. Second call (also blank name -> "machine") reuses same default owner.
			resp2, raw2 := postSelfRegister(c.SelfRegisterMachineRequest{Name: "   "})
			if resp2.StatusCode != http.StatusOK {
				t.Fatalf("second self-register status = %d, body = %s", resp2.StatusCode, string(raw2))
			}
			var reg2 c.RegisterMachineResponse
			if err := json.Unmarshal(raw2, &reg2); err != nil {
				t.Fatalf("unmarshal reg2: %v", err)
			}
			if reg2.Machine.Name != "machine" {
				t.Fatalf("expected default name \"machine\", got %q", reg2.Machine.Name)
			}
			if reg2.Machine.Owner != reg1.Machine.Owner {
				t.Fatalf("expected same default owner %s, got %s", reg1.Machine.Owner, reg2.Machine.Owner)
			}
			if app.pool != nil {
				var userCount int
				if err := app.pool.QueryRow(ctx, `SELECT COUNT(*) FROM users`).Scan(&userCount); err != nil {
					t.Fatalf("count users: %v", err)
				}
				if userCount != 1 {
					t.Fatalf("expected 1 default user in postgres, got %d", userCount)
				}
			}

			// 2b. Explicit owner: valid user works (respects Shared=false), missing returns 404.
			explicitUser, err := app.dir.CreateUser(ctx, "bob", c.RoleMember)
			if err != nil {
				t.Fatalf("CreateUser bob: %v", err)
			}
			respExp, rawExp := postSelfRegister(c.SelfRegisterMachineRequest{
				Name:   "bob-box",
				Owner:  explicitUser.ID,
				Shared: false,
			})
			if respExp.StatusCode != http.StatusOK {
				t.Fatalf("explicit owner status = %d, body = %s", respExp.StatusCode, string(rawExp))
			}
			var regExp c.RegisterMachineResponse
			if err := json.Unmarshal(rawExp, &regExp); err != nil {
				t.Fatalf("unmarshal regExp: %v", err)
			}
			if regExp.Machine.Owner != explicitUser.ID || regExp.Machine.Shared {
				t.Fatalf("unexpected explicit owner machine: %+v", regExp.Machine)
			}
			respMiss, _ := postSelfRegister(c.SelfRegisterMachineRequest{
				Name:  "ghost-box",
				Owner: c.UserID("usr_missing"),
			})
			if respMiss.StatusCode != http.StatusNotFound {
				t.Fatalf("expected 404 for missing owner, got %d", respMiss.StatusCode)
			}

			// 3. Concurrent calls on empty defaultOwner do not create duplicate default users.
			if app.pool != nil {
				if _, err := app.pool.Exec(ctx, `TRUNCATE TABLE audit_events, grants, task_events, tasks, peer_rules, machines, bind_codes, im_bindings, users, memories CASCADE`); err != nil {
					t.Fatalf("truncate postgres for race check: %v", err)
				}
			}
			concApp, err := buildMeshApp(ctx, appConfig{
				ReposRoot:   t.TempDir(),
				MaxGitPacks: 2,
				DSN:         mode.dsn,
				AdminToken:  "adm_test_secret",
				InMemory:    mode.inMemory,
			})
			if err != nil {
				t.Fatalf("buildMeshApp concurrent: %v", err)
			}
			defer concApp.close()
			concTS := httptest.NewServer(concApp.mux)
			defer concTS.Close()

			const workers = 4
			owners := make([]c.UserID, workers)
			var wg sync.WaitGroup
			for i := 0; i < workers; i++ {
				wg.Add(1)
				go func(idx int) {
					defer wg.Done()
					chID, plain := solveChallenge(concTS, concApp)
					body, _ := json.Marshal(c.SelfRegisterMachineRequest{
						Name:               "conc-box",
						ChallengeID:        chID,
						ChallengePlaintext: plain,
					})
					resp, rErr := concTS.Client().Post(concTS.URL+c.RouteMachineSelfRegister, "application/json", bytes.NewReader(body))
					if rErr != nil {
						t.Errorf("concurrent post %d: %v", idx, rErr)
						return
					}
					defer resp.Body.Close()
					if resp.StatusCode != http.StatusOK {
						t.Errorf("concurrent status %d = %d", idx, resp.StatusCode)
						return
					}
					var out c.RegisterMachineResponse
					if dErr := json.NewDecoder(resp.Body).Decode(&out); dErr != nil {
						t.Errorf("decode %d: %v", idx, dErr)
						return
					}
					owners[idx] = out.Machine.Owner
				}(i)
			}
			wg.Wait()
			for i := 1; i < workers; i++ {
				if owners[i] == "" || owners[i] != owners[0] {
					t.Fatalf("concurrent owners mismatch: %v", owners)
				}
			}
			if concApp.pool != nil {
				var userCount int
				if err := concApp.pool.QueryRow(ctx, `SELECT COUNT(*) FROM users`).Scan(&userCount); err != nil {
					t.Fatalf("count concurrent users: %v", err)
				}
				if userCount != 1 {
					t.Fatalf("expected 1 default user after concurrent requests, got %d", userCount)
				}
			}

			// 4. Disabled open registration returns CodeDenied (403).
			disApp, err := buildMeshApp(ctx, appConfig{
				ReposRoot:           t.TempDir(),
				MaxGitPacks:         2,
				DSN:                 mode.dsn,
				AdminToken:          "adm_test_secret",
				InMemory:            mode.inMemory,
				DisableOpenRegister: true,
			})
			if err != nil {
				t.Fatalf("buildMeshApp disabled: %v", err)
			}
			defer disApp.close()
			disTS := httptest.NewServer(disApp.mux)
			defer disTS.Close()

			disBody, _ := json.Marshal(c.SelfRegisterMachineRequest{Name: "blocked-box"})
			disResp, err := disTS.Client().Post(disTS.URL+c.RouteMachineSelfRegister, "application/json", bytes.NewReader(disBody))
			if err != nil {
				t.Fatalf("disabled POST: %v", err)
			}
			defer disResp.Body.Close()
			if disResp.StatusCode != http.StatusForbidden {
				t.Fatalf("expected 403 when DisableOpenRegister=true, got %d", disResp.StatusCode)
			}
			var ce c.Error
			if err := json.NewDecoder(disResp.Body).Decode(&ce); err != nil {
				t.Fatalf("decode error body: %v", err)
			}
			if ce.Code != c.CodeDenied {
				t.Fatalf("expected CodeDenied, got %q", ce.Code)
			}
		})
	}
}

func TestMeshdMachinePolicyAndIsolation(t *testing.T) {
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

	if app.pool != nil {
		if _, err := app.pool.Exec(ctx, `TRUNCATE TABLE audit_events, grants, task_events, tasks, peer_rules, machines, bind_codes, im_bindings, users, memories CASCADE`); err != nil {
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
	projA := c.NewProjectID()
	projB := c.NewProjectID()

	regA, err := admin.RegisterMachine(ctx, c.RegisterMachineRequest{
		Name:            "box-a",
		Owner:           alice.ID,
		AllowedProjects: []c.ProjectID{projA},
		DeniedTools:     []string{c.ToolConsoleExec},
	})
	if err != nil {
		t.Fatal(err)
	}
	regB, err := admin.RegisterMachine(ctx, c.RegisterMachineRequest{
		Name:  "box-b",
		Owner: alice.ID,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Task targeting box-a for disallowed projB must be denied.
	if _, err := admin.SubmitTask(ctx, c.SubmitRequest{
		CreatedBy:     alice.ID,
		Project:       projB,
		Prompt:        "forbidden project",
		TargetMachine: regA.Machine.ID,
	}); !c.IsCode(err, c.CodeDenied) {
		t.Fatalf("expected CodeDenied for disallowed project, got %v", err)
	}
	if _, err := admin.SubmitTask(ctx, c.SubmitRequest{
		CreatedBy:     alice.ID,
		Project:       projA,
		Prompt:        "allowed project",
		TargetMachine: regA.Machine.ID,
	}); err != nil {
		t.Fatalf("SubmitTask on allowed project failed: %v", err)
	}

	// Machine token calling milestone endpoint on disallowed project must get CodeDenied.
	mClient := cli.NewClient(ts.URL, regA.Token, ts.Client())
	if _, err := mClient.TagMilestone(ctx, projB, c.MilestoneArgs{
		Changeset: c.ChangesetFromHash("0123456789abcdef0123456789abcdef01234567"),
		Name:      "v1",
	}); !c.IsCode(err, c.CodeDenied) {
		t.Fatalf("expected CodeDenied for machine milestone on disallowed project, got %v", err)
	}

	// UpdateMachinePolicy expands allowed projects and sets denied tools.
	shared := true
	projects := []c.ProjectID{projA, projB}
	denied := []string{c.ToolConsoleExec, c.ToolAgentSpawn}
	updated, err := admin.UpdateMachinePolicy(ctx, regA.Machine.ID, c.UpdateMachinePolicyRequest{
		Shared:          &shared,
		AllowedProjects: &projects,
		DeniedTools:     &denied,
	})
	if err != nil {
		t.Fatalf("UpdateMachinePolicy: %v", err)
	}
	if !updated.Shared || !slices.Equal(updated.AllowedProjects, projects) || !slices.Equal(updated.DeniedTools, denied) {
		t.Fatalf("unexpected updated policy: %+v", updated)
	}
	if _, err := admin.SubmitTask(ctx, c.SubmitRequest{
		CreatedBy:     alice.ID,
		Project:       projB,
		Prompt:        "now allowed",
		TargetMachine: regA.Machine.ID,
	}); err != nil {
		t.Fatalf("SubmitTask after policy update failed: %v", err)
	}

	// Peer rules grant + list.
	if _, err := admin.GrantPeer(ctx, c.PeerRule{
		From:  regA.Machine.ID,
		To:    regB.Machine.ID,
		Tools: []string{c.ToolWorkspaceDiff},
	}); err != nil {
		t.Fatalf("GrantPeer: %v", err)
	}
	rulesResp, err := admin.ListPeerRules(ctx)
	if err != nil || len(rulesResp.Rules) != 1 || rulesResp.Rules[0].From != regA.Machine.ID {
		t.Fatalf("ListPeerRules = %+v, err=%v", rulesResp, err)
	}
}
