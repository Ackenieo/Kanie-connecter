package cli

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
)

func TestCLIAllCommands(t *testing.T) {
	uid := c.NewUserID()
	mid1 := c.NewMachineID()
	mid2 := c.NewMachineID()
	pid := c.NewProjectID()
	tid := c.NewTaskID()
	chg := c.ChangesetFromHash("deadbeef01234567")

	var statusCalls atomic.Int32
	var gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")

		switch {
		case r.Method == http.MethodPost && r.URL.Path == c.RouteAdminUsers:
			var req c.CreateUserRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Fatal(err)
			}
			_ = json.NewEncoder(w).Encode(c.User{ID: uid, Name: req.Name, Role: req.Role})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/admin/users/"+string(uid)+"/bind-code":
			_ = json.NewEncoder(w).Encode(c.BindCodeResponse{Code: "BIND123", ExpiresAt: "2026-01-01T00:10:00Z"})

		case r.Method == http.MethodPost && r.URL.Path == c.RouteAdminMachines:
			var req c.RegisterMachineRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Fatal(err)
			}
			_ = json.NewEncoder(w).Encode(c.RegisterMachineResponse{
				Machine: c.Machine{
					ID: mid1, Name: req.Name, Owner: req.Owner,
					Shared: req.Shared, Capabilities: req.Capabilities,
				},
				Token: "mch_secret_tok",
			})

		case r.Method == http.MethodGet && r.URL.Path == c.RouteAdminMachines:
			_ = json.NewEncoder(w).Encode(c.ListMachinesResponse{
				Machines: []c.MachineStatus{{
					Machine: c.Machine{ID: mid1, Name: "rig-1", Owner: uid, Capabilities: []string{"gpu"}},
					Online:  true,
				}},
			})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/admin/machines/"+string(mid1)+"/policy":
			var req c.UpdateMachinePolicyRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Fatal(err)
			}
			m := c.Machine{ID: mid1, Name: "rig-1", Owner: uid}
			if req.Shared != nil {
				m.Shared = *req.Shared
			}
			if req.AllowedProjects != nil {
				m.AllowedProjects = *req.AllowedProjects
			}
			if req.DeniedTools != nil {
				m.DeniedTools = *req.DeniedTools
			}
			_ = json.NewEncoder(w).Encode(m)

		case r.Method == http.MethodGet && r.URL.Path == c.RouteAdminPeerRules:
			_ = json.NewEncoder(w).Encode(c.ListPeerRulesResponse{
				Rules: []c.PeerRule{{From: mid1, To: mid2, Tools: []string{c.ToolConsoleExec}}},
			})

		case r.Method == http.MethodPost && r.URL.Path == c.RouteAdminPeerRules:
			var req c.PeerRule
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Fatal(err)
			}
			if req.From != mid1 || req.To != mid2 || (len(req.Tools) != 2 && len(req.Tools) != 0) {
				t.Fatalf("unexpected peer rule: %+v", req)
			}
			_ = json.NewEncoder(w).Encode(c.OKResponse{OK: true})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/admin/machines/"+string(mid1)+"/revoke":
			_ = json.NewEncoder(w).Encode(c.OKResponse{OK: true})

		case r.Method == http.MethodPost && r.URL.Path == c.RouteTasks:
			var req c.SubmitRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Fatal(err)
			}
			_ = json.NewEncoder(w).Encode(c.Task{
				ID: tid, CreatedBy: req.CreatedBy, Project: req.Project,
				Prompt: req.Prompt, State: c.TaskQueued,
			})

		case r.Method == http.MethodGet && r.URL.Path == "/v1/tasks/"+string(tid):
			n := statusCalls.Add(1)
			state := c.TaskRunning
			if n >= 2 || r.URL.Query().Get("wait_s") == "" {
				state = c.TaskSucceeded
			}
			_ = json.NewEncoder(w).Encode(c.TaskStatusResponse{
				Task: c.Task{
					ID: tid, State: state, HeadChangeset: chg,
					Result: &c.TaskResult{Summary: "done", Changeset: chg},
				},
				Events:     []c.TaskEvent{{Task: tid, Seq: int64(n), Kind: c.EventProgress, Text: "step"}},
				NextCursor: int(n),
			})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/tasks/"+string(tid)+"/cancel":
			var req c.CancelTaskRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Fatal(err)
			}
			if req.By != uid {
				t.Fatalf("expected cancel by %s, got %s", uid, req.By)
			}
			_ = json.NewEncoder(w).Encode(c.OKResponse{OK: true})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/projects/"+string(pid)+"/milestones":
			var req c.MilestoneArgs
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Fatal(err)
			}
			_ = json.NewEncoder(w).Encode(c.OKResponse{OK: true})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/projects/"+string(pid)+"/promote":
			var req c.PromoteRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Fatal(err)
			}
			if req.Target != "main" || req.Grant != "grant_1" || req.By != uid {
				t.Fatalf("unexpected promote: %+v", req)
			}
			_ = json.NewEncoder(w).Encode(c.OKResponse{OK: true})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/admin/users/"+string(uid)+"/tokens":
			var req c.CreateUserTokenRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			_ = json.NewEncoder(w).Encode(c.CreateUserTokenResponse{
				Token:    c.UserTokenInfo{ID: "utk_123", UserID: uid, Name: req.Name, CreatedAt: time.Unix(1700000000, 0).UTC()},
				RawToken: "ut_secret_123",
			})

		case r.Method == http.MethodGet && r.URL.Path == "/v1/admin/users/"+string(uid)+"/tokens":
			_ = json.NewEncoder(w).Encode(c.ListUserTokensResponse{
				Tokens: []c.UserTokenInfo{{ID: "utk_123", UserID: uid, Name: "laptop", CreatedAt: time.Unix(1700000000, 0).UTC()}},
			})

		case r.Method == http.MethodPost && r.URL.Path == "/v1/admin/user-tokens/utk_123/revoke":
			_ = json.NewEncoder(w).Encode(c.OKResponse{OK: true})

		default:
			http.Error(w, "unexpected route "+r.Method+" "+r.URL.Path, http.StatusNotFound)
		}
	}))
	defer srv.Close()

	t.Setenv("MESH_SERVER", srv.URL)
	t.Setenv("MESH_ADMIN_TOKEN", "adm_tok")

	cases := []struct {
		name string
		args []string
		want string
	}{
		{"user_create", []string{"user", "create", "--name", "alice", "--role", "admin"}, string(uid)},
		{"user_bind_code", []string{"user", "bind-code", "--user", string(uid)}, "BIND123"},
		{"user_token_create", []string{"user", "token", "create", "--user", string(uid), "--name", "laptop"}, "ut_secret_123"},
		{"user_token_list", []string{"user", "token", "list", "--user", string(uid)}, "utk_123"},
		{"user_token_revoke", []string{"user", "token", "revoke", "--id", "utk_123"}, "ok=true"},
		{"machine_register", []string{"--json", "machine", "register", "--name", "rig-1", "--owner", string(uid), "--shared", "--caps", "gpu,win"}, "mch_secret_tok"},
		{"machine_list", []string{"machine", "list"}, "rig-1"},
		{"machine_policy", []string{"machine", "policy", "--machine", string(mid1), "--shared=false", "--allowed-projects", string(pid), "--denied-tools", "console_exec"}, "denied=console_exec"},
		{"machine_peer_rules", []string{"machine", "peer-rules"}, "tools=console_exec"},
		{"machine_grant_peer", []string{"machine", "grant-peer", "--from", string(mid1), "--to", string(mid2), "--tools", "console_exec,workspace_diff"}, "ok=true"},
		{"machine_revoke_peer", []string{"machine", "revoke-peer", "--from", string(mid1), "--to", string(mid2)}, "revoked peer"},
		{"machine_revoke", []string{"machine", "revoke", "--machine", string(mid1)}, "revoked=" + string(mid1)},
		{"task_submit", []string{"task", "submit", "--user", string(uid), "--project", string(pid), "--prompt", "hi", "--machine", string(mid1), "--caps", "gpu", "--base", string(chg)}, string(tid)},
		{"task_status_wait", []string{"task", "status", "--task", string(tid), "--wait", "2"}, "state=succeeded"},
		{"task_cancel", []string{"task", "cancel", "--task", string(tid), "--by", string(uid)}, "cancelled=" + string(tid)},
		{"milestone_tag", []string{"milestone", "tag", "--project", string(pid), "--changeset", string(chg), "--name", "v1.0.0"}, "tag=v1.0.0"},
		{"milestone_promote", []string{"milestone", "promote", "--project", string(pid), "--changeset", string(chg), "--target", "main", "--grant", "grant_1", "--by", string(uid)}, "promoted=" + string(chg)},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			if err := Run(tc.args, &out); err != nil {
				t.Fatalf("Run(%v) failed: %v", tc.args, err)
			}
			if !strings.Contains(out.String(), tc.want) {
				t.Fatalf("output %q missing %q", out.String(), tc.want)
			}
			if gotAuth != "Bearer adm_tok" {
				t.Fatalf("unexpected auth header %q", gotAuth)
			}
		})
	}
}

func TestCLIErrorsAndValidation(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_ = json.NewEncoder(w).Encode(c.Errorf(c.CodeDenied, "admin token invalid"))
	}))
	defer srv.Close()

	var out bytes.Buffer
	err := Run([]string{"--server", srv.URL, "machine", "list"}, &out)
	if !c.IsCode(err, c.CodeDenied) {
		t.Fatalf("expected CodeDenied, got %v", err)
	}

	err = Run([]string{"user", "create"}, &out)
	if !c.IsCode(err, c.CodeInvalidArgument) {
		t.Fatalf("expected CodeInvalidArgument, got %v", err)
	}
}
