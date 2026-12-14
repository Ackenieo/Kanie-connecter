package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	c "github.com/machine-mesh/mesh/contracts"
)

func TestIDEMCPServerLifecycleAndTools(t *testing.T) {
	uid := c.NewUserID()
	mid := c.NewMachineID()
	tid := c.NewTaskID()
	pid := c.NewProjectID()
	cs := c.ChangesetFromHash("0123456789abcdef0123456789abcdef01234567")

	var gotSubmit c.SubmitRequest
	var gotCancel bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer adm_tok" {
			http.Error(w, "unauth", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == c.RouteAdminMachines:
			_ = json.NewEncoder(w).Encode(c.ListMachinesResponse{
				Machines: []c.MachineStatus{
					{Machine: c.Machine{ID: mid, Name: "win-1", Capabilities: []string{"os:windows", "cli:opencode", "cli:codex"}}, Online: true},
					{Machine: c.Machine{ID: c.NewMachineID(), Name: "off-2", Capabilities: []string{"os:linux"}}, Online: false},
				},
			})
		case r.Method == http.MethodPost && r.URL.Path == c.RouteTasks:
			_ = json.NewDecoder(r.Body).Decode(&gotSubmit)
			_ = json.NewEncoder(w).Encode(c.Task{ID: tid, Project: gotSubmit.Project, CreatedBy: gotSubmit.CreatedBy, State: c.TaskQueued})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/tasks/"+string(tid):
			_ = json.NewEncoder(w).Encode(c.TaskStatusResponse{
				Task: c.Task{ID: tid, Project: pid, State: c.TaskSucceeded, HeadChangeset: cs},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/tasks/"+string(tid)+"/cancel":
			gotCancel = true
			_ = json.NewEncoder(w).Encode(c.OKResponse{OK: true})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	mcp := &ideMCPServer{
		cl:          NewClient(srv.URL, "adm_tok", srv.Client()),
		defaultUser: uid,
	}

	input := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"mesh_machine_list","arguments":{"online_only":true,"capability":"cli:codex"}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"mesh_task_submit","arguments":{"prompt":"build snake","machine":"` + string(mid) + `"}}}`,
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"mesh_task_status","arguments":{"task":"` + string(tid) + `","wait_s":5}}}`,
		`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"mesh_task_cancel","arguments":{"task":"` + string(tid) + `"}}}`,
	}, "\n") + "\n"

	var out bytes.Buffer
	if err := mcp.serveStdio(context.Background(), strings.NewReader(input), &out); err != nil {
		t.Fatalf("serveStdio: %v", err)
	}

	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 6 {
		t.Fatalf("expected 6 JSON-RPC responses (notification omitted), got %d:\n%s", len(lines), out.String())
	}

	// Verify initialize & tools/list
	if !strings.Contains(lines[0], `"machine-mesh-ide"`) {
		t.Fatalf("unexpected initialize response: %s", lines[0])
	}
	if !strings.Contains(lines[1], `"mesh_task_submit"`) || !strings.Contains(lines[1], `"mesh_machine_list"`) {
		t.Fatalf("unexpected tools/list response: %s", lines[1])
	}
	// Verify filtered machine list returns only win-1
	var listResp struct {
		Result c.ToolResult `json:"result"`
	}
	if err := json.Unmarshal([]byte(lines[2]), &listResp); err != nil || len(listResp.Result.Content) == 0 {
		t.Fatalf("decode mesh_machine_list response: %v (%s)", err, lines[2])
	}
	if !strings.Contains(listResp.Result.Content[0].Text, `"win-1"`) || strings.Contains(listResp.Result.Content[0].Text, `"off-2"`) {
		t.Fatalf("unexpected mesh_machine_list response: %s", listResp.Result.Content[0].Text)
	}
	// Verify task submit used defaultUser and generated project id
	if gotSubmit.CreatedBy != uid || !gotSubmit.Project.Valid() || gotSubmit.TargetMachine != mid {
		t.Fatalf("unexpected submit payload: %+v", gotSubmit)
	}
	if !strings.Contains(lines[4], string(cs)) {
		t.Fatalf("expected head_changeset in status output: %s", lines[4])
	}
	if !gotCancel {
		t.Fatal("expected cancel endpoint invoked")
	}
}

func TestIDEInstallStatusUninstallAgyAndCodex(t *testing.T) {
	home := t.TempDir()
	proj := t.TempDir()

	// Seed pre-existing Antigravity (both ~/.gemini/config and ~/.gemini/antigravity) & Codex configs.
	agGlobalDir := filepath.Join(home, ".gemini", "config")
	agLegacyDir := filepath.Join(home, ".gemini", "antigravity")
	codexDir := filepath.Join(home, ".codex")
	for _, d := range []string{agGlobalDir, agLegacyDir, codexDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(agGlobalDir, "mcp_config.json"), []byte(`{"mcpServers":{"existing":{"command":"keep-me"}}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(codexDir, "config.toml"), []byte("model = \"gpt-5-codex\"\n\n[mcp_servers.keep]\ncommand = \"uvx\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	// 1. Install global agyide + gptide using default --mode local (no tokens embedded).
	workDir := filepath.Join(home, "agent-work")
	var buf bytes.Buffer
	err := Run([]string{
		"--server", "http://10.0.0.1:8080",
		"--token", "adm_secret_do_not_leak",
		"--json",
		"ide", "install",
		"--target", "agyide,gptide",
		"--home", home,
		"--workdir", workDir,
		"--agent-bin", `/usr/local/bin/meshagent`,
	}, &buf)
	if err != nil {
		t.Fatalf("ide install global: %v", err)
	}

	// Verify Antigravity config uses meshagent mcp-stdio -local and embeds zero tokens.
	agRaw, err := os.ReadFile(filepath.Join(agGlobalDir, "mcp_config.json"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(agRaw), `"existing"`) || !strings.Contains(string(agRaw), `"mesh"`) ||
		!strings.Contains(string(agRaw), "mcp-stdio") || !strings.Contains(string(agRaw), "-local") {
		t.Fatalf("unexpected agyide mcp_config.json:\n%s", agRaw)
	}
	if strings.Contains(string(agRaw), "adm_secret_do_not_leak") || strings.Contains(string(agRaw), "MESH_ADMIN_TOKEN") {
		t.Fatal("admin token must never be embedded into IDE config")
	}
	// Verify legacy ~/.gemini/antigravity/mcp_config.json also updated.
	if !hasJSONMCPEntry(filepath.Join(agLegacyDir, "mcp_config.json"), "mcpServers", "mesh") {
		t.Fatal("expected ~/.gemini/antigravity/mcp_config.json to contain mesh entry")
	}

	// Verify Codex config.toml preserved model & [mcp_servers.keep] and added [mcp_servers.mesh] pointing to meshagent.
	codexRaw, err := os.ReadFile(filepath.Join(codexDir, "config.toml"))
	if err != nil {
		t.Fatal(err)
	}
	codexText := string(codexRaw)
	if !strings.Contains(codexText, `model = "gpt-5-codex"`) || !strings.Contains(codexText, `[mcp_servers.keep]`) ||
		!strings.Contains(codexText, `[mcp_servers.mesh]`) || !strings.Contains(codexText, `meshagent`) || !strings.Contains(codexText, `-local`) {
		t.Fatalf("unexpected codex config.toml:\n%s", codexText)
	}

	// Verify companion skills written for both IDEs.
	for _, sp := range []string{
		filepath.Join(home, ".gemini", "config", "skills", skillFolderName, "SKILL.md"),
		filepath.Join(home, ".codex", "skills", skillFolderName, "SKILL.md"),
	} {
		if b, err := os.ReadFile(sp); err != nil || !strings.Contains(string(b), "mesh_machine_list") {
			t.Fatalf("expected skill file at %s: err=%v", sp, err)
		}
	}

	// Re-installing gptide in --mode remote --embed-token must reject admin tokens...
	err = Run([]string{"--server", "http://10.0.0.1:8080", "--token", "adm_secret_do_not_leak", "ide", "install", "--mode", "remote", "--embed-token", "--target", "gptide", "--home", home, "--bin", "/usr/local/bin/meshctl"}, &buf)
	if !c.IsCode(err, c.CodeInvalidArgument) {
		t.Fatalf("expected CodeInvalidArgument when trying to embed admin token, got %v", err)
	}

	// ...and accept user token (ut_...) in global scope, writing MESH_USER_TOKEN idempotently.
	buf.Reset()
	if err := Run([]string{"--server", "http://10.0.0.1:8080", "ide", "install", "--mode", "remote", "--embed-token", "--user-token", "ut_user_abc", "--target", "gptide", "--home", home, "--bin", "/usr/local/bin/meshctl"}, &buf); err != nil {
		t.Fatalf("remote ide install with user token: %v", err)
	}
	codexRaw2, _ := os.ReadFile(filepath.Join(codexDir, "config.toml"))
	if strings.Count(string(codexRaw2), "[mcp_servers.mesh]") != 1 ||
		!strings.Contains(string(codexRaw2), "MESH_USER_TOKEN") ||
		strings.Contains(string(codexRaw2), "MESH_ADMIN_TOKEN") {
		t.Fatalf("unexpected codex remote config:\n%s", codexRaw2)
	}

	// 2. Project scope must forbid --embed-token.
	err = Run([]string{"--server", "http://10.0.0.1:8080", "--token", "ut_user_abc", "ide", "install", "--mode", "remote", "--target", "agyide", "--scope", "project", "--dir", proj, "--embed-token"}, &buf)
	if !c.IsCode(err, c.CodeInvalidArgument) {
		t.Fatalf("expected CodeInvalidArgument for --scope project --embed-token, got %v", err)
	}

	// 3. Status reports configured=true & skill=true, then uninstall cleans cleanly.
	buf.Reset()
	if err := Run([]string{"--json", "ide", "status", "--target", "agyide,gptide", "--home", home}, &buf); err != nil {
		t.Fatalf("ide status: %v", err)
	}
	if !strings.Contains(buf.String(), `"configured": true`) || !strings.Contains(buf.String(), `"skill_ready": true`) {
		t.Fatalf("unexpected ide status output:\n%s", buf.String())
	}

	buf.Reset()
	if err := Run([]string{"ide", "uninstall", "--target", "agyide,gptide", "--home", home}, &buf); err != nil {
		t.Fatalf("ide uninstall: %v", err)
	}
	agAfter, _ := os.ReadFile(filepath.Join(agGlobalDir, "mcp_config.json"))
	if !strings.Contains(string(agAfter), `"existing"`) || strings.Contains(string(agAfter), `"mesh"`) {
		t.Fatalf("unexpected agyide config after uninstall:\n%s", agAfter)
	}
	codexAfter, _ := os.ReadFile(filepath.Join(codexDir, "config.toml"))
	if !strings.Contains(string(codexAfter), `[mcp_servers.keep]`) || strings.Contains(string(codexAfter), `[mcp_servers.mesh]`) {
		t.Fatalf("unexpected codex config after uninstall:\n%s", codexAfter)
	}
}

func TestIDEMCPServerUserTokenRoutes(t *testing.T) {
	mid := c.NewMachineID()
	tid := c.NewTaskID()
	var (
		gotPaths []string
		gotAuth  string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotPaths = append(gotPaths, r.Method+" "+r.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == c.RouteUserMachines:
			_ = json.NewEncoder(w).Encode(c.ListMachinesResponse{
				Machines: []c.MachineStatus{{Machine: c.Machine{ID: mid, Name: "u-pc"}, Online: true}},
			})
		case r.Method == http.MethodPost && r.URL.Path == c.RouteUserTasks:
			_ = json.NewEncoder(w).Encode(c.Task{ID: tid, State: c.TaskQueued})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/user/tasks/"+string(tid):
			_ = json.NewEncoder(w).Encode(c.TaskStatusResponse{Task: c.Task{ID: tid, State: c.TaskSucceeded}})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/user/tasks/"+string(tid)+"/cancel":
			_ = json.NewEncoder(w).Encode(c.OKResponse{OK: true})
		default:
			http.Error(w, "unexpected route "+r.URL.Path, http.StatusNotFound)
		}
	}))
	defer srv.Close()

	mcp := &ideMCPServer{cl: NewClient(srv.URL, "ut_user_secret", srv.Client())}
	input := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"mesh_machine_list","arguments":{}}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"mesh_task_submit","arguments":{"prompt":"hi","machine":"` + string(mid) + `"}}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"mesh_task_status","arguments":{"task":"` + string(tid) + `"}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"mesh_task_cancel","arguments":{"task":"` + string(tid) + `"}}}`,
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"mesh_milestone_tag","arguments":{"project":"prj_1","changeset":"chg_1","name":"v1"}}}`,
	}, "\n") + "\n"

	var out bytes.Buffer
	if err := mcp.serveStdio(context.Background(), strings.NewReader(input), &out); err != nil {
		t.Fatalf("serveStdio: %v", err)
	}
	if gotAuth != "Bearer ut_user_secret" {
		t.Fatalf("unexpected auth header: %q", gotAuth)
	}
	wantPaths := []string{
		"GET /v1/user/machines",
		"POST /v1/user/tasks",
		"GET /v1/user/tasks/" + string(tid),
		"POST /v1/user/tasks/" + string(tid) + "/cancel",
	}
	if strings.Join(gotPaths, ",") != strings.Join(wantPaths, ",") {
		t.Fatalf("got paths=%v want=%v", gotPaths, wantPaths)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 5 || !strings.Contains(lines[4], `"isError":true`) {
		t.Fatalf("expected milestone_tag error with user token, got:\n%s", out.String())
	}
}

func TestCompanionSkillContentAndPrivacy(t *testing.T) {
	if !strings.HasPrefix(companionSkillMarkdown, "---\n") {
		t.Fatalf("expected YAML frontmatter in companionSkillMarkdown")
	}
	for _, want := range []string{
		"name: machine-mesh",
		"description:",
		"meshagent service",
		"mesh_machine_list",
		"mesh_machine_call",
		"console_open",
		"console_close",
		"mesh_file_push",
		"mesh_file_pull",
		"meshctl file",
		"meshctl console attach",
		"outcome_unknown",
	} {
		if !strings.Contains(companionSkillMarkdown, want) {
			t.Fatalf("companionSkillMarkdown missing required guidance %q", want)
		}
	}
	for _, secret := range []string{
		"BEGIN PRIVATE KEY",
		"BEGIN RSA PRIVATE KEY",
		"mch_01",
		"usr_01",
	} {
		if strings.Contains(companionSkillMarkdown, secret) {
			t.Fatalf("companionSkillMarkdown leaked forbidden sensitive string %q", secret)
		}
	}
	for _, pat := range []string{
		`\b(?:\d{1,3}\.){3}\d{1,3}\b`,
		`[A-Za-z]:\\`,
		`[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}`,
	} {
		if m := regexp.MustCompile(pat).FindString(companionSkillMarkdown); m != "" {
			t.Fatalf("companionSkillMarkdown matched forbidden sensitive pattern %q: %q", pat, m)
		}
	}
}
