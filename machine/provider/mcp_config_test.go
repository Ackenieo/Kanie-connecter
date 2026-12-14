package provider

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestMCPConfigFormats(t *testing.T) {
	servers := []MCPServerConfig{{
		Name:    "mesh",
		Command: `C:\Program Files\mesh\meshagent.exe`,
		Args:    []string{"mcp-stdio", "-url", "http://127.0.0.1:43210/mcp/tsk_1"},
		Env:     map[string]string{"MESH_MODE": "strict"},
	}}

	// 1. Claude Code JSON
	claudeRaw, err := FormatClaudeMCPJSON(servers)
	if err != nil {
		t.Fatalf("FormatClaudeMCPJSON: %v", err)
	}
	var claudeDoc struct {
		MCPServers map[string]struct {
			Command string            `json:"command"`
			Args    []string          `json:"args"`
			Env     map[string]string `json:"env"`
		} `json:"mcpServers"`
	}
	if err := json.Unmarshal(claudeRaw, &claudeDoc); err != nil {
		t.Fatalf("unmarshal claude json: %v", err)
	}
	cm, ok := claudeDoc.MCPServers["mesh"]
	if !ok || cm.Command != servers[0].Command || !slices.Equal(cm.Args, servers[0].Args) || cm.Env["MESH_MODE"] != "strict" {
		t.Fatalf("unexpected claude mcp config: %+v", claudeDoc)
	}

	// 2. OpenCode JSON (mcp.servers.<name> with type=local & command array)
	ocRaw, err := FormatOpenCodeConfigJSON(servers)
	if err != nil {
		t.Fatalf("FormatOpenCodeConfigJSON: %v", err)
	}
	var ocDoc struct {
		MCP struct {
			Servers map[string]struct {
				Type        string            `json:"type"`
				Command     []string          `json:"command"`
				Enabled     bool              `json:"enabled"`
				Environment map[string]string `json:"environment"`
			} `json:"servers"`
		} `json:"mcp"`
	}
	if err := json.Unmarshal(ocRaw, &ocDoc); err != nil {
		t.Fatalf("unmarshal opencode json: %v", err)
	}
	om, ok := ocDoc.MCP.Servers["mesh"]
	wantCmd := append([]string{servers[0].Command}, servers[0].Args...)
	if !ok || om.Type != "local" || !om.Enabled || !slices.Equal(om.Command, wantCmd) || om.Environment["MESH_MODE"] != "strict" {
		t.Fatalf("unexpected opencode mcp config: %+v", ocDoc)
	}

	// 3. Codex CLI -c args & TOML
	codexArgs := FormatCodexMCPConfigArgs(servers)
	joined := strings.Join(codexArgs, " ")
	if !strings.Contains(joined, `-c mcp_servers.mesh.command="C:\\Program Files\\mesh\\meshagent.exe"`) {
		t.Fatalf("missing escaped codex command arg: %s", joined)
	}
	if !strings.Contains(joined, `-c mcp_servers.mesh.args=["mcp-stdio","-url","http://127.0.0.1:43210/mcp/tsk_1"]`) {
		t.Fatalf("missing codex args override: %s", joined)
	}
	if !strings.Contains(joined, `-c mcp_servers.mesh.env.MESH_MODE="strict"`) {
		t.Fatalf("missing codex env override: %s", joined)
	}

	codexTOML := FormatCodexMCPTOML(servers)
	if !strings.Contains(codexTOML, "[mcp_servers.mesh]") || !strings.Contains(codexTOML, "[mcp_servers.mesh.env]") {
		t.Fatalf("unexpected codex toml:\n%s", codexTOML)
	}

	// 4. Gemini CLI settings.json merge preserves unrelated keys
	existing := []byte(`{"theme":"dark","mcpServers":{"keep":{"command":"echo"}}}`)
	gemRaw, err := MergeGeminiSettingsJSON(existing, servers)
	if err != nil {
		t.Fatalf("MergeGeminiSettingsJSON: %v", err)
	}
	var gemDoc map[string]any
	if err := json.Unmarshal(gemRaw, &gemDoc); err != nil {
		t.Fatalf("unmarshal gemini settings: %v", err)
	}
	if gemDoc["theme"] != "dark" {
		t.Fatalf("lost existing gemini setting: %+v", gemDoc)
	}
	mcpMap, _ := gemDoc["mcpServers"].(map[string]any)
	if _, ok := mcpMap["keep"]; !ok {
		t.Fatalf("lost existing gemini mcp server: %+v", mcpMap)
	}
	if _, ok := mcpMap["mesh"]; !ok {
		t.Fatalf("missing injected mesh server: %+v", mcpMap)
	}
}

func TestStageGeminiWorkspaceSettingsCleanupAndExclude(t *testing.T) {
	wsRoot := t.TempDir()
	gitInfo := filepath.Join(wsRoot, ".git", "info")
	if err := os.MkdirAll(gitInfo, 0o755); err != nil {
		t.Fatal(err)
	}

	servers := []MCPServerConfig{{Name: "mesh", Command: "meshagent", Args: []string{"mcp-stdio"}}}

	// Case 1: no prior .gemini/settings.json -> created then removed on cleanup.
	cleanup, err := stageGeminiWorkspaceSettings(wsRoot, servers)
	if err != nil {
		t.Fatalf("stageGeminiWorkspaceSettings: %v", err)
	}
	settingsPath := filepath.Join(wsRoot, ".gemini", "settings.json")
	if _, err := os.Stat(settingsPath); err != nil {
		t.Fatalf("expected settings.json to exist: %v", err)
	}
	excl, err := os.ReadFile(filepath.Join(gitInfo, "exclude"))
	if err != nil || !strings.Contains(string(excl), ".gemini/settings.json") {
		t.Fatalf("expected .git/info/exclude entry, got %q err=%v", string(excl), err)
	}
	cleanup()
	if _, err := os.Stat(settingsPath); !os.IsNotExist(err) {
		t.Fatalf("expected settings.json removed on cleanup, err=%v", err)
	}

	// Case 2: existing .gemini/settings.json -> merged then restored verbatim.
	if err := os.MkdirAll(filepath.Dir(settingsPath), 0o755); err != nil {
		t.Fatal(err)
	}
	orig := `{"model":"gemini-2.5-pro"}`
	if err := os.WriteFile(settingsPath, []byte(orig), 0o600); err != nil {
		t.Fatal(err)
	}
	cleanup2, err := stageGeminiWorkspaceSettings(wsRoot, servers)
	if err != nil {
		t.Fatalf("stageGeminiWorkspaceSettings existing: %v", err)
	}
	merged, _ := os.ReadFile(settingsPath)
	if !strings.Contains(string(merged), `"mesh"`) || !strings.Contains(string(merged), `"gemini-2.5-pro"`) {
		t.Fatalf("expected merged settings, got %s", string(merged))
	}
	cleanup2()
	restored, _ := os.ReadFile(settingsPath)
	if string(restored) != orig {
		t.Fatalf("expected restored original settings %q, got %q", orig, string(restored))
	}
}

func TestParseGeminiLineAndNormalizeCLIList(t *testing.T) {
	evText := parseGeminiLine(`{"type":"message","role":"assistant","content":"hello"}`)
	if len(evText) != 1 || evText[0].Kind != "text" || evText[0].Text != "hello" {
		t.Fatalf("unexpected gemini text event: %+v", evText)
	}
	if evUser := parseGeminiLine(`{"type":"message","role":"user","content":"ignored"}`); len(evUser) != 0 {
		t.Fatalf("expected user echo ignored, got %+v", evUser)
	}
	evWrite := parseGeminiLine(`{"type":"tool_use","tool_name":"write_file"}`)
	if len(evWrite) != 1 || evWrite[0].Kind != "tool_write" || !evWrite[0].WroteFile {
		t.Fatalf("unexpected gemini write event: %+v", evWrite)
	}
	evCall := parseGeminiLine(`{"type":"tool_use","tool_name":"run_shell_command"}`)
	if len(evCall) != 1 || evCall[0].Kind != "tool_call" || evCall[0].Text != "run_shell_command" {
		t.Fatalf("unexpected gemini call event: %+v", evCall)
	}
	if NewGemini("").Name() != "gemini" {
		t.Fatal("expected gemini provider name")
	}

	got := NormalizeCLIList([]string{" OpenCode ", "codex", "opencode", "", "CLAUDE"})
	want := []string{"opencode", "codex", "claude"}
	if !slices.Equal(got, want) {
		t.Fatalf("NormalizeCLIList = %v, want %v", got, want)
	}
}

func TestAgyMCPConfigStagingAndParseStreamJSON(t *testing.T) {
	// Verify remote Streamable HTTP uses serverUrl and stdio preserves existing servers.
	existing := []byte(`{"mcpServers":{"existing":{"command":"foo"}}}`)
	merged, err := MergeAgyMCPConfigJSON(existing, []MCPServerConfig{
		{Name: "mesh", Command: "meshagent", Args: []string{"mcp-stdio", "-url", "http://127.0.0.1:9999"}},
		{Name: "remote", URL: "https://mcp.example.com/mcp"},
	})
	if err != nil {
		t.Fatalf("MergeAgyMCPConfigJSON: %v", err)
	}
	var doc struct {
		MCPServers map[string]map[string]any `json:"mcpServers"`
	}
	if err := json.Unmarshal(merged, &doc); err != nil {
		t.Fatalf("unmarshal agy mcp_config: %v", err)
	}
	if _, ok := doc.MCPServers["existing"]; !ok {
		t.Fatalf("lost existing agy mcp server: %+v", doc)
	}
	if doc.MCPServers["mesh"]["command"] != "meshagent" {
		t.Fatalf("unexpected agy stdio entry: %+v", doc.MCPServers["mesh"])
	}
	if doc.MCPServers["remote"]["serverUrl"] != "https://mcp.example.com/mcp" {
		t.Fatalf("expected serverUrl for agy remote server: %+v", doc.MCPServers["remote"])
	}

	// Verify workspace .agents/mcp_config.json staging, git exclude, and cleanup.
	wsRoot := t.TempDir()
	gitInfo := filepath.Join(wsRoot, ".git", "info")
	if err := os.MkdirAll(gitInfo, 0o755); err != nil {
		t.Fatal(err)
	}
	cleanup, err := stageAgyWorkspaceMCPConfig(wsRoot, []MCPServerConfig{{Name: "mesh", Command: "meshagent"}})
	if err != nil {
		t.Fatalf("stageAgyWorkspaceMCPConfig: %v", err)
	}
	cfgPath := filepath.Join(wsRoot, ".agents", "mcp_config.json")
	if _, err := os.Stat(cfgPath); err != nil {
		t.Fatalf("expected .agents/mcp_config.json to exist: %v", err)
	}
	excl, _ := os.ReadFile(filepath.Join(gitInfo, "exclude"))
	if !strings.Contains(string(excl), ".agents/mcp_config.json") {
		t.Fatalf("expected .agents/mcp_config.json in .git/info/exclude, got %q", string(excl))
	}
	cleanup()
	if _, err := os.Stat(cfgPath); !os.IsNotExist(err) {
		t.Fatalf("expected .agents/mcp_config.json removed on cleanup, err=%v", err)
	}

	// Verify stream-json NDJSON event parsing.
	if evs := parseAgyLine(`{"event":"init","init":{"cwd":"/tmp"}}`); len(evs) != 0 {
		t.Fatalf("expected init ignored, got %+v", evs)
	}
	evDelta := parseAgyLine(`{"event":"step_update","step_update":{"state":"ACTIVE","step_type":"agent_response","text_delta":"hello"}}`)
	if len(evDelta) != 1 || evDelta[0].Kind != "text" || evDelta[0].Text != "hello" {
		t.Fatalf("unexpected agy delta event: %+v", evDelta)
	}
	if evActiveTool := parseAgyLine(`{"event":"step_update","step_update":{"state":"ACTIVE","step_type":"tool","tool_name":"write_file"}}`); len(evActiveTool) != 0 {
		t.Fatalf("expected ACTIVE tool step skipped until DONE, got %+v", evActiveTool)
	}
	evWrite := parseAgyLine(`{"event":"step_update","step_update":{"state":"DONE","step_type":"tool","tool_name":"write_to_file"}}`)
	if len(evWrite) != 1 || evWrite[0].Kind != "tool_write" || !evWrite[0].WroteFile {
		t.Fatalf("unexpected agy write event: %+v", evWrite)
	}
	evCmd := parseAgyLine(`{"event":"step_update","step_update":{"state":"DONE","step_type":"tool","tool_name":"run_command"}}`)
	if len(evCmd) != 1 || evCmd[0].Kind != "tool_call" || evCmd[0].Text != "run_command" {
		t.Fatalf("unexpected agy tool call event: %+v", evCmd)
	}
	evRes := parseAgyLine(`{"event":"result","result":{"status":"SUCCESS","response":"done"}}`)
	if len(evRes) != 1 || evRes[0].Kind != "text" || evRes[0].Text != "done" {
		t.Fatalf("unexpected agy result event: %+v", evRes)
	}
	if NewAgy("").Name() != "agy" {
		t.Fatal("expected agy provider name")
	}
}

func TestDetectAvailableIDEs(t *testing.T) {
	noBin := func(string) (string, error) { return "", os.ErrNotExist }

	emptyHome := t.TempDir()
	if got := detectAvailableIDEs("linux", emptyHome, "", noBin); len(got) != 0 {
		t.Fatalf("expected no IDEs in empty home, got %v", got)
	}

	home := t.TempDir()
	localApp := filepath.Join(home, "AppData", "Local")
	agyExe := filepath.Join(localApp, "Programs", "antigravity", "Antigravity.exe")
	codexCfg := filepath.Join(home, ".codex", "config.toml")
	for _, f := range []string{agyExe, codexCfg} {
		if err := os.MkdirAll(filepath.Dir(f), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(f, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	got := detectAvailableIDEs("windows", home, localApp, func(bin string) (string, error) {
		if bin == "code" {
			return "C:\\VSCode\\code.cmd", nil
		}
		return "", os.ErrNotExist
	})
	want := []string{"agyide", "gptide", "vscode"}
	if !slices.Equal(got, want) {
		t.Fatalf("detectAvailableIDEs = %v, want %v", got, want)
	}
}
