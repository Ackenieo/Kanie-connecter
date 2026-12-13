package provider

import (
	"context"
	"encoding/json"
	"strings"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

// OpenCodeProvider spawns OpenCode CLI in headless JSON streaming mode.
type OpenCodeProvider struct {
	binary string
}

// NewOpenCode returns a Provider backed by the OpenCode CLI.
func NewOpenCode(binary string) Provider {
	if binary == "" {
		binary = "opencode"
	}
	return &OpenCodeProvider{binary: binary}
}

func (p *OpenCodeProvider) Name() string { return "opencode" }

func (p *OpenCodeProvider) Spawn(ctx context.Context, spec SpawnSpec) (Session, error) {
	args := []string{
		"run",
		"--format", "json",
		"--auto",
		"--archived",
	}
	env := cloneEnv(spec.Env)
	if len(spec.MCPServers) > 0 {
		raw, err := FormatOpenCodeConfigJSON(spec.MCPServers)
		if err != nil {
			return nil, c.Errorf(c.CodeInternal, "format opencode mcp config: %v", err)
		}
		// --standalone ensures OpenCode boots a task-scoped server that honors
		// OPENCODE_CONFIG_CONTENT instead of reusing a global background service.
		args = append(args, "--standalone")
		env["OPENCODE_CONFIG_CONTENT"] = string(raw)
	}
	if spec.MCPConfigPath != "" {
		env["MESH_MCP_CONFIG"] = spec.MCPConfigPath
	}
	spec.Env = env
	// Pipe the full prompt over UTF-8 stdin so Windows opencode.cmd shims never
	// truncate multiline Brief+Prompt arguments at the first newline.
	return startCLISessionWithIO(ctx, p.binary, args, spec, parseOpenCodeLine, buildFullPrompt(spec), nil)
}

func parseOpenCodeLine(line string) []Event {
	var msg struct {
		Type  string `json:"type"`
		Error string `json:"error"`
		Part  struct {
			Type string `json:"type"`
			Text string `json:"text"`
			Tool string `json:"tool"`
		} `json:"part"`
	}
	if err := json.Unmarshal([]byte(line), &msg); err != nil {
		return []Event{{Kind: "text", Text: line}}
	}

	switch msg.Type {
	case "text":
		if msg.Part.Text != "" {
			return []Event{{Kind: "text", Text: msg.Part.Text}}
		}
	case "tool_use":
		if msg.Part.Tool != "" {
			return []Event{openCodeToolEvent(msg.Part.Tool)}
		}
	case "error":
		if msg.Error != "" {
			return []Event{{Kind: "text", Text: msg.Error}}
		}
	case "step_start", "step_finish":
		return nil
	}
	return nil
}

func openCodeToolEvent(name string) Event {
	switch strings.ToLower(name) {
	case "write", "edit", "multiedit", "patch", "apply_patch", "notebookedit":
		return Event{Kind: "tool_write", Text: name, WroteFile: true}
	default:
		return Event{Kind: "tool_call", Text: name}
	}
}
