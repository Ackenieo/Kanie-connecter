package provider

import (
	"context"
	"encoding/json"
	"strings"

	c "github.com/machine-mesh/mesh/contracts"
)

// GeminiProvider spawns Google Gemini CLI in headless streaming JSON mode.
type GeminiProvider struct {
	binary string
}

// NewGemini returns a Provider backed by the Gemini CLI.
func NewGemini(binary string) Provider {
	if binary == "" {
		binary = "gemini"
	}
	return &GeminiProvider{binary: binary}
}

func (p *GeminiProvider) Name() string { return "gemini" }

func (p *GeminiProvider) Spawn(ctx context.Context, spec SpawnSpec) (Session, error) {
	var cleanup func()
	if len(spec.MCPServers) > 0 && spec.WorkspaceRoot != "" {
		rm, err := stageGeminiWorkspaceSettings(spec.WorkspaceRoot, spec.MCPServers)
		if err != nil {
			return nil, c.Errorf(c.CodeInternal, "stage gemini mcp settings: %v", err)
		}
		cleanup = rm
	}
	args := []string{
		"--output-format", "stream-json",
		"--yolo",
	}
	if m := strings.TrimSpace(spec.Model); m != "" {
		args = append(args, "--model", m)
	}
	if spec.MCPConfigPath != "" {
		env := cloneEnv(spec.Env)
		env["MESH_MCP_CONFIG"] = spec.MCPConfigPath
		spec.Env = env
	}
	// Pipe prompt over stdin instead of -p argv to avoid Windows .cmd metacharacter injection,
	// newline truncation, and the 32 KiB CreateProcess command-line cap.
	return startCLISessionWithIO(ctx, p.binary, args, spec, parseGeminiLine, buildFullPrompt(spec), cleanup)
}

func parseGeminiLine(line string) []Event {
	var msg struct {
		Type      string `json:"type"`
		SessionID string `json:"session_id"`
		Role      string `json:"role"`
		Content   string `json:"content"`
		Text      string `json:"text"`
		Response  string `json:"response"`
		ToolName  string `json:"tool_name"`
		Name      string `json:"name"`
	}
	if err := json.Unmarshal([]byte(line), &msg); err != nil {
		return []Event{{Kind: "text", Text: line}}
	}

	switch msg.Type {
	case "init":
		if sid := strings.TrimSpace(msg.SessionID); sid != "" {
			return []Event{{Kind: "session_init", SessionID: sid}}
		}
	case "message":
		if msg.Role != "user" && msg.Content != "" {
			return []Event{{Kind: "text", Text: msg.Content}}
		}
	case "tool_use", "tool_call":
		tool := msg.ToolName
		if tool == "" {
			tool = msg.Name
		}
		if tool != "" {
			return []Event{geminiToolEvent(tool)}
		}
	case "text":
		if msg.Text != "" {
			return []Event{{Kind: "text", Text: msg.Text}}
		}
	case "result":
		if msg.Response != "" {
			return []Event{{Kind: "text", Text: msg.Response}}
		}
	default:
		if msg.Response != "" {
			return []Event{{Kind: "text", Text: msg.Response}}
		}
	}
	return nil
}

func geminiToolEvent(name string) Event {
	switch strings.ToLower(name) {
	case "write_file", "replace", "edit", "write", "multiedit", "apply_patch":
		return Event{Kind: "tool_write", Text: name, WroteFile: true}
	default:
		return Event{Kind: "tool_call", Text: name}
	}
}
