package provider

import (
	"context"
	"encoding/json"
	"strings"
)

// CodexProvider spawns OpenAI Codex CLI in headless JSON mode.
type CodexProvider struct {
	binary string
}

// NewCodex returns a Provider backed by the Codex CLI.
func NewCodex(binary string) Provider {
	if binary == "" {
		binary = "codex"
	}
	return &CodexProvider{binary: binary}
}

func (p *CodexProvider) Name() string { return "codex" }

func (p *CodexProvider) Spawn(ctx context.Context, spec SpawnSpec) (Session, error) {
	args := []string{"exec", "--json", buildFullPrompt(spec)}
	if spec.MCPConfigPath != "" {
		env := make(map[string]string, len(spec.Env)+1)
		for k, v := range spec.Env {
			env[k] = v
		}
		env["MESH_MCP_CONFIG"] = spec.MCPConfigPath
		spec.Env = env
	}
	return startCLISession(ctx, p.binary, args, spec, parseCodexLine)
}

func parseCodexLine(line string) []Event {
	var msg struct {
		Type string `json:"type"`
		Text string `json:"text"`
		Name string `json:"name"`
		Item struct {
			Type    string `json:"type"`
			Text    string `json:"text"`
			Command string `json:"command"`
			Tool    string `json:"tool"`
		} `json:"item"`
		Msg struct {
			Message string `json:"message"`
		} `json:"msg"`
	}
	if err := json.Unmarshal([]byte(line), &msg); err != nil {
		return []Event{{Kind: "text", Text: line}}
	}

	switch msg.Type {
	case "item.completed", "item.started":
		switch strings.ToLower(msg.Item.Type) {
		case "file_change", "patch":
			return []Event{{Kind: "tool_write", Text: msg.Item.Text, WroteFile: true}}
		case "command_execution", "mcp_tool_call":
			name := msg.Item.Tool
			if name == "" {
				name = msg.Item.Command
			}
			return []Event{{Kind: "tool_call", Text: name}}
		case "agent_message", "message":
			if msg.Item.Text != "" {
				return []Event{{Kind: "text", Text: msg.Item.Text}}
			}
		}
	case "tool_write":
		return []Event{{Kind: "tool_write", Text: msg.Name, WroteFile: true}}
	case "tool_call":
		return []Event{{Kind: "tool_call", Text: msg.Name}}
	case "text":
		if msg.Text != "" {
			return []Event{{Kind: "text", Text: msg.Text}}
		}
	default:
		if msg.Msg.Message != "" {
			return []Event{{Kind: "text", Text: msg.Msg.Message}}
		}
	}
	return nil
}
