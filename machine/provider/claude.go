package provider

import (
	"context"
	"encoding/json"
	"strings"

	c "github.com/machine-mesh/mesh/contracts"
)

// ClaudeProvider spawns Claude Code CLI in headless stream-json mode.
type ClaudeProvider struct {
	binary string
}

// NewClaude returns a Provider backed by the Claude Code CLI.
func NewClaude(binary string) Provider {
	if binary == "" {
		binary = "claude"
	}
	return &ClaudeProvider{binary: binary}
}

func (p *ClaudeProvider) Name() string { return "claude" }

func (p *ClaudeProvider) Spawn(ctx context.Context, spec SpawnSpec) (Session, error) {
	args := []string{
		"-p",
		"--output-format", "stream-json",
		"--verbose",
	}
	mcpPath := spec.MCPConfigPath
	var cleanup func()
	if len(spec.MCPServers) > 0 {
		raw, err := FormatClaudeMCPJSON(spec.MCPServers)
		if err != nil {
			return nil, c.Errorf(c.CodeInternal, "format claude mcp config: %v", err)
		}
		tmpPath, rm, err := writeTempMCPFile("mesh-claude-mcp-*.json", raw)
		if err != nil {
			return nil, c.Errorf(c.CodeInternal, "write claude mcp config: %v", err)
		}
		mcpPath = tmpPath
		cleanup = rm
	}
	if mcpPath != "" {
		args = append(args, "--mcp-config", mcpPath)
	}
	if r := strings.TrimSpace(spec.ResumeSessionID); r != "" {
		args = append(args, "--resume", r)
	}
	if m := strings.TrimSpace(spec.Model); m != "" {
		args = append(args, "--model", m)
	}
	if e := strings.TrimSpace(spec.Effort); e != "" {
		args = append(args, "--effort", e)
	}
	args = append(args, "--dangerously-skip-permissions")
	return startCLISessionWithIO(ctx, p.binary, args, spec, parseClaudeLine, buildFullPrompt(spec), cleanup)
}

func parseClaudeLine(line string) []Event {
	var msg struct {
		Type      string `json:"type"`
		SessionID string `json:"session_id"`
		Text      string `json:"text"`
		Name      string `json:"name"`
		Result    string `json:"result"`
		Message   struct {
			Content []struct {
				Type string `json:"type"`
				Text string `json:"text"`
				Name string `json:"name"`
			} `json:"content"`
		} `json:"message"`
		Delta struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"delta"`
	}
	if err := json.Unmarshal([]byte(line), &msg); err != nil {
		return []Event{{Kind: "text", Text: line}}
	}

	switch msg.Type {
	case "system", "init":
		if sid := strings.TrimSpace(msg.SessionID); sid != "" {
			return []Event{{Kind: "session_init", SessionID: sid}}
		}
	case "assistant":
		var out []Event
		for _, block := range msg.Message.Content {
			switch block.Type {
			case "text":
				if block.Text != "" {
					out = append(out, Event{Kind: "text", Text: block.Text})
				}
			case "tool_use":
				out = append(out, toolEvent(block.Name))
			}
		}
		return out
	case "content_block_delta":
		if msg.Delta.Text != "" {
			return []Event{{Kind: "text", Text: msg.Delta.Text}}
		}
	case "tool_use":
		return []Event{toolEvent(msg.Name)}
	case "tool_write":
		return []Event{{Kind: "tool_write", Text: msg.Name, WroteFile: true}}
	case "tool_call":
		return []Event{{Kind: "tool_call", Text: msg.Name}}
	case "result":
		var out []Event
		if sid := strings.TrimSpace(msg.SessionID); sid != "" {
			out = append(out, Event{Kind: "session_init", SessionID: sid})
		}
		if msg.Result != "" {
			out = append(out, Event{Kind: "text", Text: msg.Result})
		}
		return out
	case "text":
		if msg.Text != "" {
			return []Event{{Kind: "text", Text: msg.Text}}
		}
	}
	return nil
}

func toolEvent(name string) Event {
	switch strings.ToLower(name) {
	case "write", "edit", "multiedit", "notebookedit":
		return Event{Kind: "tool_write", Text: name, WroteFile: true}
	default:
		return Event{Kind: "tool_call", Text: name}
	}
}
