package provider

import (
	"context"
	"encoding/json"
	"strings"

	c "github.com/machine-mesh/mesh/contracts"
)

// AgyProvider spawns Google Antigravity CLI (`agy`) in headless stream-json
// mode with task-scoped workspace `.agents/mcp_config.json` injection.
type AgyProvider struct {
	binary string
}

// NewAgy returns a Provider backed by the Antigravity CLI (`agy`).
func NewAgy(binary string) Provider {
	if binary == "" {
		if resolved := resolveCLIBinary("agy"); resolved != "" {
			binary = resolved
		} else {
			binary = "agy"
		}
	}
	return &AgyProvider{binary: binary}
}

func (p *AgyProvider) Name() string { return "agy" }

func (p *AgyProvider) Spawn(ctx context.Context, spec SpawnSpec) (Session, error) {
	var cleanup func()
	if len(spec.MCPServers) > 0 && spec.WorkspaceRoot != "" {
		rm, err := stageAgyWorkspaceMCPConfig(spec.WorkspaceRoot, spec.MCPServers)
		if err != nil {
			return nil, c.Errorf(c.CodeInternal, "stage agy mcp_config: %v", err)
		}
		cleanup = rm
	}
	args := []string{
		"-p",
		"--output-format", "stream-json",
		"--dangerously-skip-permissions",
	}
	if r := strings.TrimSpace(spec.ResumeSessionID); r != "" {
		args = append(args, "--conversation", r)
	}
	if m := strings.TrimSpace(spec.Model); m != "" {
		args = append(args, "--model", m)
	}
	if e := strings.TrimSpace(spec.Effort); e != "" {
		args = append(args, "--effort", e)
	}
	if spec.MCPConfigPath != "" {
		env := cloneEnv(spec.Env)
		env["MESH_MCP_CONFIG"] = spec.MCPConfigPath
		spec.Env = env
	}
	// Pipe prompt over stdin to avoid Windows command-line injection and 32 KiB argv limits.
	return startCLISessionWithIO(ctx, p.binary, args, spec, parseAgyLine, buildFullPrompt(spec), cleanup)
}

func parseAgyLine(line string) []Event {
	var env struct {
		Event          string `json:"event"`
		ConversationID string `json:"conversation_id"`
		SessionID      string `json:"session_id"`
		Init           *struct {
			ConversationID string `json:"conversation_id"`
			SessionID      string `json:"session_id"`
		} `json:"init"`
		StepUpdate *struct {
			State     string `json:"state"`
			StepType  string `json:"step_type"`
			ToolName  string `json:"tool_name"`
			TextDelta string `json:"text_delta"`
			ToolInfo  *struct {
				Name string `json:"name"`
			} `json:"tool_info"`
		} `json:"step_update"`
		Result *struct {
			Status   string `json:"status"`
			Response string `json:"response"`
			Error    string `json:"error"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(line), &env); err != nil {
		return []Event{{Kind: "text", Text: line}}
	}

	switch env.Event {
	case "init":
		sid := strings.TrimSpace(env.ConversationID)
		if sid == "" {
			sid = strings.TrimSpace(env.SessionID)
		}
		if sid == "" && env.Init != nil {
			sid = strings.TrimSpace(env.Init.ConversationID)
			if sid == "" {
				sid = strings.TrimSpace(env.Init.SessionID)
			}
		}
		if sid != "" {
			return []Event{{Kind: "session_init", SessionID: sid}}
		}
		return nil
	case "step_update":
		if env.StepUpdate == nil {
			return nil
		}
		su := env.StepUpdate
		switch su.StepType {
		case "agent_response":
			if su.TextDelta != "" {
				return []Event{{Kind: "text", Text: su.TextDelta}}
			}
		case "tool":
			if !strings.EqualFold(su.State, "DONE") {
				return nil
			}
			tool := su.ToolName
			if tool == "" && su.ToolInfo != nil {
				tool = su.ToolInfo.Name
			}
			if tool != "" {
				return []Event{agyToolEvent(tool)}
			}
		}
	case "result":
		if env.Result == nil {
			return nil
		}
		if env.Result.Response != "" {
			return []Event{{Kind: "text", Text: env.Result.Response}}
		}
		if env.Result.Error != "" {
			return []Event{{Kind: "text", Text: env.Result.Error}}
		}
	}
	return nil
}

func agyToolEvent(name string) Event {
	switch strings.ToLower(name) {
	case "write_file", "write_to_file", "edit_file", "replace_file_content",
		"multi_replace_file_content", "write", "edit", "multiedit", "apply_patch":
		return Event{Kind: "tool_write", Text: name, WroteFile: true}
	default:
		return Event{Kind: "tool_call", Text: name}
	}
}
