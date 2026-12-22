package provider

import (
	"context"
	"encoding/json"
	"os/exec"
	"strings"
	"sync"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
)

type openCodeFlags struct {
	auto       bool
	archived   bool
	standalone bool
}

// OpenCodeProvider spawns OpenCode CLI in headless JSON streaming mode.
type OpenCodeProvider struct {
	binary    string
	probeOnce sync.Once
	flags     openCodeFlags
	probeFn   func(ctx context.Context, binary string) string
}

// NewOpenCode returns a Provider backed by the OpenCode CLI.
func NewOpenCode(binary string) Provider {
	if binary == "" {
		binary = "opencode"
	}
	return &OpenCodeProvider{
		binary:  binary,
		probeFn: probeOpenCodeHelp,
	}
}

func (p *OpenCodeProvider) Name() string { return "opencode" }

func (p *OpenCodeProvider) detectFlags(ctx context.Context) openCodeFlags {
	p.probeOnce.Do(func() {
		fn := p.probeFn
		if fn == nil {
			fn = probeOpenCodeHelp
		}
		p.flags = parseOpenCodeSupportedFlags(fn(ctx, p.binary))
	})
	return p.flags
}

func probeOpenCodeHelp(ctx context.Context, binary string) string {
	probeCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	out, err := exec.CommandContext(probeCtx, binary, "run", "--help").CombinedOutput()
	if err != nil && len(out) == 0 {
		return ""
	}
	return string(out)
}

func parseOpenCodeSupportedFlags(helpText string) openCodeFlags {
	return openCodeFlags{
		auto:       strings.Contains(helpText, "--auto"),
		archived:   strings.Contains(helpText, "--archived"),
		standalone: strings.Contains(helpText, "--standalone"),
	}
}

func buildOpenCodeArgs(flags openCodeFlags, hasMCP bool, model, effort string, resumeSessionID ...string) []string {
	args := []string{
		"run",
		"--format", "json",
	}
	if len(resumeSessionID) > 0 {
		if sid := strings.TrimSpace(resumeSessionID[0]); sid != "" {
			args = append(args, "--session", sid)
		}
	}
	if m := strings.TrimSpace(model); m != "" {
		if e := strings.TrimSpace(effort); e != "" && !strings.Contains(m, "#") {
			m += "#" + e
		}
		args = append(args, "--model", m)
	}
	if flags.auto {
		args = append(args, "--auto")
	}
	if flags.archived {
		args = append(args, "--archived")
	}
	if hasMCP && flags.standalone {
		// --standalone ensures OpenCode boots a task-scoped server that honors
		// OPENCODE_CONFIG_CONTENT instead of reusing a global background service.
		args = append(args, "--standalone")
	}
	return args
}

func (p *OpenCodeProvider) Spawn(ctx context.Context, spec SpawnSpec) (Session, error) {
	flags := p.detectFlags(ctx)
	hasMCP := len(spec.MCPServers) > 0
	args := buildOpenCodeArgs(flags, hasMCP, spec.Model, spec.Effort, spec.ResumeSessionID)
	env := cloneEnv(spec.Env)
	if hasMCP {
		raw, err := FormatOpenCodeConfigJSON(spec.MCPServers)
		if err != nil {
			return nil, c.Errorf(c.CodeInternal, "format opencode mcp config: %v", err)
		}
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
		Type      string `json:"type"`
		SessionID string `json:"sessionID"`
		SessionId string `json:"session_id"`
		Error     string `json:"error"`
		Part      struct {
			Type      string `json:"type"`
			Text      string `json:"text"`
			Tool      string `json:"tool"`
			SessionID string `json:"sessionID"`
		} `json:"part"`
	}
	if err := json.Unmarshal([]byte(line), &msg); err != nil {
		return []Event{{Kind: "text", Text: line}}
	}
	var out []Event
	sid := strings.TrimSpace(msg.SessionID)
	if sid == "" {
		sid = strings.TrimSpace(msg.SessionId)
	}
	if sid == "" {
		sid = strings.TrimSpace(msg.Part.SessionID)
	}
	if sid != "" {
		out = append(out, Event{Kind: "session_init", SessionID: sid})
	}

	switch msg.Type {
	case "text":
		if msg.Part.Text != "" {
			out = append(out, Event{Kind: "text", Text: msg.Part.Text})
		}
	case "tool_use":
		if msg.Part.Tool != "" {
			out = append(out, openCodeToolEvent(msg.Part.Tool))
		}
	case "error":
		if msg.Error != "" {
			out = append(out, Event{Kind: "text", Text: msg.Error})
		}
	case "step_start", "step_finish":
	}
	return out
}

func openCodeToolEvent(name string) Event {
	switch strings.ToLower(name) {
	case "write", "edit", "multiedit", "patch", "apply_patch", "notebookedit":
		return Event{Kind: "tool_write", Text: name, WroteFile: true}
	default:
		return Event{Kind: "tool_call", Text: name}
	}
}
