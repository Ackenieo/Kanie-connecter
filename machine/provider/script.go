package provider

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
)

// ScriptStep defines one deterministic action for ScriptProvider.
type ScriptStep struct {
	Type      string          `json:"type"` // "mcp" | "write_file" | "sleep_ms" | "text" | "fail"
	Tool      string          `json:"tool,omitempty"`
	Arguments json.RawMessage `json:"arguments,omitempty"`
	Path      string          `json:"path,omitempty"`
	Content   string          `json:"content,omitempty"`
	Text      string          `json:"text,omitempty"`
	DelayMs   int             `json:"delay_ms,omitempty"`
	ExitCode  int             `json:"exit_code,omitempty"`
}

type scriptPayload struct {
	Steps   []ScriptStep `json:"steps"`
	Summary string       `json:"summary,omitempty"`
}

// ScriptProvider is a deterministic zero-LLM provider for MVP and E2E tests.
type ScriptProvider struct {
	httpClient *http.Client
}

// NewScript returns a deterministic ScriptProvider.
func NewScript() Provider {
	return &ScriptProvider{
		httpClient: &http.Client{Timeout: 30 * time.Second},
	}
}

func (p *ScriptProvider) Name() string { return "script" }

func (p *ScriptProvider) Spawn(ctx context.Context, spec SpawnSpec) (Session, error) {
	steps, summary := parseScriptSteps(spec)
	runCtx, cancel := context.WithCancel(ctx)
	s := &scriptSession{
		id:       string(c.NewAgentID()),
		events:   make(chan Event, 32),
		done:     make(chan struct{}),
		cancelCh: make(chan struct{}),
		cancelFn: cancel,
		http:     p.httpClient,
	}
	go s.run(runCtx, spec, steps, summary)
	return s, nil
}

func parseScriptSteps(spec SpawnSpec) ([]ScriptStep, string) {
	raw := strings.TrimSpace(spec.Prompt)
	var obj scriptPayload
	if strings.HasPrefix(raw, "{") && json.Unmarshal([]byte(raw), &obj) == nil && len(obj.Steps) > 0 {
		return obj.Steps, obj.Summary
	}
	var arr []ScriptStep
	if strings.HasPrefix(raw, "[") && json.Unmarshal([]byte(raw), &arr) == nil && len(arr) > 0 {
		return arr, ""
	}
	if mcpURL := spec.Env["MESH_MCP_URL"]; mcpURL != "" {
		args, _ := json.Marshal(c.WorkspaceSnapshotArgs{Reason: "script default snapshot"})
		return []ScriptStep{
			{Type: "text", Text: spec.Prompt},
			{Type: "mcp", Tool: c.ToolWorkspaceSnapshot, Arguments: args},
		}, ""
	}
	return []ScriptStep{
		{Type: "text", Text: spec.Prompt},
		{Type: "write_file", Path: ".mesh_script_done", Content: spec.Prompt + "\n"},
	}, ""
}

type scriptSession struct {
	id         string
	events     chan Event
	done       chan struct{}
	cancelCh   chan struct{}
	cancelOnce sync.Once
	cancelFn   context.CancelFunc
	http       *http.Client
}

func (s *scriptSession) ID() string           { return s.id }
func (s *scriptSession) Events() <-chan Event { return s.events }

func (s *scriptSession) Cancel(ctx context.Context) error {
	s.cancelOnce.Do(func() {
		close(s.cancelCh)
		s.cancelFn()
	})
	select {
	case <-s.done:
		return nil
	case <-ctx.Done():
		return c.Errorf(c.CodeCancelled, "cancel script session: %v", ctx.Err())
	}
}

func (s *scriptSession) emit(ev Event) {
	select {
	case s.events <- ev:
	case <-s.cancelCh:
	}
}

func (s *scriptSession) run(ctx context.Context, spec SpawnSpec, steps []ScriptStep, summary string) {
	defer close(s.done)
	defer close(s.events)

	exitCode := 0
	for i, step := range steps {
		if ctx.Err() != nil {
			exitCode = 1
			break
		}
		switch step.Type {
		case "text":
			s.emit(Event{Kind: "text", Text: step.Text})
		case "sleep_ms":
			select {
			case <-ctx.Done():
				exitCode = 1
			case <-time.After(time.Duration(step.DelayMs) * time.Millisecond):
			}
		case "write_file":
			if err := writeWorkspaceFile(spec.WorkspaceRoot, step.Path, step.Content); err != nil {
				s.emit(Event{Kind: "text", Text: err.Error()})
				exitCode = 1
			} else {
				s.emit(Event{Kind: "tool_write", Text: step.Path, WroteFile: true})
			}
		case "mcp":
			out, err := s.callMCP(ctx, spec.Env["MESH_MCP_URL"], spec.Env["MESH_MCP_SECRET"], i+1, step.Tool, step.Arguments)
			if err != nil {
				s.emit(Event{Kind: "text", Text: err.Error()})
				exitCode = 1
			} else {
				s.emit(Event{Kind: "tool_call", Text: fmt.Sprintf("%s: %s", step.Tool, out)})
			}
		case "fail":
			if step.Text != "" {
				s.emit(Event{Kind: "text", Text: step.Text})
			}
			if step.ExitCode != 0 {
				exitCode = step.ExitCode
			} else {
				exitCode = 1
			}
		}
		if exitCode != 0 {
			break
		}
	}
	if exitCode == 0 && summary != "" {
		s.emit(Event{Kind: "text", Text: summary})
	}
	s.emit(Event{Kind: "exit", ExitCode: exitCode})
}

func writeWorkspaceFile(root, relPath, content string) error {
	if root == "" {
		return fmt.Errorf("workspace root is empty")
	}
	clean := filepath.Clean(relPath)
	if filepath.IsAbs(clean) || strings.HasPrefix(clean, "..") {
		return fmt.Errorf("unsafe path %q", relPath)
	}
	full := filepath.Join(root, clean)
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		return err
	}
	return os.WriteFile(full, []byte(content), 0o644)
}

func (s *scriptSession) callMCP(ctx context.Context, endpoint, secret string, id int, tool string, args json.RawMessage) (string, error) {
	if endpoint == "" {
		return "", fmt.Errorf("MESH_MCP_URL is not set")
	}
	if len(args) == 0 {
		args = json.RawMessage(`{}`)
	}
	reqBody, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      tool,
			"arguments": args,
		},
	})
	if err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(reqBody))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	if secret != "" {
		req.Header.Set("Authorization", "Bearer "+secret)
	}
	resp, err := s.http.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return "", err
	}
	var rpcResp struct {
		Result *c.ToolResult `json:"result"`
		Error  *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(raw, &rpcResp); err != nil {
		return "", fmt.Errorf("decode mcp response: %w", err)
	}
	if rpcResp.Error != nil {
		return "", fmt.Errorf("mcp error %d: %s", rpcResp.Error.Code, rpcResp.Error.Message)
	}
	if rpcResp.Result == nil {
		return "", nil
	}
	var texts []string
	for _, item := range rpcResp.Result.Content {
		texts = append(texts, item.Text)
	}
	joined := strings.Join(texts, "\n")
	if rpcResp.Result.IsError {
		return "", fmt.Errorf("tool %s error: %s", tool, joined)
	}
	return joined, nil
}
