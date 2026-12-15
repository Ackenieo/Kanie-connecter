package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/machine/provider"
)

func (d *Daemon) historyPaths() provider.HistoryPaths {
	p := d.cfg.HistoryPaths
	if p.WorkDir == "" {
		p.WorkDir = d.cfg.WorkDir
	}
	if p.Now == nil && d.clock != nil {
		p.Now = d.clock.Now
	}
	return p
}

func (d *Daemon) execSessionHistoryList(ctx context.Context, raw json.RawMessage) (*c.ToolResult, error) {
	var args c.SessionHistoryListArgs
	if err := json.Unmarshal(raw, &args); err != nil {
		return nil, c.Errorf(c.CodeInvalidArgument, "session_history_list args: %v", err)
	}
	res, err := provider.ListClientHistory(ctx, d.historyPaths(), args.Client, args.Cwd, args.Limit)
	if err != nil {
		return nil, err
	}
	return jsonToolResult(res)
}

func (d *Daemon) execSessionHistoryRead(ctx context.Context, raw json.RawMessage) (*c.ToolResult, error) {
	var args c.SessionHistoryReadArgs
	if err := json.Unmarshal(raw, &args); err != nil {
		return nil, c.Errorf(c.CodeInvalidArgument, "session_history_read args: %v", err)
	}
	res, err := provider.ReadClientHistory(ctx, d.historyPaths(), args.Client, args.SessionID, args.Cwd, args.MaxBytes)
	if err != nil {
		return nil, err
	}
	return jsonToolResult(res)
}

func (d *Daemon) execSessionHistoryInject(ctx context.Context, at *activeTask, role c.CallerRole, raw json.RawMessage) (*c.ToolResult, error) {
	var args c.SessionHistoryInjectArgs
	if err := json.Unmarshal(raw, &args); err != nil {
		return nil, c.Errorf(c.CodeInvalidArgument, "session_history_inject args: %v", err)
	}
	var parts []string
	if len(args.SnippetLabels) > 0 {
		snips, err := d.fetchSnippetsByLabels(ctx, at, role, args.SnippetLabels)
		if err != nil {
			return nil, err
		}
		if block := formatSnippetContextBlock(snips); block != "" {
			parts = append(parts, block)
		}
	}
	if txt := strings.TrimSpace(args.Text); txt != "" {
		parts = append(parts, txt)
	}
	combined := strings.Join(parts, "\n\n")
	if combined == "" {
		return nil, c.Errorf(c.CodeInvalidArgument, "text or non-empty snippet_labels required")
	}

	res, err := provider.InjectClientHistory(ctx, d.historyPaths(), provider.HistoryInjectRequest{
		Client:       args.Client,
		SessionID:    args.SessionID,
		Cwd:          args.Cwd,
		Mode:         args.Mode,
		TargetClient: args.TargetClient,
		Text:         combined,
	})
	if err != nil {
		return nil, err
	}
	return jsonToolResult(res)
}

func (d *Daemon) fetchSnippetsByLabels(ctx context.Context, at *activeTask, role c.CallerRole, labels []string) ([]c.MemorySnippet, error) {
	if len(labels) == 0 {
		return nil, nil
	}
	raw, err := json.Marshal(c.SnippetGetArgs{Labels: labels})
	if err != nil {
		return nil, err
	}
	res, err := d.execMeshTool(ctx, at, role, c.ToolSnippetGet, raw)
	if err != nil {
		return nil, err
	}
	if len(res.Content) == 0 {
		return nil, nil
	}
	var decoded struct {
		Snippets []c.MemorySnippet `json:"snippets"`
	}
	if err := json.Unmarshal([]byte(res.Content[0].Text), &decoded); err != nil {
		return nil, c.Errorf(c.CodeInternal, "decode snippet response: %v", err)
	}
	return decoded.Snippets, nil
}

func formatSnippetContextBlock(snippets []c.MemorySnippet) string {
	if len(snippets) == 0 {
		return ""
	}
	var b strings.Builder
	b.WriteString("## Shared Context Snippets (from Team Lead)\n")
	for _, s := range snippets {
		title := s.Title
		if title == "" {
			title = s.Label
		}
		fmt.Fprintf(&b, "\n### [%s] %s\n%s\n", s.Label, title, s.Content)
	}
	return strings.TrimSpace(b.String())
}
