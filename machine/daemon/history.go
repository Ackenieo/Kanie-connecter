package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/machine/provider"
)

const (
	pendingInjectionTTL = 20 * time.Minute
	maxPendingInjects   = 32
)

type pendingInjection struct {
	Client          string
	TargetSessionID string
	ResumeSessionID string
	MountedText     string
	MountPath       string
	ExpiresAt       time.Time
}

func normalizeInjectClient(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "agyide":
		return "agy"
	case "gptide":
		return "codex"
	default:
		return strings.ToLower(strings.TrimSpace(raw))
	}
}

func (d *Daemon) enqueuePendingInjection(inj pendingInjection) {
	now := d.clock.Now()
	inj.Client = normalizeInjectClient(inj.Client)
	if inj.ExpiresAt.IsZero() {
		inj.ExpiresAt = now.Add(pendingInjectionTTL)
	}
	d.mu.Lock()
	kept := d.pendingInjections[:0]
	for _, cur := range d.pendingInjections {
		if now.Before(cur.ExpiresAt) {
			kept = append(kept, cur)
		}
	}
	kept = append(kept, inj)
	if len(kept) > maxPendingInjects {
		kept = kept[len(kept)-maxPendingInjects:]
	}
	d.pendingInjections = kept
	d.mu.Unlock()
}

func (d *Daemon) consumePendingInjections(client, resumeSessionID string) (adoptedResume string, mounted []string) {
	norm := normalizeInjectClient(client)
	now := d.clock.Now()
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.pendingInjections) == 0 {
		return "", nil
	}
	var rest []pendingInjection
	for _, cur := range d.pendingInjections {
		if !now.Before(cur.ExpiresAt) {
			continue
		}
		clientMatch := cur.Client == "" || cur.Client == norm
		sessMatch := cur.TargetSessionID == "" || resumeSessionID == "" || cur.TargetSessionID == resumeSessionID
		if clientMatch && sessMatch {
			if adoptedResume == "" && cur.ResumeSessionID != "" {
				adoptedResume = cur.ResumeSessionID
			}
			if strings.TrimSpace(cur.MountedText) != "" {
				mounted = append(mounted, strings.TrimSpace(cur.MountedText))
			}
			continue
		}
		rest = append(rest, cur)
	}
	d.pendingInjections = rest
	return adoptedResume, mounted
}

func (d *Daemon) historyPaths() provider.HistoryPaths {
	p := d.cfg.HistoryPaths
	if p.WorkDir == "" {
		p.WorkDir = d.cfg.WorkDir
	}
	if len(p.AllowedRoots) == 0 {
		p.AllowedRoots = d.allowedFSRoots(nil)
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
	targetClient := args.TargetClient
	if strings.TrimSpace(targetClient) == "" {
		targetClient = args.Client
	}
	inj := pendingInjection{
		Client:          targetClient,
		TargetSessionID: args.SessionID,
		MountPath:       res.MountPath,
	}
	if res.Mode == "brief_mount" {
		inj.MountedText = combined
	} else if res.NewSessionID != "" {
		inj.ResumeSessionID = res.NewSessionID
	}
	d.enqueuePendingInjection(inj)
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
