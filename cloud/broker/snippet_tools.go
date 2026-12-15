package broker

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	c "github.com/machine-mesh/mesh/contracts"
)

func (s *Server) recordSnippetDenied(ctx context.Context, cc callerCtx, tool string, err error) {
	var tid c.TaskID
	if cc.task != nil {
		tid = cc.task.ID
	}
	s.core.recordAudit(ctx, c.AuditEvent{
		Kind:       c.AuditAuthDenied,
		Actor:      string(cc.caller.ID),
		OnBehalfOf: cc.user.ID,
		Task:       tid,
		Machine:    cc.caller.ID,
		Tool:       tool,
		Allowed:    false,
		Code:       c.CodeOf(err),
		Detail:     truncateString(err.Error(), c.MaxAuditDetail),
	})
}

func (s *Server) execSnippetTool(ctx context.Context, cc callerCtx, tool string, raw json.RawMessage) (*c.ToolResult, error) {
	if !c.CanUseTeamLeadMemory(cc.role) {
		denErr := c.Errorf(c.CodeDenied, "tool %q requires team_lead role (denied for %s)", tool, cc.role)
		s.recordSnippetDenied(ctx, cc, tool, denErr)
		return nil, denErr
	}
	if s.deps.Snippets == nil {
		return nil, c.Errorf(c.CodeUnavailable, "snippet store not configured")
	}

	switch tool {
	case c.ToolSnippetPut:
		var args c.SnippetPutArgs
		if err := json.Unmarshal(raw, &args); err != nil {
			return nil, c.Errorf(c.CodeInvalidArgument, "invalid snippet_put arguments")
		}
		var ttl time.Duration
		if args.TTLMinutes > 0 {
			ttl = time.Duration(args.TTLMinutes) * time.Minute
		}
		snp, err := s.deps.Snippets.Put(ctx, c.SnippetPutRequest{
			UserID:        cc.user.ID,
			Label:         args.Label,
			Title:         args.Title,
			Summary:       args.Summary,
			Content:       args.Content,
			Tags:          args.Tags,
			SourceClient:  args.SourceClient,
			SourceSession: args.SourceSession,
			TTL:           ttl,
		})
		if err != nil {
			return nil, err
		}
		return jsonToolResult(snp)

	case c.ToolSnippetList:
		var args c.SnippetListArgs
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, &args); err != nil {
				return nil, c.Errorf(c.CodeInvalidArgument, "invalid snippet_list arguments")
			}
		}
		items, err := s.deps.Snippets.List(ctx, cc.user.ID, args.Tag, args.Limit)
		if err != nil {
			return nil, err
		}
		return jsonToolResult(map[string]any{"snippets": items})

	case c.ToolSnippetGet:
		var args c.SnippetGetArgs
		if err := json.Unmarshal(raw, &args); err != nil {
			return nil, c.Errorf(c.CodeInvalidArgument, "invalid snippet_get arguments")
		}
		labels := args.Labels
		if args.Label != "" {
			labels = append([]string{args.Label}, labels...)
		}
		if len(labels) == 0 {
			return nil, c.Errorf(c.CodeInvalidArgument, "label or labels required")
		}
		items, err := s.deps.Snippets.GetByLabels(ctx, cc.user.ID, labels)
		if err != nil {
			return nil, err
		}
		if len(items) == 0 && args.Label != "" && len(args.Labels) == 0 {
			return nil, c.Errorf(c.CodeNotFound, "snippet %q not found", args.Label)
		}
		return jsonToolResult(map[string]any{"snippets": items})

	case c.ToolSnippetDelete:
		var args c.SnippetDeleteArgs
		if err := json.Unmarshal(raw, &args); err != nil {
			return nil, c.Errorf(c.CodeInvalidArgument, "invalid snippet_delete arguments")
		}
		if err := s.deps.Snippets.Delete(ctx, cc.user.ID, args.Label); err != nil {
			return nil, err
		}
		return jsonToolResult(map[string]any{"deleted": args.Label})

	default:
		return nil, c.Errorf(c.CodeInvalidArgument, "unsupported snippet tool %q", tool)
	}
}

func (s *Server) prependSnippetsToPrompt(ctx context.Context, cc callerCtx, labels []string, basePrompt string) (string, error) {
	if len(labels) == 0 {
		return basePrompt, nil
	}
	if !c.CanUseTeamLeadMemory(cc.role) {
		denErr := c.Errorf(c.CodeDenied, "snippet_labels requires team_lead role (denied for %s)", cc.role)
		s.recordSnippetDenied(ctx, cc, c.ToolDelegate, denErr)
		return "", denErr
	}
	if s.deps.Snippets == nil {
		return basePrompt, nil
	}
	snips, err := s.deps.Snippets.GetByLabels(ctx, cc.user.ID, labels)
	if err != nil {
		return "", err
	}
	if len(snips) == 0 {
		return basePrompt, nil
	}
	var b strings.Builder
	b.WriteString("## Shared Context Snippets (from Team Lead)\n")
	for _, snp := range snips {
		title := snp.Title
		if title == "" {
			title = snp.Label
		}
		fmt.Fprintf(&b, "\n### [%s] %s\n%s\n", snp.Label, title, snp.Content)
	}
	b.WriteString("\n")
	b.WriteString(basePrompt)
	combined := b.String()
	if len(combined) > c.MaxPromptBytes {
		cut := c.MaxPromptBytes
		for cut > 0 && !utf8.RuneStart(combined[cut]) {
			cut--
		}
		combined = combined[:cut]
	}
	return combined, nil
}
