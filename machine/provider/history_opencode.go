package provider

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	c "github.com/machine-mesh/mesh/contracts"
)

func resolveOpenCodeBinary(paths HistoryPaths) (string, error) {
	bin := strings.TrimSpace(paths.OpenCodeBin)
	if bin == "" {
		bin = "opencode"
	}
	if filepath.IsAbs(bin) || strings.ContainsRune(bin, filepath.Separator) {
		if _, err := os.Stat(bin); err != nil {
			return "", c.Errorf(c.CodeUnavailable, "opencode binary unavailable: %v", err)
		}
		return bin, nil
	}
	found, err := exec.LookPath(bin)
	if err != nil {
		return "", c.Errorf(c.CodeUnavailable, "opencode CLI not found in PATH")
	}
	return found, nil
}

func listOpenCodeHistory(ctx context.Context, paths HistoryPaths, limit int) (HistoryListResult, error) {
	bin, err := resolveOpenCodeBinary(paths)
	if err != nil {
		return HistoryListResult{}, err
	}
	out, err := exec.CommandContext(ctx, bin, "session", "list", "--format", "json").Output()
	if err != nil {
		return HistoryListResult{}, c.Errorf(c.CodeInternal, "opencode session list: %v", err)
	}
	var raw []struct {
		ID        string `json:"id"`
		Title     string `json:"title"`
		Directory string `json:"directory"`
	}
	if err := json.Unmarshal(out, &raw); err != nil {
		return HistoryListResult{}, c.Errorf(c.CodeInternal, "decode opencode session list: %v", err)
	}
	sessions := make([]HistorySessionMeta, 0, len(raw))
	for _, r := range raw {
		sessions = append(sessions, HistorySessionMeta{
			Client:    "opencode",
			SessionID: r.ID,
			Title:     r.Title,
			Cwd:       r.Directory,
		})
	}
	if len(sessions) > limit {
		sessions = sessions[:limit]
	}
	return HistoryListResult{Client: "opencode", Sessions: sessions}, nil
}

type openCodeExport struct {
	Info     map[string]any   `json:"info"`
	Messages []map[string]any `json:"messages"`
}

func readOpenCodeHistory(ctx context.Context, paths HistoryPaths, sessionID string, maxBytes int) (HistoryReadResult, error) {
	sid, err := validateHistorySessionID(sessionID)
	if err != nil {
		return HistoryReadResult{}, err
	}
	bin, err := resolveOpenCodeBinary(paths)
	if err != nil {
		return HistoryReadResult{}, err
	}
	out, err := exec.CommandContext(ctx, bin, "export", sid).Output()
	if err != nil {
		return HistoryReadResult{}, c.Errorf(c.CodeNotFound, "opencode export %q: %v", sid, err)
	}
	var exp openCodeExport
	if err := json.Unmarshal(out, &exp); err != nil {
		return HistoryReadResult{}, c.Errorf(c.CodeInternal, "decode opencode export: %v", err)
	}
	var msgs []HistoryMessage
	for _, m := range exp.Messages {
		info, _ := m["info"].(map[string]any)
		role, _ := info["role"].(string)
		if role == "" {
			role, _ = m["role"].(string)
		}
		if role != "user" && role != "assistant" {
			continue
		}
		text := extractOpenCodePartsText(m["parts"])
		if text == "" {
			text, _ = m["content"].(string)
		}
		if strings.TrimSpace(text) == "" {
			continue
		}
		msgs = append(msgs, HistoryMessage{Role: role, Text: strings.TrimSpace(text)})
	}
	trimmed, trunc := trimHistoryMessages(msgs, maxBytes)
	return HistoryReadResult{
		Client:    "opencode",
		SessionID: sessionID,
		Messages:  trimmed,
		Truncated: trunc,
	}, nil
}

func extractOpenCodePartsText(v any) string {
	arr, ok := v.([]any)
	if !ok {
		return ""
	}
	var parts []string
	for _, item := range arr {
		mp, ok := item.(map[string]any)
		if !ok {
			continue
		}
		if t, _ := mp["type"].(string); t == "text" {
			if txt, _ := mp["text"].(string); strings.TrimSpace(txt) != "" {
				parts = append(parts, strings.TrimSpace(txt))
			}
		}
	}
	return strings.Join(parts, "\n")
}

func injectOpenCodeHistory(ctx context.Context, paths HistoryPaths, req HistoryInjectRequest) (HistoryInjectResult, error) {
	if req.Mode == "brief_mount" {
		return writeBriefMountResult("opencode", paths, req)
	}
	if req.Mode == "append" {
		return HistoryInjectResult{}, c.Errorf(c.CodeInvalidArgument, "opencode only supports fork or brief_mount mode")
	}
	bin, err := resolveOpenCodeBinary(paths)
	if err != nil {
		return HistoryInjectResult{}, err
	}
	var exp openCodeExport
	if req.SessionID != "" {
		sid, vErr := validateHistorySessionID(req.SessionID)
		if vErr != nil {
			return HistoryInjectResult{}, vErr
		}
		out, err := exec.CommandContext(ctx, bin, "export", sid).Output()
		if err != nil {
			return HistoryInjectResult{}, c.Errorf(c.CodeNotFound, "opencode export %q: %v", sid, err)
		}
		if err := json.Unmarshal(out, &exp); err != nil {
			return HistoryInjectResult{}, c.Errorf(c.CodeInternal, "decode opencode export: %v", err)
		}
	}
	newID := "ses_" + newShortHex(8)
	if exp.Info == nil {
		exp.Info = map[string]any{}
	}
	exp.Info["id"] = newID
	// Preserve the source session title when forking; leave unset for fresh sessions
	// so OpenCode assigns its own native title.
	exp.Messages = append(exp.Messages,
		map[string]any{
			"info":  map[string]any{"id": "msg_" + newShortHex(6), "role": "user"},
			"parts": []map[string]any{{"type": "text", "text": "[Mesh Context Injection]\n" + req.Text}},
		},
		map[string]any{
			"info":  map[string]any{"id": "msg_" + newShortHex(6), "role": "assistant"},
			"parts": []map[string]any{{"type": "text", "text": "Understood. I have incorporated the injected context."}},
		},
	)

	data, err := json.MarshalIndent(exp, "", "  ")
	if err != nil {
		return HistoryInjectResult{}, c.Errorf(c.CodeInternal, "marshal opencode export: %v", err)
	}
	tmp, err := os.CreateTemp("", "mesh-opencode-*.json")
	if err != nil {
		return HistoryInjectResult{}, c.Errorf(c.CodeInternal, "create temp import file: %v", err)
	}
	tmpPath := tmp.Name()
	_, wErr := tmp.Write(data)
	cErr := tmp.Close()
	defer os.Remove(tmpPath) //nolint:errcheck // temp cleanup after closed file
	if wErr != nil || cErr != nil {
		return HistoryInjectResult{}, c.Errorf(c.CodeInternal, "write temp import file: %v / %v", wErr, cErr)
	}

	if out, err := exec.CommandContext(ctx, bin, "import", tmpPath).CombinedOutput(); err != nil {
		return HistoryInjectResult{}, c.Errorf(c.CodeInternal, "opencode import failed: %v (%s)", err, strings.TrimSpace(string(out)))
	}
	return HistoryInjectResult{
		Client:          "opencode",
		SourceSessionID: req.SessionID,
		NewSessionID:    newID,
		Mode:            "fork",
		InjectedBytes:   len(req.Text),
	}, nil
}
