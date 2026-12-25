package provider

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	c "github.com/machine-mesh/mesh/contracts"
)

func findCodexRollouts(root string) ([]string, error) {
	if _, err := os.Stat(root); err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, c.Errorf(c.CodeInternal, "stat codex sessions: %v", err)
	}
	var files []string
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if !d.IsDir() && strings.HasPrefix(d.Name(), "rollout-") && strings.HasSuffix(d.Name(), ".jsonl") {
			files = append(files, path)
		}
		return nil
	})
	if err != nil {
		return nil, c.Errorf(c.CodeInternal, "walk codex sessions: %v", err)
	}
	return files, nil
}

func listCodexHistory(paths HistoryPaths, cwd string, limit int) (HistoryListResult, error) {
	files, err := findCodexRollouts(paths.CodexSessionsDir)
	if err != nil {
		return HistoryListResult{}, err
	}
	var sessions []HistorySessionMeta
	for _, fpath := range files {
		info, err := os.Stat(fpath)
		if err != nil {
			continue
		}
		sid, sessCwd, msgs, title := parseCodexRollout(fpath)
		if cwd != "" && sessCwd != "" && filepath.Clean(sessCwd) != filepath.Clean(cwd) {
			continue
		}
		sessions = append(sessions, HistorySessionMeta{
			Client:       "codex",
			SessionID:    sid,
			Title:        title,
			Cwd:          sessCwd,
			UpdatedAt:    info.ModTime().UTC(),
			MessageCount: len(msgs),
			FilePath:     fpath,
		})
	}
	sort.Slice(sessions, func(i, j int) bool {
		return sessions[i].UpdatedAt.After(sessions[j].UpdatedAt)
	})
	if len(sessions) > limit {
		sessions = sessions[:limit]
	}
	return HistoryListResult{Client: "codex", Sessions: sessions}, nil
}

func parseCodexRollout(fpath string) (sid, cwd string, msgs []HistoryMessage, title string) {
	sid = strings.TrimSuffix(strings.TrimPrefix(filepath.Base(fpath), "rollout-"), ".jsonl")
	f, err := os.Open(fpath)
	if err != nil {
		return sid, "", nil, ""
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 32*1024), 4<<20)
	for sc.Scan() {
		var item struct {
			Type      string          `json:"type"`
			Timestamp string          `json:"timestamp"`
			Payload   json.RawMessage `json:"payload"`
		}
		if json.Unmarshal(sc.Bytes(), &item) != nil {
			continue
		}
		switch item.Type {
		case "session_meta":
			var meta struct {
				ID  string `json:"id"`
				Cwd string `json:"cwd"`
			}
			if json.Unmarshal(item.Payload, &meta) == nil {
				if meta.ID != "" {
					sid = meta.ID
				}
				if meta.Cwd != "" {
					cwd = meta.Cwd
				}
			}
		case "response_item":
			var rp struct {
				Type    string `json:"type"`
				Role    string `json:"role"`
				Content []struct {
					Type string `json:"type"`
					Text string `json:"text"`
				} `json:"content"`
			}
			if json.Unmarshal(item.Payload, &rp) != nil || rp.Type != "message" {
				continue
			}
			if rp.Role != "user" && rp.Role != "assistant" {
				continue
			}
			var parts []string
			for _, part := range rp.Content {
				if strings.TrimSpace(part.Text) != "" {
					parts = append(parts, strings.TrimSpace(part.Text))
				}
			}
			text := strings.Join(parts, "\n")
			if text == "" {
				continue
			}
			if title == "" && rp.Role == "user" {
				title = truncateHistoryUTF8(text, 80)
			}
			msgs = append(msgs, HistoryMessage{Role: rp.Role, Timestamp: item.Timestamp, Text: text})
		case "event_msg":
			var ev struct {
				Type    string `json:"type"`
				Message string `json:"message"`
			}
			if json.Unmarshal(item.Payload, &ev) != nil || strings.TrimSpace(ev.Message) == "" {
				continue
			}
			role := ""
			if ev.Type == "user_message" {
				role = "user"
			} else if ev.Type == "agent_message" {
				role = "assistant"
			}
			if role == "" {
				continue
			}
			if title == "" && role == "user" {
				title = truncateHistoryUTF8(ev.Message, 80)
			}
			msgs = append(msgs, HistoryMessage{Role: role, Timestamp: item.Timestamp, Text: ev.Message})
		}
	}
	return sid, cwd, msgs, title
}

func locateCodexRollout(paths HistoryPaths, sessionID string) (string, string, string, error) {
	sidWant, err := validateHistorySessionID(sessionID)
	if err != nil {
		return "", "", "", err
	}
	files, err := findCodexRollouts(paths.CodexSessionsDir)
	if err != nil {
		return "", "", "", err
	}
	for _, fpath := range files {
		sid, cwd, _, _ := parseCodexRollout(fpath)
		base := strings.TrimSuffix(filepath.Base(fpath), filepath.Ext(fpath))
		if sid == sidWant || base == sidWant {
			return fpath, sid, cwd, nil
		}
	}
	return "", "", "", c.Errorf(c.CodeNotFound, "codex session %q not found", sidWant)
}

func readCodexHistory(paths HistoryPaths, sessionID string, maxBytes int) (HistoryReadResult, error) {
	fpath, sid, _, err := locateCodexRollout(paths, sessionID)
	if err != nil {
		return HistoryReadResult{}, err
	}
	_, _, msgs, _ := parseCodexRollout(fpath)
	trimmed, trunc := trimHistoryMessages(msgs, maxBytes)
	return HistoryReadResult{
		Client:    "codex",
		SessionID: sid,
		FilePath:  fpath,
		Messages:  trimmed,
		Truncated: trunc,
	}, nil
}

func injectCodexHistory(paths HistoryPaths, req HistoryInjectRequest) (HistoryInjectResult, error) {
	if req.Mode == "brief_mount" {
		return writeBriefMountResult("codex", paths, req)
	}
	now := paths.Now().UTC()
	ts := now.Format("2006-01-02T15:04:05.000Z")

	if req.Mode == "append" {
		if req.SessionID == "" {
			return HistoryInjectResult{}, c.Errorf(c.CodeInvalidArgument, "session_id required for append mode")
		}
		fpath, sid, _, err := locateCodexRollout(paths, req.SessionID)
		if err != nil {
			return HistoryInjectResult{}, err
		}
		if err := appendIdleGuard(fpath, now); err != nil {
			return HistoryInjectResult{}, err
		}
		lines := buildCodexInjectLines(ts, req.Text)
		f, err := os.OpenFile(fpath, os.O_APPEND|os.O_WRONLY, 0o600)
		if err != nil {
			return HistoryInjectResult{}, c.Errorf(c.CodeInternal, "open codex rollout: %v", err)
		}
		_, wErr := f.Write(lines)
		cErr := f.Close()
		if wErr != nil || cErr != nil {
			return HistoryInjectResult{}, c.Errorf(c.CodeInternal, "append codex rollout: %v / %v", wErr, cErr)
		}
		return HistoryInjectResult{
			Client:          "codex",
			SourceSessionID: sid,
			NewSessionID:    sid,
			Mode:            "append",
			FilePath:        fpath,
			InjectedBytes:   len(req.Text),
		}, nil
	}

	newID := newUUIDv4()
	cwd := req.Cwd
	if cwd == "" {
		cwd = paths.WorkDir
	}
	var body []byte
	if req.SessionID != "" {
		srcPath, _, srcCwd, err := locateCodexRollout(paths, req.SessionID)
		if err != nil {
			return HistoryInjectResult{}, err
		}
		if cwd == "" {
			cwd = srcCwd
		}
		raw, err := os.ReadFile(srcPath)
		if err != nil {
			return HistoryInjectResult{}, c.Errorf(c.CodeInternal, "read codex rollout: %v", err)
		}
		body = rewriteCodexRolloutMeta(raw, newID, cwd, ts)
	} else {
		meta, _ := json.Marshal(map[string]any{
			"timestamp": ts,
			"type":      "session_meta",
			"payload": map[string]any{
				"id":        newID,
				"timestamp": ts,
				"cwd":       cwd,
			},
		})
		body = append(meta, '\n')
	}
	if len(body) > 0 && body[len(body)-1] != '\n' {
		body = append(body, '\n')
	}
	body = append(body, buildCodexInjectLines(ts, req.Text)...)
	dayDir := filepath.Join(paths.CodexSessionsDir, now.Format("2006"), now.Format("01"), now.Format("02"))
	dstName := fmt.Sprintf("rollout-%s-%s.jsonl", now.Format("2006-01-02T15-04-05"), newID)
	dstPath := filepath.Join(dayDir, dstName)
	if err := writeFileClosedAtomic(dstPath, body, 0o600); err != nil {
		return HistoryInjectResult{}, err
	}
	return HistoryInjectResult{
		Client:          "codex",
		SourceSessionID: req.SessionID,
		NewSessionID:    newID,
		Mode:            "fork",
		FilePath:        dstPath,
		InjectedBytes:   len(req.Text),
	}, nil
}

func rewriteCodexRolloutMeta(raw []byte, newID, cwd, ts string) []byte {
	lines := strings.Split(strings.TrimRight(string(raw), "\r\n"), "\n")
	if len(lines) == 0 {
		return nil
	}
	var first map[string]any
	if json.Unmarshal([]byte(lines[0]), &first) == nil && first["type"] == "session_meta" {
		if payload, ok := first["payload"].(map[string]any); ok {
			payload["id"] = newID
			payload["timestamp"] = ts
			if cwd != "" {
				payload["cwd"] = cwd
			}
			if updated, err := json.Marshal(first); err == nil {
				lines[0] = string(updated)
			}
		}
	}
	return []byte(strings.Join(lines, "\n") + "\n")
}

func buildCodexInjectLines(ts, text string) []byte {
	uLine, _ := json.Marshal(map[string]any{
		"timestamp": ts,
		"type":      "response_item",
		"payload": map[string]any{
			"type": "message",
			"role": "user",
			"content": []map[string]string{
				{"type": "input_text", "text": "[Mesh Context Injection]\n" + text},
			},
		},
	})
	aLine, _ := json.Marshal(map[string]any{
		"timestamp": ts,
		"type":      "response_item",
		"payload": map[string]any{
			"type": "message",
			"role": "assistant",
			"content": []map[string]string{
				{"type": "output_text", "text": "Understood. I have incorporated the injected context."},
			},
		},
	})
	return append(append(uLine, '\n'), append(aLine, '\n')...)
}
