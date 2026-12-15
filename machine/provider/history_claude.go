package provider

import (
	"bufio"
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"strings"

	c "github.com/machine-mesh/mesh/contracts"
)

func encodeClaudeProjectCwd(cwd string) string {
	var b strings.Builder
	b.Grow(len(cwd))
	for i := 0; i < len(cwd); i++ {
		ch := cwd[i]
		if (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') {
			b.WriteByte(ch)
		} else {
			b.WriteByte('-')
		}
	}
	return b.String()
}

func findClaudeFiles(root, cwd string) ([]string, error) {
	if _, err := os.Stat(root); err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, c.Errorf(c.CodeInternal, "stat claude projects: %v", err)
	}
	if strings.TrimSpace(cwd) != "" {
		dir := filepath.Join(root, encodeClaudeProjectCwd(filepath.Clean(cwd)))
		entries, err := os.ReadDir(dir)
		if err == nil {
			var out []string
			for _, e := range entries {
				if !e.IsDir() && strings.HasSuffix(e.Name(), ".jsonl") {
					out = append(out, filepath.Join(dir, e.Name()))
				}
			}
			return out, nil
		}
	}
	var files []string
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if !d.IsDir() && strings.HasSuffix(d.Name(), ".jsonl") {
			files = append(files, path)
		}
		return nil
	})
	if err != nil {
		return nil, c.Errorf(c.CodeInternal, "walk claude projects: %v", err)
	}
	return files, nil
}

func listClaudeHistory(paths HistoryPaths, cwd string, limit int) (HistoryListResult, error) {
	files, err := findClaudeFiles(paths.ClaudeProjectsDir, cwd)
	if err != nil {
		return HistoryListResult{}, err
	}
	sessions := make([]HistorySessionMeta, 0, len(files))
	for _, fpath := range files {
		info, err := os.Stat(fpath)
		if err != nil {
			continue
		}
		sid := strings.TrimSuffix(filepath.Base(fpath), ".jsonl")
		msgs, title, sessCwd := parseClaudeJSONL(fpath)
		sessions = append(sessions, HistorySessionMeta{
			Client:       "claude",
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
	return HistoryListResult{Client: "claude", Sessions: sessions}, nil
}

func parseClaudeJSONL(fpath string) ([]HistoryMessage, string, string) {
	f, err := os.Open(fpath)
	if err != nil {
		return nil, "", ""
	}
	defer f.Close()

	var msgs []HistoryMessage
	var title, cwd string
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 32*1024), 4<<20)
	for sc.Scan() {
		var rec struct {
			Type      string `json:"type"`
			Timestamp string `json:"timestamp"`
			Cwd       string `json:"cwd"`
			Message   struct {
				Role    string          `json:"role"`
				Content json.RawMessage `json:"content"`
			} `json:"message"`
		}
		if json.Unmarshal(sc.Bytes(), &rec) != nil {
			continue
		}
		if cwd == "" && rec.Cwd != "" {
			cwd = rec.Cwd
		}
		role := rec.Message.Role
		if role == "" && (rec.Type == "user" || rec.Type == "assistant") {
			role = rec.Type
		}
		if role != "user" && role != "assistant" {
			continue
		}
		text := extractClaudeContentText(rec.Message.Content)
		if text == "" {
			continue
		}
		if title == "" && role == "user" {
			title = truncateHistoryUTF8(text, 80)
		}
		msgs = append(msgs, HistoryMessage{
			Role:      role,
			Timestamp: rec.Timestamp,
			Text:      text,
		})
	}
	return msgs, title, cwd
}

func extractClaudeContentText(raw json.RawMessage) string {
	var plain string
	if json.Unmarshal(raw, &plain) == nil {
		return strings.TrimSpace(plain)
	}
	var blocks []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if json.Unmarshal(raw, &blocks) == nil {
		var parts []string
		for _, blk := range blocks {
			if blk.Type == "text" && strings.TrimSpace(blk.Text) != "" {
				parts = append(parts, strings.TrimSpace(blk.Text))
			}
		}
		return strings.Join(parts, "\n")
	}
	return ""
}

func locateClaudeSessionFile(paths HistoryPaths, sessionID, cwd string) (string, error) {
	files, err := findClaudeFiles(paths.ClaudeProjectsDir, cwd)
	if err != nil {
		return "", err
	}
	want := sessionID + ".jsonl"
	for _, fpath := range files {
		if filepath.Base(fpath) == want || strings.TrimSuffix(filepath.Base(fpath), ".jsonl") == sessionID {
			return fpath, nil
		}
	}
	return "", c.Errorf(c.CodeNotFound, "claude session %q not found", sessionID)
}

func readClaudeHistory(paths HistoryPaths, sessionID, cwd string, maxBytes int) (HistoryReadResult, error) {
	fpath, err := locateClaudeSessionFile(paths, sessionID, cwd)
	if err != nil {
		return HistoryReadResult{}, err
	}
	msgs, _, _ := parseClaudeJSONL(fpath)
	trimmed, trunc := trimHistoryMessages(msgs, maxBytes)
	return HistoryReadResult{
		Client:    "claude",
		SessionID: sessionID,
		FilePath:  fpath,
		Messages:  trimmed,
		Truncated: trunc,
	}, nil
}

func injectClaudeHistory(paths HistoryPaths, req HistoryInjectRequest) (HistoryInjectResult, error) {
	if req.Mode == "brief_mount" {
		return writeBriefMountResult("claude", paths, req)
	}
	now := paths.Now().UTC()
	nowStr := now.Format("2006-01-02T15:04:05.000Z")

	if req.Mode == "append" {
		if req.SessionID == "" {
			return HistoryInjectResult{}, c.Errorf(c.CodeInvalidArgument, "session_id required for append mode")
		}
		fpath, err := locateClaudeSessionFile(paths, req.SessionID, req.Cwd)
		if err != nil {
			return HistoryInjectResult{}, err
		}
		if err := appendIdleGuard(fpath, now); err != nil {
			return HistoryInjectResult{}, err
		}
		lines := buildClaudeInjectLines(req.SessionID, req.Cwd, nowStr, req.Text)
		f, err := os.OpenFile(fpath, os.O_APPEND|os.O_WRONLY, 0o600)
		if err != nil {
			return HistoryInjectResult{}, c.Errorf(c.CodeInternal, "open claude session: %v", err)
		}
		_, wErr := f.Write(lines)
		cErr := f.Close()
		if wErr != nil || cErr != nil {
			return HistoryInjectResult{}, c.Errorf(c.CodeInternal, "append claude session: %v / %v", wErr, cErr)
		}
		return HistoryInjectResult{
			Client:          "claude",
			SourceSessionID: req.SessionID,
			NewSessionID:    req.SessionID,
			Mode:            "append",
			FilePath:        fpath,
			InjectedBytes:   len(req.Text),
		}, nil
	}

	// Safe default: fork into a new UUID jsonl file.
	newID := newUUIDv4()
	var targetDir string
	var prefix []byte
	if req.SessionID != "" {
		srcPath, err := locateClaudeSessionFile(paths, req.SessionID, req.Cwd)
		if err != nil {
			return HistoryInjectResult{}, err
		}
		targetDir = filepath.Dir(srcPath)
		raw, err := os.ReadFile(srcPath)
		if err != nil {
			return HistoryInjectResult{}, c.Errorf(c.CodeInternal, "read claude source session: %v", err)
		}
		prefix = rewriteClaudeSessionID(raw, req.SessionID, newID)
	} else {
		cwd := req.Cwd
		if cwd == "" {
			cwd = paths.WorkDir
		}
		if cwd == "" {
			cwd = "."
		}
		targetDir = filepath.Join(paths.ClaudeProjectsDir, encodeClaudeProjectCwd(filepath.Clean(cwd)))
	}
	if len(prefix) > 0 && prefix[len(prefix)-1] != '\n' {
		prefix = append(prefix, '\n')
	}
	appended := buildClaudeInjectLines(newID, req.Cwd, nowStr, req.Text)
	outBytes := append(prefix, appended...)
	dstPath := filepath.Join(targetDir, newID+".jsonl")
	if err := writeFileClosedAtomic(dstPath, outBytes, 0o600); err != nil {
		return HistoryInjectResult{}, err
	}
	return HistoryInjectResult{
		Client:          "claude",
		SourceSessionID: req.SessionID,
		NewSessionID:    newID,
		Mode:            "fork",
		FilePath:        dstPath,
		InjectedBytes:   len(req.Text),
	}, nil
}

func rewriteClaudeSessionID(raw []byte, oldID, newID string) []byte {
	if oldID == "" {
		return raw
	}
	return []byte(strings.ReplaceAll(string(raw), oldID, newID))
}

func buildClaudeInjectLines(sessionID, cwd, ts, text string) []byte {
	uLine, _ := json.Marshal(map[string]any{
		"type":      "user",
		"uuid":      newUUIDv4(),
		"sessionId": sessionID,
		"cwd":       cwd,
		"timestamp": ts,
		"message": map[string]any{
			"role":    "user",
			"content": "[Mesh Context Injection]\n" + text,
		},
	})
	aLine, _ := json.Marshal(map[string]any{
		"type":      "assistant",
		"uuid":      newUUIDv4(),
		"sessionId": sessionID,
		"cwd":       cwd,
		"timestamp": ts,
		"message": map[string]any{
			"role":    "assistant",
			"content": "Understood. I have incorporated the injected context.",
		},
	})
	return append(append(uLine, '\n'), append(aLine, '\n')...)
}
