package provider

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
)

type geminiSessionDoc struct {
	SessionID   string             `json:"sessionId"`
	ProjectHash string             `json:"projectHash,omitempty"`
	StartTime   string             `json:"startTime"`
	LastUpdated string             `json:"lastUpdated"`
	Messages    []geminiSessionMsg `json:"messages"`
}

type geminiSessionMsg struct {
	ID        string          `json:"id"`
	Timestamp string          `json:"timestamp"`
	Type      string          `json:"type"` // "user" | "gemini"
	Content   json.RawMessage `json:"content"`
}

func findGeminiSessionFiles(root string) ([]string, error) {
	if _, err := os.Stat(root); err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, c.Errorf(c.CodeInternal, "stat gemini tmp: %v", err)
	}
	var files []string
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if !d.IsDir() && strings.HasPrefix(d.Name(), "session-") && strings.HasSuffix(d.Name(), ".json") &&
			filepath.Base(filepath.Dir(path)) == "chats" {
			files = append(files, path)
		}
		return nil
	})
	if err != nil {
		return nil, c.Errorf(c.CodeInternal, "walk gemini sessions: %v", err)
	}
	return files, nil
}

func parseGeminiFile(fpath string) (geminiSessionDoc, []HistoryMessage, string, error) {
	raw, err := os.ReadFile(fpath)
	if err != nil {
		return geminiSessionDoc{}, nil, "", c.Errorf(c.CodeInternal, "read gemini session: %v", err)
	}
	var doc geminiSessionDoc
	if err := json.Unmarshal(raw, &doc); err != nil {
		return geminiSessionDoc{}, nil, "", c.Errorf(c.CodeInternal, "decode gemini session: %v", err)
	}
	var msgs []HistoryMessage
	var title string
	for _, m := range doc.Messages {
		role := m.Type
		if role == "gemini" {
			role = "assistant"
		}
		if role != "user" && role != "assistant" {
			continue
		}
		txt := extractGeminiText(m.Content)
		if txt == "" {
			continue
		}
		if title == "" && role == "user" {
			title = truncateHistoryUTF8(txt, 80)
		}
		msgs = append(msgs, HistoryMessage{Role: role, Timestamp: m.Timestamp, Text: txt})
	}
	return doc, msgs, title, nil
}

func extractGeminiText(raw json.RawMessage) string {
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return strings.TrimSpace(s)
	}
	var parts []struct {
		Text string `json:"text"`
	}
	if json.Unmarshal(raw, &parts) == nil {
		var out []string
		for _, p := range parts {
			if strings.TrimSpace(p.Text) != "" {
				out = append(out, strings.TrimSpace(p.Text))
			}
		}
		return strings.Join(out, "\n")
	}
	return ""
}

func listGeminiHistory(paths HistoryPaths, limit int) (HistoryListResult, error) {
	files, err := findGeminiSessionFiles(paths.GeminiTmpDir)
	if err != nil {
		return HistoryListResult{}, err
	}
	sessions := make([]HistorySessionMeta, 0, len(files))
	for _, fpath := range files {
		info, statErr := os.Stat(fpath)
		if statErr != nil {
			continue
		}
		doc, msgs, title, parseErr := parseGeminiFile(fpath)
		if parseErr != nil {
			continue
		}
		sid := doc.SessionID
		if sid == "" {
			sid = strings.TrimSuffix(filepath.Base(fpath), ".json")
		}
		updated := info.ModTime().UTC()
		if t, err := time.Parse(time.RFC3339Nano, doc.LastUpdated); err == nil {
			updated = t.UTC()
		}
		sessions = append(sessions, HistorySessionMeta{
			Client:       "gemini",
			SessionID:    sid,
			Title:        title,
			UpdatedAt:    updated,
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
	return HistoryListResult{Client: "gemini", Sessions: sessions}, nil
}

func locateGeminiFile(paths HistoryPaths, sessionID string) (string, geminiSessionDoc, error) {
	sidWant, err := validateHistorySessionID(sessionID)
	if err != nil {
		return "", geminiSessionDoc{}, err
	}
	files, err := findGeminiSessionFiles(paths.GeminiTmpDir)
	if err != nil {
		return "", geminiSessionDoc{}, err
	}
	for _, fpath := range files {
		doc, _, _, err := parseGeminiFile(fpath)
		if err != nil {
			continue
		}
		base := strings.TrimSuffix(filepath.Base(fpath), filepath.Ext(fpath))
		if doc.SessionID == sidWant || base == sidWant {
			return fpath, doc, nil
		}
	}
	return "", geminiSessionDoc{}, c.Errorf(c.CodeNotFound, "gemini session %q not found", sidWant)
}

func readGeminiHistory(paths HistoryPaths, sessionID string, maxBytes int) (HistoryReadResult, error) {
	fpath, doc, err := locateGeminiFile(paths, sessionID)
	if err != nil {
		return HistoryReadResult{}, err
	}
	_, msgs, _, err := parseGeminiFile(fpath)
	if err != nil {
		return HistoryReadResult{}, err
	}
	trimmed, trunc := trimHistoryMessages(msgs, maxBytes)
	sid := doc.SessionID
	if sid == "" {
		sid = sessionID
	}
	return HistoryReadResult{
		Client:    "gemini",
		SessionID: sid,
		FilePath:  fpath,
		Messages:  trimmed,
		Truncated: trunc,
	}, nil
}

func injectGeminiHistory(paths HistoryPaths, req HistoryInjectRequest) (HistoryInjectResult, error) {
	if req.Mode == "brief_mount" {
		return writeBriefMountResult("gemini", paths, req)
	}
	now := paths.Now().UTC()
	ts := now.Format(time.RFC3339)

	if req.Mode == "append" {
		if req.SessionID == "" {
			return HistoryInjectResult{}, c.Errorf(c.CodeInvalidArgument, "session_id required for append mode")
		}
		fpath, doc, err := locateGeminiFile(paths, req.SessionID)
		if err != nil {
			return HistoryInjectResult{}, err
		}
		if err := appendIdleGuard(fpath, now); err != nil {
			return HistoryInjectResult{}, err
		}
		doc.LastUpdated = ts
		doc.Messages = append(doc.Messages, buildGeminiInjectMsgs(ts, req.Text)...)
		outBytes, _ := json.MarshalIndent(doc, "", "  ")
		if err := writeFileClosedAtomic(fpath, outBytes, 0o600); err != nil {
			return HistoryInjectResult{}, err
		}
		return HistoryInjectResult{
			Client:          "gemini",
			SourceSessionID: doc.SessionID,
			NewSessionID:    doc.SessionID,
			Mode:            "append",
			FilePath:        fpath,
			InjectedBytes:   len(req.Text),
		}, nil
	}

	newID := newUUIDv4()
	var doc geminiSessionDoc
	var chatDir string
	if req.SessionID != "" {
		srcPath, srcDoc, err := locateGeminiFile(paths, req.SessionID)
		if err != nil {
			return HistoryInjectResult{}, err
		}
		doc = srcDoc
		chatDir = filepath.Dir(srcPath)
	} else {
		doc = geminiSessionDoc{
			StartTime:   ts,
			ProjectHash: "mesh",
		}
		chatDir = filepath.Join(paths.GeminiTmpDir, "mesh", "chats")
	}
	doc.SessionID = newID
	doc.LastUpdated = ts
	doc.Messages = append(doc.Messages, buildGeminiInjectMsgs(ts, req.Text)...)
	outBytes, _ := json.MarshalIndent(doc, "", "  ")
	dstPath := filepath.Join(chatDir, fmt.Sprintf("session-%s-%s.json", now.Format("2006-01-02T15-04"), newID[:8]))
	if err := writeFileClosedAtomic(dstPath, outBytes, 0o600); err != nil {
		return HistoryInjectResult{}, err
	}
	return HistoryInjectResult{
		Client:          "gemini",
		SourceSessionID: req.SessionID,
		NewSessionID:    newID,
		Mode:            "fork",
		FilePath:        dstPath,
		InjectedBytes:   len(req.Text),
	}, nil
}

func buildGeminiInjectMsgs(ts, text string) []geminiSessionMsg {
	uRaw, _ := json.Marshal("[Mesh Context Injection]\n" + text)
	aRaw, _ := json.Marshal("Understood. I have incorporated the injected context.")
	return []geminiSessionMsg{
		{ID: newUUIDv4(), Timestamp: ts, Type: "user", Content: uRaw},
		{ID: newUUIDv4(), Timestamp: ts, Type: "gemini", Content: aRaw},
	}
}
