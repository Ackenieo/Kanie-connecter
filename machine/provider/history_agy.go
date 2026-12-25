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

// listAgyHistory reads Antigravity transcripts (read-only); never touches encrypted .db files.
func listAgyHistory(paths HistoryPaths, limit int) (HistoryListResult, error) {
	entries, err := os.ReadDir(paths.AgyBrainDir)
	if err != nil {
		if os.IsNotExist(err) {
			return HistoryListResult{Client: "agy"}, nil
		}
		return HistoryListResult{}, c.Errorf(c.CodeInternal, "read agy brain dir: %v", err)
	}
	var sessions []HistorySessionMeta
	for _, e := range entries {
		if !e.IsDir() || strings.HasPrefix(e.Name(), ".") {
			continue
		}
		fpath := agyTranscriptPath(filepath.Join(paths.AgyBrainDir, e.Name()))
		if fpath == "" {
			continue
		}
		info, err := os.Stat(fpath)
		if err != nil {
			continue
		}
		msgs, title := parseAgyTranscript(fpath)
		sessions = append(sessions, HistorySessionMeta{
			Client:       "agy",
			SessionID:    e.Name(),
			Title:        title,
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
	return HistoryListResult{Client: "agy", Sessions: sessions}, nil
}

func agyTranscriptPath(convDir string) string {
	logsDir := filepath.Join(convDir, ".system_generated", "logs")
	full := filepath.Join(logsDir, "transcript_full.jsonl")
	if _, err := os.Stat(full); err == nil {
		return full
	}
	compact := filepath.Join(logsDir, "transcript.jsonl")
	if _, err := os.Stat(compact); err == nil {
		return compact
	}
	return ""
}

func parseAgyTranscript(fpath string) ([]HistoryMessage, string) {
	f, err := os.Open(fpath)
	if err != nil {
		return nil, ""
	}
	defer f.Close()

	var msgs []HistoryMessage
	var title string
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 32*1024), 4<<20)
	for sc.Scan() {
		var row struct {
			Role      string `json:"role"`
			Type      string `json:"type"`
			Sender    string `json:"sender"`
			Text      string `json:"text"`
			Content   string `json:"content"`
			Timestamp string `json:"timestamp"`
		}
		if json.Unmarshal(sc.Bytes(), &row) != nil {
			continue
		}
		role := strings.ToLower(strings.TrimSpace(row.Role))
		if role == "" {
			role = strings.ToLower(strings.TrimSpace(row.Type))
		}
		if role == "" {
			role = strings.ToLower(strings.TrimSpace(row.Sender))
		}
		if role == "model" {
			role = "assistant"
		}
		if role != "user" && role != "assistant" {
			continue
		}
		txt := strings.TrimSpace(row.Text)
		if txt == "" {
			txt = strings.TrimSpace(row.Content)
		}
		if txt == "" {
			continue
		}
		if title == "" && role == "user" {
			title = truncateHistoryUTF8(txt, 80)
		}
		msgs = append(msgs, HistoryMessage{Role: role, Timestamp: row.Timestamp, Text: txt})
	}
	return msgs, title
}

func readAgyHistory(paths HistoryPaths, sessionID string, maxBytes int) (HistoryReadResult, error) {
	sid, err := validateHistorySessionID(sessionID)
	if err != nil {
		return HistoryReadResult{}, err
	}
	convDir := filepath.Join(paths.AgyBrainDir, sid)
	if !isHistoryPathWithinRoots(convDir, []string{paths.AgyBrainDir}) {
		return HistoryReadResult{}, c.Errorf(c.CodeDenied, "agy session path outside brain dir")
	}
	fpath := agyTranscriptPath(convDir)
	if fpath == "" {
		return HistoryReadResult{}, c.Errorf(c.CodeNotFound, "agy session %q transcript not found", sid)
	}
	msgs, _ := parseAgyTranscript(fpath)
	trimmed, trunc := trimHistoryMessages(msgs, maxBytes)
	return HistoryReadResult{
		Client:    "agy",
		SessionID: sid,
		FilePath:  fpath,
		Messages:  trimmed,
		Truncated: trunc,
	}, nil
}

// injectAgyHistory never writes encrypted Antigravity .db files; it writes a brief_mount file
// or cross-client forks when TargetClient is another coding CLI.
func injectAgyHistory(paths HistoryPaths, req HistoryInjectRequest) (HistoryInjectResult, error) {
	if req.Mode == "append" {
		return HistoryInjectResult{}, c.Errorf(c.CodeInvalidArgument, "agy/agyide sessions are read-only; use brief_mount or fork to a CLI target_client")
	}
	return writeBriefMountResult("agy", paths, req)
}

func writeBriefMountResult(client string, paths HistoryPaths, req HistoryInjectRequest) (HistoryInjectResult, error) {
	workDir := strings.TrimSpace(req.Cwd)
	if workDir == "" {
		workDir = strings.TrimSpace(paths.WorkDir)
	}
	if workDir == "" {
		return HistoryInjectResult{}, c.Errorf(c.CodeInvalidArgument, "cwd or workdir required for brief_mount")
	}
	if len(paths.AllowedRoots) > 0 && !isHistoryPathWithinRoots(workDir, paths.AllowedRoots) {
		return HistoryInjectResult{}, c.Errorf(c.CodeDenied, "brief_mount cwd %q is outside allowed workspace roots", workDir)
	}
	mountID := newShortHex(6)
	dstPath := filepath.Join(workDir, ".mesh-memory", fmt.Sprintf("injected-%s.md", mountID))
	md := fmt.Sprintf("# Mesh Mounted Memory Context\n\nGeneratedAt: %s\nSourceClient: %s\n\n%s\n",
		paths.Now().UTC().Format("2006-01-02T15:04:05Z"), client, req.Text)
	if err := writeFileClosedAtomic(dstPath, []byte(md), 0o600); err != nil {
		return HistoryInjectResult{}, err
	}
	return HistoryInjectResult{
		Client:          client,
		TargetClient:    req.TargetClient,
		SourceSessionID: req.SessionID,
		Mode:            "brief_mount",
		MountPath:       dstPath,
		FilePath:        dstPath,
		InjectedBytes:   len(req.Text),
	}, nil
}
