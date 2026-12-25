package provider

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"
	"unicode/utf8"

	c "github.com/machine-mesh/mesh/contracts"
)

const (
	defaultHistoryReadMaxBytes = 48 << 10
	maxHistoryReadBytes        = 64 << 10
	historyIdleThreshold       = 15 * time.Second
)

// HistoryPaths configures root directories/binaries for local client history adapters.
type HistoryPaths struct {
	ClaudeProjectsDir string
	CodexSessionsDir  string
	GeminiTmpDir      string
	AgyBrainDir       string
	OpenCodeBin       string
	WorkDir           string
	AllowedRoots      []string
	Now               func() time.Time
}

func validateHistorySessionID(id string) (string, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return "", c.Errorf(c.CodeInvalidArgument, "session_id is required")
	}
	if strings.HasPrefix(id, "-") || id == "." || id == ".." || strings.Contains(id, "..") ||
		strings.ContainsAny(id, `/\`) {
		return "", c.Errorf(c.CodeInvalidArgument, "invalid session_id %q", id)
	}
	for _, r := range id {
		if r < 0x20 || r == 0x7f {
			return "", c.Errorf(c.CodeInvalidArgument, "invalid control char in session_id")
		}
	}
	return id, nil
}

func isHistoryPathWithinRoots(target string, roots []string) bool {
	absTarget, err := filepath.Abs(target)
	if err != nil {
		return false
	}
	if eval, eErr := filepath.EvalSymlinks(absTarget); eErr == nil {
		absTarget = eval
	}
	absTarget = filepath.Clean(absTarget)
	for _, root := range roots {
		if strings.TrimSpace(root) == "" {
			continue
		}
		absRoot, err := filepath.Abs(root)
		if err != nil {
			continue
		}
		if eval, eErr := filepath.EvalSymlinks(absRoot); eErr == nil {
			absRoot = eval
		}
		absRoot = filepath.Clean(absRoot)
		t, r := absTarget, absRoot
		if runtime.GOOS == "windows" {
			t = strings.ToLower(t)
			r = strings.ToLower(r)
		}
		rel, rErr := filepath.Rel(r, t)
		if rErr == nil && (rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)))) {
			return true
		}
	}
	return false
}

// HistorySessionMeta summarizes one discovered local coding client session.
type HistorySessionMeta struct {
	Client       string    `json:"client"`
	SessionID    string    `json:"session_id"`
	Title        string    `json:"title,omitempty"`
	Cwd          string    `json:"cwd,omitempty"`
	UpdatedAt    time.Time `json:"updated_at"`
	MessageCount int       `json:"message_count,omitempty"`
	FilePath     string    `json:"file_path,omitempty"`
}

// HistoryMessage is a normalized conversational turn extracted from client history.
type HistoryMessage struct {
	Role      string `json:"role"`
	Timestamp string `json:"timestamp,omitempty"`
	Text      string `json:"text"`
}

// HistoryListResult is returned by ListClientHistory.
type HistoryListResult struct {
	Client   string               `json:"client"`
	Sessions []HistorySessionMeta `json:"sessions"`
}

// HistoryReadResult is returned by ReadClientHistory.
type HistoryReadResult struct {
	Client    string           `json:"client"`
	SessionID string           `json:"session_id"`
	FilePath  string           `json:"file_path,omitempty"`
	Messages  []HistoryMessage `json:"messages"`
	Truncated bool             `json:"truncated"`
}

// HistoryInjectRequest describes a safe session history injection request.
type HistoryInjectRequest struct {
	Client       string `json:"client"`
	SessionID    string `json:"session_id,omitempty"`
	Cwd          string `json:"cwd,omitempty"`
	Mode         string `json:"mode,omitempty"` // "fork" (default) | "append" | "brief_mount"
	TargetClient string `json:"target_client,omitempty"`
	Text         string `json:"text"`
}

// HistoryInjectResult describes the outcome of InjectClientHistory.
type HistoryInjectResult struct {
	Client          string `json:"client"`
	TargetClient    string `json:"target_client,omitempty"`
	SourceSessionID string `json:"source_session_id,omitempty"`
	NewSessionID    string `json:"new_session_id,omitempty"`
	Mode            string `json:"mode"`
	MountPath       string `json:"mount_path,omitempty"`
	FilePath        string `json:"file_path,omitempty"`
	InjectedBytes   int    `json:"injected_bytes"`
}

func (p HistoryPaths) resolved() HistoryPaths {
	home, _ := os.UserHomeDir()
	if p.ClaudeProjectsDir == "" && home != "" {
		p.ClaudeProjectsDir = filepath.Join(home, ".claude", "projects")
	}
	if p.CodexSessionsDir == "" && home != "" {
		p.CodexSessionsDir = filepath.Join(home, ".codex", "sessions")
	}
	if p.GeminiTmpDir == "" && home != "" {
		p.GeminiTmpDir = filepath.Join(home, ".gemini", "tmp")
	}
	if p.AgyBrainDir == "" && home != "" {
		p.AgyBrainDir = filepath.Join(home, ".gemini", "antigravity", "brain")
	}
	if p.OpenCodeBin == "" {
		p.OpenCodeBin = "opencode"
	}
	if p.Now == nil {
		p.Now = func() time.Time { return time.Now().UTC() }
	}
	return p
}

func normalizeHistoryClient(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "gptide":
		return "codex"
	case "agyide":
		return "agy"
	default:
		return strings.ToLower(strings.TrimSpace(raw))
	}
}

// ListClientHistory lists recent sessions for client (or all supported clients when empty).
func ListClientHistory(ctx context.Context, paths HistoryPaths, client, cwd string, limit int) (HistoryListResult, error) {
	paths = paths.resolved()
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	norm := normalizeHistoryClient(client)
	if norm == "" {
		var all []HistorySessionMeta
		for _, cl := range []string{"claude", "codex", "gemini", "agy", "opencode"} {
			res, err := ListClientHistory(ctx, paths, cl, cwd, limit)
			if err == nil {
				all = append(all, res.Sessions...)
			}
		}
		if len(all) > limit {
			all = all[:limit]
		}
		return HistoryListResult{Client: "all", Sessions: all}, nil
	}
	switch norm {
	case "claude":
		return listClaudeHistory(paths, cwd, limit)
	case "codex":
		return listCodexHistory(paths, cwd, limit)
	case "gemini":
		return listGeminiHistory(paths, limit)
	case "agy":
		return listAgyHistory(paths, limit)
	case "opencode":
		return listOpenCodeHistory(ctx, paths, limit)
	default:
		return HistoryListResult{}, c.Errorf(c.CodeInvalidArgument, "unsupported history client %q", client)
	}
}

// ReadClientHistory reads sanitized conversation turns from a client session.
func ReadClientHistory(ctx context.Context, paths HistoryPaths, client, sessionID, cwd string, maxBytes int) (HistoryReadResult, error) {
	paths = paths.resolved()
	if strings.TrimSpace(sessionID) == "" {
		return HistoryReadResult{}, c.Errorf(c.CodeInvalidArgument, "session_id required")
	}
	if maxBytes <= 0 {
		maxBytes = defaultHistoryReadMaxBytes
	}
	if maxBytes > maxHistoryReadBytes {
		maxBytes = maxHistoryReadBytes
	}
	switch normalizeHistoryClient(client) {
	case "claude":
		return readClaudeHistory(paths, sessionID, cwd, maxBytes)
	case "codex":
		return readCodexHistory(paths, sessionID, maxBytes)
	case "gemini":
		return readGeminiHistory(paths, sessionID, maxBytes)
	case "agy":
		return readAgyHistory(paths, sessionID, maxBytes)
	case "opencode":
		return readOpenCodeHistory(ctx, paths, sessionID, maxBytes)
	default:
		return HistoryReadResult{}, c.Errorf(c.CodeInvalidArgument, "unsupported history client %q", client)
	}
}

// InjectClientHistory safely injects context into a client session, defaulting to non-destructive fork mode.
func InjectClientHistory(ctx context.Context, paths HistoryPaths, req HistoryInjectRequest) (HistoryInjectResult, error) {
	paths = paths.resolved()
	text := strings.TrimSpace(req.Text)
	if text == "" {
		return HistoryInjectResult{}, c.Errorf(c.CodeInvalidArgument, "injection text required")
	}
	mode := strings.ToLower(strings.TrimSpace(req.Mode))
	if mode == "" {
		mode = "fork"
	}
	switch mode {
	case "fork", "append", "brief_mount":
	default:
		return HistoryInjectResult{}, c.Errorf(c.CodeInvalidArgument, "unsupported inject mode %q", req.Mode)
	}

	normClient := normalizeHistoryClient(req.Client)
	if normTarget := normalizeHistoryClient(req.TargetClient); normTarget != "" && normTarget != normClient {
		if normTarget != "agy" {
			// Cross-client carry: seed a fresh forked session in target_client without mutating source.
			res, err := InjectClientHistory(ctx, paths, HistoryInjectRequest{
				Client:    normTarget,
				SessionID: "",
				Cwd:       req.Cwd,
				Mode:      "fork",
				Text:      text,
			})
			if err != nil {
				return HistoryInjectResult{}, err
			}
			res.TargetClient = req.TargetClient
			res.SourceSessionID = req.SessionID
			return res, nil
		}
	}

	req.Mode = mode
	req.Text = text
	switch normClient {
	case "claude":
		return injectClaudeHistory(paths, req)
	case "codex":
		return injectCodexHistory(paths, req)
	case "gemini":
		return injectGeminiHistory(paths, req)
	case "opencode":
		return injectOpenCodeHistory(ctx, paths, req)
	case "agy":
		return injectAgyHistory(paths, req)
	default:
		return HistoryInjectResult{}, c.Errorf(c.CodeInvalidArgument, "unsupported history client %q", req.Client)
	}
}

func newUUIDv4() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func newShortHex(nBytes int) string {
	b := make([]byte, nBytes)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func trimHistoryMessages(msgs []HistoryMessage, maxBytes int) ([]HistoryMessage, bool) {
	if maxBytes <= 0 {
		return msgs, false
	}
	total := 0
	for _, m := range msgs {
		total += len(m.Text) + len(m.Role) + 16
	}
	if total <= maxBytes {
		return msgs, false
	}
	// Keep the most recent turns within budget.
	kept := make([]HistoryMessage, 0, len(msgs))
	used := 0
	for i := len(msgs) - 1; i >= 0; i-- {
		m := msgs[i]
		cost := len(m.Text) + len(m.Role) + 16
		if used+cost > maxBytes {
			if len(kept) == 0 {
				m.Text = truncateHistoryUTF8(m.Text, maxBytes-32)
				kept = append(kept, m)
			}
			break
		}
		used += cost
		kept = append(kept, m)
	}
	for i, j := 0, len(kept)-1; i < j; i, j = i+1, j-1 {
		kept[i], kept[j] = kept[j], kept[i]
	}
	return kept, true
}

func truncateHistoryUTF8(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

func writeFileClosedAtomic(dst string, data []byte, perm os.FileMode) error {
	if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
		return c.Errorf(c.CodeInternal, "mkdir %s: %v", filepath.Dir(dst), err)
	}
	f, err := os.CreateTemp(filepath.Dir(dst), ".mesh-hist-*.tmp")
	if err != nil {
		return c.Errorf(c.CodeInternal, "create temp history file: %v", err)
	}
	tmp := f.Name()
	_, wErr := f.Write(data)
	cErr := f.Close()
	if wErr != nil {
		_ = os.Remove(tmp)
		return c.Errorf(c.CodeInternal, "write history file: %v", wErr)
	}
	if cErr != nil {
		_ = os.Remove(tmp)
		return c.Errorf(c.CodeInternal, "close temp history file: %v", cErr)
	}
	_ = os.Chmod(tmp, perm)
	if err := os.Rename(tmp, dst); err != nil {
		_ = os.Remove(tmp)
		return c.Errorf(c.CodeInternal, "rename history file: %v", err)
	}
	return nil
}

func appendIdleGuard(path string, now time.Time) error {
	info, err := os.Stat(path)
	if err != nil {
		return c.Errorf(c.CodeNotFound, "session file not found: %v", err)
	}
	if now.Sub(info.ModTime().UTC()) < historyIdleThreshold {
		return c.Errorf(c.CodeConflict, "session appears active (modified <%s ago); use fork mode", historyIdleThreshold)
	}
	return nil
}
