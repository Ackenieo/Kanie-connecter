package provider_test

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/machine/provider"
)

func TestClientHistoryReadAndSafeForkInjection(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 14, 0, 0, 0, time.UTC)

	tmp := t.TempDir()
	workDir := filepath.Join(tmp, "repo")
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		t.Fatal(err)
	}
	claudeDir := filepath.Join(tmp, "claude")
	codexDir := filepath.Join(tmp, "codex")
	geminiDir := filepath.Join(tmp, "gemini")
	agyDir := filepath.Join(tmp, "agy")

	// Seed Claude session (old mtime -> allows later append test too, fresh mtime for conflict check).
	clProj := filepath.Join(claudeDir, "proj")
	if err := os.MkdirAll(clProj, 0o700); err != nil {
		t.Fatal(err)
	}
	clFile := filepath.Join(clProj, "sess-cl-1.jsonl")
	clLine := `{"type":"user","uuid":"u1","sessionId":"sess-cl-1","cwd":"/repo","timestamp":"2026-12-15T10:00:00Z","message":{"role":"user","content":"plan snake game"}}` + "\n"
	if err := os.WriteFile(clFile, []byte(clLine), 0o600); err != nil {
		t.Fatal(err)
	}

	// Seed Codex rollout file.
	cxDay := filepath.Join(codexDir, "2026", "12", "15")
	if err := os.MkdirAll(cxDay, 0o700); err != nil {
		t.Fatal(err)
	}
	cxFile := filepath.Join(cxDay, "rollout-2026-12-15T10-00-00-cx1.jsonl")
	cxData := `{"timestamp":"2026-12-15T10:00:00Z","type":"session_meta","payload":{"id":"cx-sess-1","timestamp":"2026-12-15T10:00:00Z","cwd":"/repo"}}` + "\n" +
		`{"timestamp":"2026-12-15T10:01:00Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"implement cache"}]}}` + "\n"
	if err := os.WriteFile(cxFile, []byte(cxData), 0o600); err != nil {
		t.Fatal(err)
	}

	// Seed Gemini session JSON.
	gmChats := filepath.Join(geminiDir, "hash1", "chats")
	if err := os.MkdirAll(gmChats, 0o700); err != nil {
		t.Fatal(err)
	}
	gmFile := filepath.Join(gmChats, "session-2026-12-15T10-00-g1.json")
	gmData := `{"sessionId":"gm-sess-1","startTime":"2026-12-15T10:00:00Z","lastUpdated":"2026-12-15T10:05:00Z","messages":[{"id":"m1","timestamp":"2026-12-15T10:00:00Z","type":"user","content":"review api"}]}`
	if err := os.WriteFile(gmFile, []byte(gmData), 0o600); err != nil {
		t.Fatal(err)
	}

	// Seed Agy transcript (read-only).
	agyLogs := filepath.Join(agyDir, "conv-agy-1", ".system_generated", "logs")
	if err := os.MkdirAll(agyLogs, 0o700); err != nil {
		t.Fatal(err)
	}
	agyFile := filepath.Join(agyLogs, "transcript_full.jsonl")
	if err := os.WriteFile(agyFile, []byte(`{"role":"user","text":"design architecture","timestamp":"2026-12-15T10:00:00Z"}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Fake opencode CLI script.
	ocStub := writeOpenCodeStub(t, tmp)

	paths := provider.HistoryPaths{
		ClaudeProjectsDir: claudeDir,
		CodexSessionsDir:  codexDir,
		GeminiTmpDir:      geminiDir,
		AgyBrainDir:       agyDir,
		OpenCodeBin:       ocStub,
		WorkDir:           workDir,
		Now:               func() time.Time { return now },
	}

	// 1. Verify List + Read across all 5 adapters (incl. gptide/agyide aliases).
	for _, cl := range []string{"claude", "gptide", "gemini", "agyide", "opencode"} {
		list, err := provider.ListClientHistory(ctx, paths, cl, "", 10)
		if err != nil || len(list.Sessions) == 0 {
			t.Fatalf("ListClientHistory(%s): err=%v sessions=%+v", cl, err, list)
		}
		rd, err := provider.ReadClientHistory(ctx, paths, cl, list.Sessions[0].SessionID, "", 4096)
		if err != nil || len(rd.Messages) == 0 {
			t.Fatalf("ReadClientHistory(%s): err=%v msgs=%+v", cl, err, rd)
		}
	}

	// 2. Active session append refuses with CodeConflict.
	_, err := provider.InjectClientHistory(ctx, paths, provider.HistoryInjectRequest{
		Client:    "claude",
		SessionID: "sess-cl-1",
		Mode:      "append",
		Text:      "should fail while active",
	})
	if !c.IsCode(err, c.CodeConflict) {
		t.Fatalf("expected CodeConflict for append on active session, got %v", err)
	}

	// 3. Default mode for Claude/Codex/Gemini/OpenCode is non-destructive "fork".
	for _, cl := range []struct {
		client string
		sid    string
	}{
		{"claude", "sess-cl-1"},
		{"codex", "cx-sess-1"},
		{"gemini", "gm-sess-1"},
		{"opencode", "oc-sess-1"},
	} {
		res, err := provider.InjectClientHistory(ctx, paths, provider.HistoryInjectRequest{
			Client:    cl.client,
			SessionID: cl.sid,
			Text:      "shared snippet architecture context",
		})
		if err != nil {
			t.Fatalf("InjectClientHistory(%s): %v", cl.client, err)
		}
		if res.Mode != "fork" || res.NewSessionID == "" || res.NewSessionID == cl.sid {
			t.Fatalf("expected new forked session for %s, got %+v", cl.client, res)
		}
	}

	// 4. AgyIDE defaults to brief_mount and supports cross-client fork without touching .db.
	agyMount, err := provider.InjectClientHistory(ctx, paths, provider.HistoryInjectRequest{
		Client:    "agyide",
		SessionID: "conv-agy-1",
		Text:      "important context",
	})
	if err != nil || agyMount.Mode != "brief_mount" || !strings.HasSuffix(agyMount.MountPath, ".md") {
		t.Fatalf("expected brief_mount for agyide, got err=%v res=%+v", err, agyMount)
	}
	agyCrossFork, err := provider.InjectClientHistory(ctx, paths, provider.HistoryInjectRequest{
		Client:       "agyide",
		SessionID:    "conv-agy-1",
		TargetClient: "codex",
		Text:         "carry agy context into codex",
	})
	if err != nil || agyCrossFork.Mode != "fork" || agyCrossFork.Client != "codex" {
		t.Fatalf("expected cross-client fork into codex, got err=%v res=%+v", err, agyCrossFork)
	}

	// Security regression checks:
	// 1. Agy path traversal session_id=".." must be rejected.
	if _, err := provider.ReadClientHistory(ctx, paths, "agy", "..", "", 0); !c.IsCode(err, c.CodeInvalidArgument) {
		t.Fatalf("expected CodeInvalidArgument for agy session_id=.., got %v", err)
	}
	// 2. brief_mount outside AllowedRoots must be denied.
	outsideDir := t.TempDir()
	restrictedPaths := paths
	restrictedPaths.AllowedRoots = []string{workDir}
	if _, err := provider.InjectClientHistory(ctx, restrictedPaths, provider.HistoryInjectRequest{
		Client: "agy",
		Cwd:    outsideDir,
		Mode:   "brief_mount",
		Text:   "should not write outside allowed roots",
	}); !c.IsCode(err, c.CodeDenied) {
		t.Fatalf("expected CodeDenied for out-of-root brief_mount, got %v", err)
	}
	// 3. OpenCode flag-like session_id starting with '-' must be rejected.
	if _, err := provider.ReadClientHistory(ctx, paths, "opencode", "--help", "", 0); !c.IsCode(err, c.CodeInvalidArgument) {
		t.Fatalf("expected CodeInvalidArgument for leading-dash opencode session_id, got %v", err)
	}
	// 4. Codex/Gemini substring collision ("2026") must NOT match an unrelated session.
	if _, err := provider.ReadClientHistory(ctx, paths, "codex", "2026", "", 0); !c.IsCode(err, c.CodeNotFound) {
		t.Fatalf("expected CodeNotFound for codex substring collision, got %v", err)
	}
	if _, err := provider.ReadClientHistory(ctx, paths, "gemini", "2026", "", 0); !c.IsCode(err, c.CodeNotFound) {
		t.Fatalf("expected CodeNotFound for gemini substring collision, got %v", err)
	}
}

func writeOpenCodeStub(t *testing.T, dir string) string {
	t.Helper()
	if runtime.GOOS == "windows" {
		p := filepath.Join(dir, "opencode-stub.cmd")
		script := "@echo off\r\n" +
			"if \"%1\"==\"session\" (\r\n" +
			"  echo [{\"id\":\"oc-sess-1\",\"title\":\"oc\",\"directory\":\"/repo\"}]\r\n" +
			"  exit /b 0\r\n" +
			")\r\n" +
			"if \"%1\"==\"export\" (\r\n" +
			"  echo {\"info\":{\"id\":\"oc-sess-1\"},\"messages\":[{\"info\":{\"role\":\"user\"},\"parts\":[{\"type\":\"text\",\"text\":\"hello oc\"}]}]}\r\n" +
			"  exit /b 0\r\n" +
			")\r\n" +
			"if \"%1\"==\"import\" (\r\n" +
			"  exit /b 0\r\n" +
			")\r\n" +
			"exit /b 1\r\n"
		if err := os.WriteFile(p, []byte(script), 0o700); err != nil {
			t.Fatal(err)
		}
		return p
	}
	p := filepath.Join(dir, "opencode-stub.sh")
	script := "#!/bin/sh\n" +
		"case \"$1\" in\n" +
		"  session) echo '[{\"id\":\"oc-sess-1\",\"title\":\"oc\",\"directory\":\"/repo\"}]' ;;\n" +
		"  export) echo '{\"info\":{\"id\":\"oc-sess-1\"},\"messages\":[{\"info\":{\"role\":\"user\"},\"parts\":[{\"type\":\"text\",\"text\":\"hello oc\"}]}]}' ;;\n" +
		"  import) exit 0 ;;\n" +
		"  *) exit 1 ;;\n" +
		"esac\n"
	if err := os.WriteFile(p, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return p
}
