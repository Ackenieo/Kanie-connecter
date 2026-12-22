package provider

import (
	"slices"
	"strings"
	"testing"
)

func TestSessionInitParsingAllProviders(t *testing.T) {
	if evs := parseAgyLine(`{"event":"init","conversation_id":"conv-agy-1"}`); len(evs) != 1 || evs[0].Kind != "session_init" || evs[0].SessionID != "conv-agy-1" {
		t.Fatalf("agy init parse failed: %+v", evs)
	}
	if evs := parseAgyLine(`{"event":"init","init":{"session_id":"conv-agy-2"}}`); len(evs) != 1 || evs[0].SessionID != "conv-agy-2" {
		t.Fatalf("agy nested init parse failed: %+v", evs)
	}
	if evs := parseOpenCodeLine(`{"type":"text","sessionID":"ses_oc_1","part":{"type":"text","text":"hello"}}`); len(evs) < 2 || evs[0].Kind != "session_init" || evs[0].SessionID != "ses_oc_1" {
		t.Fatalf("opencode session parse failed: %+v", evs)
	}
	if evs := parseClaudeLine(`{"type":"system","session_id":"cl-123"}`); len(evs) != 1 || evs[0].Kind != "session_init" || evs[0].SessionID != "cl-123" {
		t.Fatalf("claude init parse failed: %+v", evs)
	}
	if evs := parseCodexLine(`{"type":"thread.started","thread_id":"thr-456"}`); len(evs) != 1 || evs[0].Kind != "session_init" || evs[0].SessionID != "thr-456" {
		t.Fatalf("codex thread.started parse failed: %+v", evs)
	}
	if evs := parseGeminiLine(`{"type":"init","session_id":"gem-789"}`); len(evs) != 1 || evs[0].Kind != "session_init" || evs[0].SessionID != "gem-789" {
		t.Fatalf("gemini init parse failed: %+v", evs)
	}
}

func TestOpenCodeArgsIncludeResumeSession(t *testing.T) {
	args := buildOpenCodeArgs(openCodeFlags{auto: true}, false, "m1", "high", "ses_prev_42")
	if !slices.Contains(args, "--session") || !slices.Contains(args, "ses_prev_42") {
		t.Fatalf("expected --session ses_prev_42 in %v", args)
	}
}

func TestBuildFullPromptUserFirstForNativeTitle(t *testing.T) {
	got := buildFullPrompt(SpawnSpec{
		Prompt: "帮我优化 SQL 索引",
		Brief:  "[Mesh Authority Runtime] boilerplate",
	})
	if !strings.HasPrefix(got, "帮我优化 SQL 索引") {
		t.Fatalf("expected user prompt first, got %q", got)
	}
	if !strings.Contains(got, "[Mesh Authority Runtime]") {
		t.Fatalf("expected brief appended, got %q", got)
	}
}
