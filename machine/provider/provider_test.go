package provider

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
)

func TestHelperProcess(t *testing.T) {
	if os.Getenv("GO_WANT_HELPER_PROCESS") != "1" {
		return
	}
	mode := os.Getenv("HELPER_MODE")
	switch mode {
	case "grandchild":
		time.Sleep(60 * time.Second)
	case "parent":
		cmd := exec.Command(os.Args[0], "-test.run=TestHelperProcess")
		cmd.Env = append(os.Environ(), "GO_WANT_HELPER_PROCESS=1", "HELPER_MODE=grandchild")
		if err := cmd.Start(); err != nil {
			fmt.Fprintf(os.Stderr, "spawn grandchild failed: %v\n", err)
			os.Exit(2)
		}
		line := fmt.Sprintf("GRANDCHILD_PID:%d\n", cmd.Process.Pid)
		if pf := os.Getenv("HELPER_PID_FILE"); pf != "" {
			_ = os.WriteFile(pf, []byte(line), 0o644)
		}
		fmt.Print(line)
		_ = os.Stdout.Sync()
		time.Sleep(60 * time.Second)
	case "echo_claude":
		argsJSON, _ := json.Marshal(os.Args[1:])
		fmt.Printf(`{"type":"assistant","message":{"content":[{"type":"text","text":%q},{"type":"tool_use","name":"Write"}]}}`+"\n", string(argsJSON))
	case "echo_codex":
		argsJSON, _ := json.Marshal(os.Args[1:])
		fmt.Printf(`{"type":"item.completed","item":{"type":"agent_message","text":%q}}`+"\n", string(argsJSON))
		fmt.Printf(`{"type":"item.completed","item":{"type":"file_change","text":"main.go"}}` + "\n")
	case "echo_stdin":
		b, _ := io.ReadAll(os.Stdin)
		fmt.Printf(`{"type":"text","part":{"type":"text","text":%q}}`+"\n", string(b))
	}
	os.Exit(0)
}

func TestSessionCancelKillsGrandchildTree(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	sess, err := startCLISession(ctx, os.Args[0], []string{"-test.run=TestHelperProcess"}, SpawnSpec{
		Env: map[string]string{
			"GO_WANT_HELPER_PROCESS": "1",
			"HELPER_MODE":            "parent",
		},
	}, func(line string) []Event {
		return []Event{{Kind: "text", Text: line}}
	})
	if err != nil {
		t.Fatalf("startCLISession: %v", err)
	}

	var grandchildPID int
	for ev := range sess.Events() {
		if strings.HasPrefix(ev.Text, "GRANDCHILD_PID:") {
			pidStr := strings.TrimPrefix(ev.Text, "GRANDCHILD_PID:")
			grandchildPID, err = strconv.Atoi(strings.TrimSpace(pidStr))
			if err != nil {
				t.Fatalf("parse grandchild pid %q: %v", pidStr, err)
			}
			break
		}
	}
	if grandchildPID <= 0 {
		t.Fatal("did not observe GRANDCHILD_PID from parent process")
	}
	if !isProcessAlive(grandchildPID) {
		t.Fatalf("expected grandchild pid %d to be alive before Cancel", grandchildPID)
	}

	cancelCtx, cancelWait := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelWait()
	if err := sess.Cancel(cancelCtx); err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	if isProcessAlive(grandchildPID) {
		t.Fatalf("grandchild pid %d still alive after Cancel", grandchildPID)
	}
}

func TestRunCommandAndCancelKillsTree(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	code, stdout, _, trunc, err := RunCommand(ctx, "echo hello-mesh", t.TempDir(), nil)
	if err != nil || code != 0 || trunc || !strings.Contains(stdout, "hello-mesh") {
		t.Fatalf("RunCommand echo: code=%d stdout=%q trunc=%v err=%v", code, stdout, trunc, err)
	}

	code, _, _, _, err = RunCommand(ctx, "exit 7", t.TempDir(), nil)
	if err != nil || code != 7 {
		t.Fatalf("RunCommand exit 7: code=%d err=%v", code, err)
	}

	// Cancel a running command that spawned a grandchild via TestHelperProcess.
	pidFile := filepath.Join(t.TempDir(), "gc.pid")
	cmdCtx, cmdCancel := context.WithCancel(context.Background())
	defer cmdCancel()

	type cmdRes struct {
		err error
	}
	done := make(chan cmdRes, 1)
	go func() {
		cmdline := fmt.Sprintf(`"%s" -test.run=TestHelperProcess`, os.Args[0])
		_, _, _, _, rerr := RunCommand(cmdCtx, cmdline, "", map[string]string{
			"GO_WANT_HELPER_PROCESS": "1",
			"HELPER_MODE":            "parent",
			"HELPER_PID_FILE":        pidFile,
		})
		done <- cmdRes{err: rerr}
	}()

	var gcPID int
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		b, rerr := os.ReadFile(pidFile)
		if rerr == nil && strings.Contains(string(b), "GRANDCHILD_PID:") {
			for _, line := range strings.Split(string(b), "\n") {
				if strings.HasPrefix(line, "GRANDCHILD_PID:") {
					gcPID, _ = strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(line, "GRANDCHILD_PID:")))
				}
			}
			if gcPID > 0 {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if gcPID <= 0 {
		cmdCancel()
		<-done
		t.Fatal("failed to read GRANDCHILD_PID from RunCommand child")
	}
	cmdCancel()
	res := <-done
	if !c.IsCode(res.err, c.CodeCancelled) {
		t.Fatalf("expected CodeCancelled, got %v", res.err)
	}
	if isProcessAlive(gcPID) {
		t.Fatalf("RunCommand grandchild pid %d still alive after context cancel", gcPID)
	}
}

func TestClaudeAndCodexProviders(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	claude := NewClaude(os.Args[0])
	sess, err := claude.Spawn(ctx, SpawnSpec{
		Prompt:        "fix bug",
		Brief:         "memory brief",
		WorkspaceRoot: t.TempDir(),
		MCPConfigPath: "/tmp/mcp.json",
		Env: map[string]string{
			"GO_WANT_HELPER_PROCESS": "1",
			"HELPER_MODE":            "echo_claude",
			// Use -test.run only? No, NewClaude passes claude flags directly; test parser & args via helper?
		},
	})
	if err != nil {
		t.Fatalf("claude.Spawn: %v", err)
	}
	// Note: go test binary ignores non--test flags or exits 2 unless -test.run is matched,
	// so drain events and also test parseClaudeLine/parseCodexLine directly below.
	for range sess.Events() {
	}

	evClaude := parseClaudeLine(`{"type":"assistant","message":{"content":[{"type":"text","text":"hi"},{"type":"tool_use","name":"Write"},{"type":"tool_use","name":"Bash"}]}}`)
	if len(evClaude) != 3 || evClaude[0].Kind != "text" || !evClaude[1].WroteFile || evClaude[2].Kind != "tool_call" {
		t.Fatalf("unexpected parseClaudeLine: %+v", evClaude)
	}

	evCodex := parseCodexLine(`{"type":"item.completed","item":{"type":"file_change","text":"a.go"}}`)
	if len(evCodex) != 1 || evCodex[0].Kind != "tool_write" || !evCodex[0].WroteFile {
		t.Fatalf("unexpected parseCodexLine: %+v", evCodex)
	}
	evCodexCmd := parseCodexLine(`{"type":"item.completed","item":{"type":"command_execution","command":"go test"}}`)
	if len(evCodexCmd) != 1 || evCodexCmd[0].Kind != "tool_call" || evCodexCmd[0].Text != "go test" {
		t.Fatalf("unexpected parseCodexLine cmd: %+v", evCodexCmd)
	}

	evOCText := parseOpenCodeLine(`{"type":"text","part":{"type":"text","text":"snake ready"}}`)
	if len(evOCText) != 1 || evOCText[0].Kind != "text" || evOCText[0].Text != "snake ready" {
		t.Fatalf("unexpected parseOpenCodeLine text: %+v", evOCText)
	}
	evOCWrite := parseOpenCodeLine(`{"type":"tool_use","part":{"type":"tool","tool":"write"}}`)
	if len(evOCWrite) != 1 || evOCWrite[0].Kind != "tool_write" || !evOCWrite[0].WroteFile {
		t.Fatalf("unexpected parseOpenCodeLine write: %+v", evOCWrite)
	}
	evOCBash := parseOpenCodeLine(`{"type":"tool_use","part":{"type":"tool","tool":"bash"}}`)
	if len(evOCBash) != 1 || evOCBash[0].Kind != "tool_call" || evOCBash[0].Text != "bash" {
		t.Fatalf("unexpected parseOpenCodeLine bash: %+v", evOCBash)
	}
	if NewOpenCode("").Name() != "opencode" {
		t.Fatalf("expected opencode provider name")
	}
}

func TestScriptProviderMCPAndCancel(t *testing.T) {
	var calledTools []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Params struct {
				Name string `json:"name"`
			} `json:"params"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		calledTools = append(calledTools, req.Params.Name)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"result":  c.ToolResult{Content: []c.ToolContent{{Type: "text", Text: "ok"}}},
		})
	}))
	defer srv.Close()

	wsDir := t.TempDir()
	prompt, _ := json.Marshal(scriptPayload{
		Steps: []ScriptStep{
			{Type: "text", Text: "starting"},
			{Type: "write_file", Path: "sub/hello.txt", Content: "world"},
			{Type: "mcp", Tool: c.ToolConsoleExec, Arguments: json.RawMessage(`{"command":"echo hi"}`)},
		},
		Summary: "all done",
	})
	p := NewScript()
	sess, err := p.Spawn(context.Background(), SpawnSpec{
		Prompt:        string(prompt),
		WorkspaceRoot: wsDir,
		Env:           map[string]string{"MESH_MCP_URL": srv.URL},
	})
	if err != nil {
		t.Fatalf("script.Spawn: %v", err)
	}
	var events []Event
	for ev := range sess.Events() {
		events = append(events, ev)
	}
	if !slices.Equal(calledTools, []string{c.ToolConsoleExec}) {
		t.Fatalf("expected MCP call to %s, got %v", c.ToolConsoleExec, calledTools)
	}
	b, err := os.ReadFile(filepath.Join(wsDir, "sub", "hello.txt"))
	if err != nil || string(b) != "world" {
		t.Fatalf("expected written file, got %q err=%v", string(b), err)
	}
	last := events[len(events)-1]
	if last.Kind != "exit" || last.ExitCode != 0 {
		t.Fatalf("expected clean exit event, got %+v", last)
	}

	// Verify Cancel on sleeping script session.
	sleepPrompt, _ := json.Marshal([]ScriptStep{{Type: "sleep_ms", DelayMs: 30000}})
	s2, err := p.Spawn(context.Background(), SpawnSpec{Prompt: string(sleepPrompt)})
	if err != nil {
		t.Fatal(err)
	}
	if err := s2.Cancel(context.Background()); err != nil {
		t.Fatalf("script Cancel: %v", err)
	}
}

func TestStartCLISessionWithIO_PreservesMultilineUTF8Stdin(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	want := "有几台机器目前可用\n第三行 & | > <\n\n---\n[Mesh Authority Runtime] line 1"
	sess, err := startCLISessionWithIO(ctx, os.Args[0], []string{"-test.run=TestHelperProcess"}, SpawnSpec{
		Env: map[string]string{
			"GO_WANT_HELPER_PROCESS": "1",
			"HELPER_MODE":            "echo_stdin",
		},
	}, parseOpenCodeLine, want, nil)
	if err != nil {
		t.Fatalf("startCLISessionWithIO: %v", err)
	}
	var got string
	for ev := range sess.Events() {
		if ev.Kind == "text" {
			got += ev.Text
		}
	}
	if got != want {
		t.Fatalf("stdin prompt = %q, want %q", got, want)
	}
}

func TestRunCommandWithStdin(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	want := "line-1\n中文输入\nline-3"
	cmdline := "cat"
	if runtime.GOOS == "windows" {
		cmdline = `powershell -NoProfile -Command "[Console]::InputEncoding=[System.Text.UTF8Encoding]::new($false); [Console]::OutputEncoding=[System.Text.UTF8Encoding]::new($false); [Console]::In.ReadToEnd()"`
	}
	code, stdout, stderr, trunc, err := RunCommandWithStdin(ctx, cmdline, t.TempDir(), want, nil)
	if err != nil || code != 0 || trunc {
		t.Fatalf("RunCommandWithStdin: code=%d stdout=%q stderr=%q trunc=%v err=%v", code, stdout, stderr, trunc, err)
	}
	got := strings.ReplaceAll(strings.TrimRight(stdout, "\r\n"), "\r\n", "\n")
	if got != want {
		t.Fatalf("stdout = %q, want %q (stderr=%q)", got, want, stderr)
	}
}

func TestScanLinesDrainsOversizedLineWithoutDeadlock(t *testing.T) {
	s := &cliSession{
		events:   make(chan Event, 16),
		cancelCh: make(chan struct{}),
	}
	// 1.5 MiB line followed by a normal line must drain cleanly without hanging or dropping the next line.
	bigLine := strings.Repeat("A", 1536*1024)
	input := bigLine + "\nhello-after-big\n"
	s.scanLines(strings.NewReader(input), func(line string) []Event {
		return []Event{{Kind: "text", Text: line}}
	})
	close(s.events)
	var got []string
	for ev := range s.events {
		got = append(got, ev.Text)
	}
	if len(got) < 2 || got[len(got)-1] != "hello-after-big" {
		t.Fatalf("expected oversized line drained and subsequent line parsed, got %v", got)
	}
}
