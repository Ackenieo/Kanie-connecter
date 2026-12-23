package e2e_test

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/machine/daemon"
	"github.com/machine-mesh/mesh/machine/wsclient"
)

func TestMVPRealStack(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stack := newRealStack(t)
	proj := c.NewProjectID()

	// Flow 1: meshctl user create -> bind-code -> IM /bind -> machine register -> grant-peer.
	alice := runMeshctlJSON[c.User](t, stack.httpSrv.URL, stack.adminToken, "user", "create", "--name", "alice", "--role", "member")
	eve := runMeshctlJSON[c.User](t, stack.httpSrv.URL, stack.adminToken, "user", "create", "--name", "eve", "--role", "member")

	aliceBind := runMeshctlJSON[c.BindCodeResponse](t, stack.httpSrv.URL, stack.adminToken, "user", "bind-code", "--user", string(alice.ID))
	eveBind := runMeshctlJSON[c.BindCodeResponse](t, stack.httpSrv.URL, stack.adminToken, "user", "bind-code", "--user", string(eve.ID))

	aliceTG := c.IMIdentity{Platform: "telegram", UserID: "tg_alice"}
	eveTG := c.IMIdentity{Platform: "telegram", UserID: "tg_eve"}
	aliceChat := c.IMChat{Platform: "telegram", ChatID: "chat_alice"}
	eveChat := c.IMChat{Platform: "telegram", ChatID: "chat_eve"}
	stack.im.SimulateInbound(ctx, c.IMInbound{From: aliceTG, Chat: aliceChat, Command: "bind", Args: aliceBind.Code})
	stack.im.SimulateInbound(ctx, c.IMInbound{From: eveTG, Chat: eveChat, Command: "bind", Args: eveBind.Code})

	if u, err := stack.dir.ResolveIM(ctx, aliceTG); err != nil || u.ID != alice.ID {
		t.Fatalf("ResolveIM alice: %+v %v", u, err)
	}

	regA := runMeshctlJSON[c.RegisterMachineResponse](t, stack.httpSrv.URL, stack.adminToken,
		"machine", "register", "--name", "mach-a", "--owner", string(alice.ID))
	regB := runMeshctlJSON[c.RegisterMachineResponse](t, stack.httpSrv.URL, stack.adminToken,
		"machine", "register", "--name", "mach-b", "--owner", string(alice.ID), "--caps", "gpu")
	if regB.Machine.Shared {
		t.Fatalf("expected machine B shared=false by default")
	}
	if err := runMeshctlErr(stack.httpSrv.URL, stack.adminToken,
		"task", "submit", "--user", string(eve.ID), "--project", string(proj), "--machine", string(regB.Machine.ID), "--prompt", "unauthorized"); !c.IsCode(err, c.CodeDenied) {
		t.Fatalf("expected shared=false denial for eve, got %v", err)
	}

	// Admin grant-peer is disabled; same-owner machines A and B default to allowed
	// under B's self-signed PeerPolicyManifest published automatically on connect.
	if err := runMeshctlErr(stack.httpSrv.URL, stack.adminToken,
		"machine", "grant-peer", "--from", string(regA.Machine.ID), "--to", string(regB.Machine.ID), "--tools", c.ToolConsoleExec); !c.IsCode(err, c.CodeDenied) {
		t.Fatalf("expected admin grant-peer CodeDenied, got %v", err)
	}

	wsA, err := wsclient.NewGit(wsclient.Config{
		RemoteBaseURL: stack.vcsURL(), Token: regA.Token,
		CacheDir: filepath.Join(t.TempDir(), "cacheA"), WorktreesDir: filepath.Join(t.TempDir(), "wtA"),
	}, stack.clk)
	if err != nil {
		t.Fatal(err)
	}
	wsBGit, err := wsclient.NewGit(wsclient.Config{
		RemoteBaseURL: stack.vcsURL(), Token: regB.Token,
		CacheDir: filepath.Join(t.TempDir(), "cacheB"), WorktreesDir: filepath.Join(t.TempDir(), "wtB"),
	}, stack.clk)
	if err != nil {
		t.Fatal(err)
	}
	wsB := &sparseOverrideWS{Workspace: wsBGit, paths: []string{"svcA"}}

	provA := newBriefSpyProvider()
	dA := daemon.New(daemon.Config{
		CloudURL: stack.wsURL(), Token: regA.Token, WorkDir: t.TempDir(),
		MachineID: regA.Machine.ID, Owner: alice.ID,
		ProviderImpl: provA, Clock: stack.clk, HeartbeatInterval: 5 * time.Minute,
	}, wsA)
	dB := daemon.New(daemon.Config{
		CloudURL: stack.wsURL(), Token: regB.Token, WorkDir: t.TempDir(),
		MachineID: regB.Machine.ID, Owner: alice.ID,
		Provider: "script", ExtraCaps: []string{"gpu"}, Clock: stack.clk, HeartbeatInterval: 5 * time.Minute,
	}, wsB)

	ctxA, cancelA := context.WithCancel(ctx)
	defer cancelA()
	ctxB, cancelB := context.WithCancel(ctx)
	defer cancelB()
	errACh := make(chan error, 1)
	errBCh := make(chan error, 1)
	go func() { errACh <- dA.Run(ctxA) }()
	go func() { errBCh <- dB.Run(ctxB) }()

	waitUntil(t, 5*time.Second, "machines A and B online", func() bool {
		list := runMeshctlJSON[c.ListMachinesResponse](t, stack.httpSrv.URL, stack.adminToken, "machine", "list")
		online := map[c.MachineID]bool{}
		for _, m := range list.Machines {
			online[m.ID] = m.Online
		}
		return online[regA.Machine.ID] && online[regB.Machine.ID]
	})

	// Flow 2: Memory Brief + console_exec + auto Snapshot + workspace_restore.
	if _, err := stack.mem.Write(ctx, c.MemoryEntry{
		Scope:     c.MemoryScope{Kind: c.ScopeProject, Ref: string(proj)},
		Text:      "Project rule: svcA/app.go is primary and svcB/keep.go must stay intact",
		CreatedBy: alice.ID,
	}); err != nil {
		t.Fatalf("mem.Write: %v", err)
	}

	p1 := mustJSON(map[string]any{
		"steps": []map[string]any{
			{"type": "mcp", "tool": c.ToolConsoleExec, "arguments": map[string]any{"command": writeFileShellCmd("svcA/app.go", "svcA-v1")}},
			{"type": "mcp", "tool": c.ToolConsoleExec, "arguments": map[string]any{"command": writeFileShellCmd("svcB/keep.go", "svcB-keep")}},
		},
		"summary": "seeded svcA and svcB",
	})
	t1 := runMeshctlJSON[c.Task](t, stack.httpSrv.URL, stack.adminToken,
		"task", "submit", "--user", string(alice.ID), "--project", string(proj), "--machine", string(regA.Machine.ID), "--prompt", p1)
	st1 := runMeshctlJSON[c.TaskStatusResponse](t, stack.httpSrv.URL, stack.adminToken, "task", "status", "--task", string(t1.ID), "--wait", "20")
	if st1.Task.State != c.TaskSucceeded || !st1.Task.HeadChangeset.Valid() {
		t.Fatalf("t1 failed: %+v", st1.Task)
	}
	if brief, ok := provA.briefFor(t1.ID); !ok || !strings.Contains(brief, "svcA/app.go") {
		t.Fatalf("expected compiled brief from Memory, got ok=%v brief=%q", ok, brief)
	}
	cs1 := st1.Task.HeadChangeset

	p2 := mustJSON(map[string]any{
		"steps": []map[string]any{
			{"type": "mcp", "tool": c.ToolConsoleExec, "arguments": map[string]any{"command": writeFileShellCmd("svcA/app.go", "svcA-corrupted")}},
			{"type": "mcp", "tool": c.ToolWorkspaceRestore, "arguments": map[string]any{"changeset": cs1}},
			{"type": "mcp", "tool": c.ToolConsoleExec, "arguments": map[string]any{"command": readFileShellCmd("svcA/app.go")}},
		},
		"summary": "restored cs1",
	})
	t2 := runMeshctlJSON[c.Task](t, stack.httpSrv.URL, stack.adminToken,
		"task", "submit", "--user", string(alice.ID), "--project", string(proj), "--machine", string(regA.Machine.ID), "--base", string(cs1), "--prompt", p2)
	st2 := runMeshctlJSON[c.TaskStatusResponse](t, stack.httpSrv.URL, stack.adminToken, "task", "status", "--task", string(t2.ID), "--wait", "20")
	if st2.Task.State != c.TaskSucceeded {
		t.Fatalf("t2 failed: %+v", st2.Task)
	}
	if !eventsContain(st2.Events, "svcA-v1") {
		t.Fatalf("expected restored content svcA-v1 in events, got %+v", st2.Events)
	}

	// Flow 3 & 4: mesh_delegate (sparse svcA) + mesh_machine_call A->B.
	childPrompt := mustJSON(map[string]any{
		"steps": []map[string]any{
			{"type": "mcp", "tool": c.ToolConsoleExec, "arguments": map[string]any{"command": writeFileShellCmd("svcA/app.go", "svcA-v2-from-B")}},
		},
		"summary": "updated svcA on B",
	})
	p3 := mustJSON(map[string]any{
		"steps": []map[string]any{
			{"type": "mcp", "tool": c.ToolDelegate, "arguments": map[string]any{
				"prompt": childPrompt, "required_caps": []string{"gpu"}, "base_changeset": cs1,
			}},
			{"type": "mcp", "tool": c.ToolMachineCall, "arguments": map[string]any{
				"machine": regB.Machine.ID, "tool": c.ToolConsoleExec, "arguments": map[string]any{"command": "echo peer-exec-ok"},
			}},
		},
		"summary": "delegated and peer called",
	})
	t3 := runMeshctlJSON[c.Task](t, stack.httpSrv.URL, stack.adminToken,
		"task", "submit", "--user", string(alice.ID), "--project", string(proj), "--machine", string(regA.Machine.ID), "--base", string(cs1), "--prompt", p3)
	st3 := runMeshctlJSON[c.TaskStatusResponse](t, stack.httpSrv.URL, stack.adminToken, "task", "status", "--task", string(t3.ID), "--wait", "20")
	if st3.Task.State != c.TaskSucceeded || !eventsContain(st3.Events, "peer-exec-ok") {
		t.Fatalf("t3 failed or missing peer-exec-ok: %+v", st3)
	}

	var childTask c.Task
	waitUntil(t, 15*time.Second, "delegated child task succeeded", func() bool {
		list, gErr := stack.tasks.ListByUser(ctx, alice.ID, true)
		if gErr != nil {
			return false
		}
		for _, item := range list {
			if item.ParentID == t3.ID && item.State == c.TaskSucceeded {
				childTask = item
				return true
			}
		}
		return false
	})
	cs2 := childTask.HeadChangeset
	if !cs2.Valid() {
		t.Fatalf("expected valid child HeadChangeset, got %q", cs2)
	}
	verifyChangesetFiles(t, wsA, proj, cs2, map[string]string{
		"svcA/app.go":  "svcA-v2-from-B",
		"svcB/keep.go": "svcB-keep",
	})

	// Flow 4b: Hop=1 transitive call denied & audited + dropped reply -> CodeOutcomeUnknown.
	verifyTransitiveAndDroppedCall(t, ctx, stack, alice.ID, proj, regA.Machine.ID, regB.Machine.ID, provA)

	// Flow 5: cloud/vcs append-only guards over real HTTP Git smart-HTTP.
	verifyVCSAppendOnlyGuards(t, stack, proj, regA.Token, cs1, cs2)

	// Flow 6: Tier-2 mesh_promote via imgw ConfirmGate + single-use Grant replay rejection.
	p5 := mustJSON(map[string]any{
		"steps": []map[string]any{
			{"type": "mcp", "tool": c.ToolPromote, "arguments": map[string]any{"changeset": cs2, "target": "main"}},
		},
		"summary": "promoted cs2 to main",
	})
	t5 := runMeshctlJSON[c.Task](t, stack.httpSrv.URL, stack.adminToken,
		"task", "submit", "--user", string(alice.ID), "--project", string(proj), "--machine", string(regA.Machine.ID), "--base", string(cs2), "--prompt", p5)

	var confirmPrompt c.ConfirmPrompt
	select {
	case confirmPrompt = <-stack.im.asked:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for IM confirm card")
	}
	// Unauthorized user eve cannot confirm.
	stack.im.SimulateInbound(ctx, c.IMInbound{From: eveTG, Chat: eveChat, Confirm: confirmPrompt.Confirm, Approved: true})
	// Authorized user alice confirms.
	stack.im.SimulateInbound(ctx, c.IMInbound{From: aliceTG, Chat: aliceChat, Confirm: confirmPrompt.Confirm, Approved: true})

	st5 := runMeshctlJSON[c.TaskStatusResponse](t, stack.httpSrv.URL, stack.adminToken, "task", "status", "--task", string(t5.ID), "--wait", "20")
	if st5.Task.State != c.TaskSucceeded {
		t.Fatalf("t5 promote failed: %+v", st5.Task)
	}
	lsMain, lsErr := runGit(t, "", regA.Token, "ls-remote", stack.vcsURL()+"/"+string(proj)+".git", "refs/heads/main")
	if lsErr != nil || !strings.Contains(lsMain, cs2.Hash()) {
		t.Fatalf("expected refs/heads/main -> %s, got %q err=%v", cs2.Hash(), lsMain, lsErr)
	}
	usedGrant := stack.grants.lastToken()
	if usedGrant == "" {
		t.Fatal("expected captured single-use grant token")
	}
	if err := runMeshctlErr(stack.httpSrv.URL, stack.adminToken,
		"milestone", "promote", "--project", string(proj), "--changeset", string(cs2), "--target", "main", "--grant", usedGrant); !c.IsCode(err, c.CodeDenied) {
		t.Fatalf("expected grant replay CodeDenied, got %v", err)
	}

	// Flow 7: meshctl machine revoke -> MsgKill disconnects B; expired running lease -> outcome_unknown.
	runMeshctlJSON[c.OKResponse](t, stack.httpSrv.URL, stack.adminToken, "machine", "revoke", "--machine", string(regB.Machine.ID))
	select {
	case bErr := <-errBCh:
		if !c.IsCode(bErr, c.CodeDenied) {
			t.Fatalf("expected daemon B exit CodeDenied after MsgKill, got %v", bErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for daemon B to exit on MsgKill")
	}
	if stack.brokerSrv.Broker().Online(regB.Machine.ID) {
		t.Fatal("expected machine B offline after revoke")
	}
	if _, err := stack.dir.AuthenticateMachine(ctx, regB.Token); !c.IsCode(err, c.CodeUnauthenticated) {
		t.Fatalf("expected revoked token unauthenticated, got %v", err)
	}

	gate7 := provA.setGate("gate-lease-expiry")
	defer close(gate7)
	t7 := runMeshctlJSON[c.Task](t, stack.httpSrv.URL, stack.adminToken,
		"task", "submit", "--user", string(alice.ID), "--project", string(proj), "--machine", string(regA.Machine.ID), "--prompt", "gate-lease-expiry")
	waitUntil(t, 5*time.Second, "task 7 running", func() bool {
		got, gErr := stack.tasks.Get(ctx, t7.ID)
		return gErr == nil && got.State == c.TaskRunning
	})
	stack.clk.Advance(c.LeaseDuration + 5*time.Second)
	affected, err := stack.tasks.ExpireLeases(ctx)
	if err != nil || !slices.Contains(affected, t7.ID) {
		t.Fatalf("ExpireLeases affected=%v err=%v", affected, err)
	}
	got7, err := stack.tasks.Get(ctx, t7.ID)
	if err != nil || got7.State != c.TaskOutcomeUnknown || got7.Lease != nil {
		t.Fatalf("expected outcome_unknown with cleared lease, got %+v err=%v", got7, err)
	}
	offersA, _ := stack.tasks.Offers(ctx, regA.Machine.ID)
	for _, o := range offersA {
		if o.ID == t7.ID {
			t.Fatalf("expired running task %s must never re-queue", t7.ID)
		}
	}

	// Flow 8: meshctl task status returns final state and recorded events.
	finalSt := runMeshctlJSON[c.TaskStatusResponse](t, stack.httpSrv.URL, stack.adminToken, "task", "status", "--task", string(t3.ID))
	if finalSt.Task.State != c.TaskSucceeded || len(finalSt.Events) == 0 || finalSt.NextCursor != len(finalSt.Events) {
		t.Fatalf("unexpected final task status: %+v", finalSt)
	}

	cancelA()
	<-errACh
}

func verifyChangesetFiles(t *testing.T, ws c.Workspace, proj c.ProjectID, cs c.ChangesetID, want map[string]string) {
	t.Helper()
	ctx := context.Background()
	h, err := ws.Open(ctx, c.OpenRequest{Project: proj, Base: cs, Task: c.NewTaskID(), Machine: c.NewMachineID(), User: c.NewUserID()})
	if err != nil {
		t.Fatalf("Open changeset %s: %v", cs, err)
	}
	defer func() { _ = ws.Close(ctx, h.ID, true) }()
	for rel, expected := range want {
		b, err := os.ReadFile(filepath.Join(h.Root, filepath.FromSlash(rel)))
		if err != nil {
			t.Fatalf("read %s at %s: %v", rel, cs, err)
		}
		if !strings.Contains(string(b), expected) {
			t.Fatalf("%s at %s = %q, want substring %q", rel, cs, string(b), expected)
		}
	}
}

func verifyTransitiveAndDroppedCall(t *testing.T, ctx context.Context, stack *realStack, uid c.UserID, proj c.ProjectID, mA, mB c.MachineID, provA *briefSpyProvider) {
	t.Helper()
	gate4 := provA.setGate("gate-hop-test")
	defer close(gate4)

	t4 := runMeshctlJSON[c.Task](t, stack.httpSrv.URL, stack.adminToken,
		"task", "submit", "--user", string(uid), "--project", string(proj), "--machine", string(mA), "--prompt", "gate-hop-test")
	var running4 c.Task
	waitUntil(t, 5*time.Second, "task 4 running for CallWithHop", func() bool {
		got, err := stack.tasks.Get(ctx, t4.ID)
		if err == nil && got.State == c.TaskRunning && got.Lease != nil {
			running4 = got
			return true
		}
		return false
	})

	echoArgs, _ := json.Marshal(c.ConsoleExecArgs{Command: "echo blocked"})
	if _, err := stack.router.CallWithHop(ctx, mA, c.CallRequest{
		Call: c.NewToolCallID(), Task: t4.ID, Epoch: running4.Lease.Epoch,
		Target: mB, Tool: c.ToolConsoleExec, Arguments: echoArgs,
	}, 1); !c.IsCode(err, c.CodeDenied) {
		t.Fatalf("expected Hop=1 CodeDenied, got %v", err)
	}
	evs, err := stack.auditEvents(ctx)
	if err != nil {
		t.Fatalf("auditEvents: %v", err)
	}
	var sawDenied bool
	for _, ev := range evs {
		if ev.Kind == c.AuditAuthDenied && ev.Task == t4.ID && ev.Code == c.CodeDenied {
			sawDenied = true
			break
		}
	}
	if !sawDenied {
		t.Fatalf("expected AuditAuthDenied for task %s, got %+v", t4.ID, evs)
	}

	regC := runMeshctlJSON[c.RegisterMachineResponse](t, stack.httpSrv.URL, stack.adminToken,
		"machine", "register", "--name", "mach-c-drop", "--owner", string(uid))

	connC, _, err := websocket.Dial(ctx, stack.wsURL(), &websocket.DialOptions{
		HTTPHeader: http.Header{"Authorization": []string{"Bearer " + regC.Token}},
	})
	if err != nil {
		t.Fatalf("dial mach-c: %v", err)
	}
	hEnv, _ := c.NewEnvelope(c.MsgHello, c.Hello{Machine: regC.Machine.ID, Tools: []string{c.ToolConsoleExec}})
	_ = wsjson.Write(ctx, connC, hEnv)
	var wEnv c.Envelope
	_ = wsjson.Read(ctx, connC, &wEnv)

	callErrCh := make(chan error, 1)
	go func() {
		_, cErr := stack.router.Call(ctx, mA, c.CallRequest{
			Call: c.NewToolCallID(), Task: t4.ID, Epoch: running4.Lease.Epoch,
			Target: regC.Machine.ID, Tool: c.ToolConsoleExec, Arguments: echoArgs,
		})
		callErrCh <- cErr
	}()
	var invEnv c.Envelope
	for invEnv.Type != c.MsgCallInvoke {
		if err := wsjson.Read(ctx, connC, &invEnv); err != nil {
			t.Fatalf("read CallInvoke on C: %v", err)
		}
	}
	_ = connC.Close(websocket.StatusAbnormalClosure, "drop reply")
	dropErr := <-callErrCh
	if !c.IsCode(dropErr, c.CodeOutcomeUnknown) || c.CodeOf(dropErr).Retryable() {
		t.Fatalf("expected non-retryable CodeOutcomeUnknown on dropped reply, got %v", dropErr)
	}
}

func verifyVCSAppendOnlyGuards(t *testing.T, stack *realStack, proj c.ProjectID, token string, cs1, cs2 c.ChangesetID) {
	t.Helper()
	remote := stack.vcsURL() + "/" + string(proj) + ".git"
	work := t.TempDir()
	if out, err := runGit(t, "", "", "init", work); err != nil {
		t.Fatalf("git init: %v\n%s", err, out)
	}
	seed := func(file, content, msg string) string {
		p := filepath.Join(work, file)
		_ = os.WriteFile(p, []byte(content), 0o644)
		_, _ = runGit(t, work, "", "add", "-A")
		_, _ = runGit(t, work, "", "commit", "-m", msg)
		out, _ := runGit(t, work, "", "rev-parse", "HEAD")
		return strings.TrimSpace(out)
	}
	c1 := seed("f.txt", "1", "c1")
	c2 := seed("f.txt", "2", "c2")

	if out, err := runGit(t, work, token, "push", remote, c2+":refs/heads/guard-test"); err != nil {
		t.Fatalf("push guard-test: %v\n%s", err, out)
	}
	if out, err := runGit(t, work, token, "push", remote, c2+":refs/heads/main"); err == nil {
		t.Fatalf("direct push to main must fail: %s", out)
	}
	if out, err := runGit(t, work, token, "push", remote, ":refs/heads/guard-test"); err == nil {
		t.Fatalf("ref delete must fail: %s", out)
	}
	if out, err := runGit(t, work, token, "push", "--force", remote, c1+":refs/heads/guard-test"); err == nil {
		t.Fatalf("force-push must fail: %s", out)
	}
	runMeshctlJSON[c.OKResponse](t, stack.httpSrv.URL, stack.adminToken,
		"milestone", "tag", "--project", string(proj), "--changeset", string(cs2), "--name", "v0.1.0")
	if out, err := runGit(t, work, token, "push", "--force", remote, cs1.Hash()+":refs/tags/milestones/v0.1.0"); err == nil {
		t.Fatalf("duplicate milestone tag push must fail: %s", out)
	}
	if err := runMeshctlErr(stack.httpSrv.URL, stack.adminToken,
		"milestone", "tag", "--project", string(proj), "--changeset", string(cs1), "--name", "v0.1.0"); !c.IsCode(err, c.CodeConflict) {
		t.Fatalf("expected duplicate milestone tag CodeConflict, got %v", err)
	}
}

func mustJSON(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func eventsContain(evs []c.TaskEvent, needle string) bool {
	for _, ev := range evs {
		if strings.Contains(ev.Text, needle) {
			return true
		}
	}
	return false
}

func repoRoot(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	return filepath.Clean(filepath.Join(wd, "..", ".."))
}
