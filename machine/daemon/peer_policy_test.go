package daemon

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/contracts/fakes"
	"github.com/machine-mesh/mesh/machine/tunnel"
	"github.com/machine-mesh/mesh/machine/wsclient"
)

func TestDaemonPeerPolicySignReloadAndInboundEnforcement(t *testing.T) {
	ctx := context.Background()
	clk := fakes.NewClock()
	wd := t.TempDir()

	alice := c.NewUserID()
	bob := c.NewUserID()
	mSelf := c.NewMachineID()
	mSameOwner := c.NewMachineID()
	mCrossOwner := c.NewMachineID()

	d := New(Config{
		WorkDir:   wd,
		MachineID: mSelf,
		Owner:     alice,
		Clock:     clk,
		Provider:  "script",
	}, wsclient.NewInMemory(clk))

	// Initialize local policy rev1 (AllowSameOwner=true).
	pol, err := d.ensureLocalPeerPolicy()
	if err != nil || pol.Revision != 1 || !pol.AllowSameOwner {
		t.Fatalf("ensureLocalPeerPolicy: %+v err=%v", pol, err)
	}
	d.applyRemotePeerPolicies(nil, map[c.MachineID]c.UserID{
		mSameOwner:  alice,
		mCrossOwner: bob,
	}, nil)

	// Same-owner allowed by default; cross-owner denied by default.
	if err := d.authorizeInboundPeer(mSameOwner, c.ToolConsoleExec); err != nil {
		t.Fatalf("same-owner default allow failed: %v", err)
	}
	if err := d.authorizeInboundPeer(mCrossOwner, c.ToolConsoleExec); !c.IsCode(err, c.CodeDenied) {
		t.Fatalf("cross-owner must be denied by default, got %v", err)
	}

	// Local grant for cross-owner console_exec only + explicit deny for same-owner peer.
	pol2, err := d.UpdateLocalPeerPolicy(ctx, func(m *c.PeerPolicyManifest) {
		m.Rules = []c.PeerPolicyEntry{
			{From: mCrossOwner, Tools: []string{c.ToolConsoleExec}},
			{From: mSameOwner, Tools: []string{}},
		}
	})
	if err != nil || pol2.Revision != 2 {
		t.Fatalf("UpdateLocalPeerPolicy: %+v err=%v", pol2, err)
	}
	if err := d.authorizeInboundPeer(mCrossOwner, c.ToolConsoleExec); err != nil {
		t.Fatalf("granted cross-owner console_exec denied: %v", err)
	}
	if err := d.authorizeInboundPeer(mCrossOwner, c.ToolAgentSpawn); !c.IsCode(err, c.CodeDenied) {
		t.Fatalf("ungranted tool must be denied, got %v", err)
	}
	if err := d.authorizeInboundPeer(mSameOwner, c.ToolConsoleExec); !c.IsCode(err, c.CodeDenied) {
		t.Fatalf("explicitly denied same-owner peer allowed: %v", err)
	}

	// Direct RPC handler must enforce local policy even if broker ticket is bypassed.
	resp := d.handleDirectRPC(ctx, mSameOwner, tunnel.RPCPacket{Call: c.NewToolCallID(), Tool: c.ToolConsoleExec})
	if resp.Error == nil || !c.IsCode(resp.Error, c.CodeDenied) {
		t.Fatalf("handleDirectRPC must deny revoked peer, got %+v", resp.Error)
	}

	// Tampered peer_policy.json on disk must be rejected on ReloadLocalPeerPolicy.
	raw, err := os.ReadFile(filepath.Join(wd, PeerPolicyFileName))
	if err != nil {
		t.Fatal(err)
	}
	var tampered c.PeerPolicyManifest
	_ = json.Unmarshal(raw, &tampered)
	tampered.Revision = 3
	tampered.AllowSameOwner = false
	badRaw, _ := json.Marshal(tampered)
	_ = os.WriteFile(filepath.Join(wd, PeerPolicyFileName), badRaw, 0o600)
	if _, err := d.ReloadLocalPeerPolicy(ctx); !c.IsCode(err, c.CodeUnauthenticated) {
		t.Fatalf("expected CodeUnauthenticated reloading tampered file, got %v", err)
	}
}

func TestDaemonPeerPolicyCachePinningAndCrossCheck(t *testing.T) {
	clk := fakes.NewClock()
	d := New(Config{
		WorkDir:   t.TempDir(),
		MachineID: c.NewMachineID(),
		Owner:     c.NewUserID(),
		Clock:     clk,
		Provider:  "script",
	}, wsclient.NewInMemory(clk))

	peerID := c.NewMachineID()
	peerOwner := c.NewUserID()
	pub1, priv1, _ := ed25519.GenerateKey(rand.Reader)
	pub2, priv2, _ := ed25519.GenerateKey(rand.Reader)

	pRev2, _ := c.SignPeerPolicy(priv1, c.PeerPolicyManifest{
		Machine: peerID, Revision: 2, AllowSameOwner: true,
		Rules:    []c.PeerPolicyEntry{{From: d.machineID, Tools: []string{c.ToolConsoleExec}}},
		IssuedAt: clk.Now(),
	})
	d.applyRemotePeerPolicies([]c.PeerPolicyManifest{pRev2}, map[c.MachineID]c.UserID{peerID: peerOwner}, map[c.MachineID]ed25519.PublicKey{peerID: pub1})

	status := d.PeerPolicyStatus()
	if len(status.CachedPeers) != 1 || status.CachedPeers[0].Manifest.Revision != 2 {
		t.Fatalf("expected cached peer rev2, got %+v", status.CachedPeers)
	}

	// Reject rollback (rev1).
	pRev1, _ := c.SignPeerPolicy(priv1, c.PeerPolicyManifest{
		Machine: peerID, Revision: 1, AllowSameOwner: false, IssuedAt: clk.Now(),
	})
	d.applyRemotePeerPolicies([]c.PeerPolicyManifest{pRev1}, nil, nil)
	if got := d.PeerPolicyStatus().CachedPeers[0].Manifest.Revision; got != 2 {
		t.Fatalf("rollback accepted: got rev %d", got)
	}

	// Reject key substitution (rev3 signed by priv2).
	pWrongKey, _ := c.SignPeerPolicy(priv2, c.PeerPolicyManifest{
		Machine: peerID, Revision: 3, AllowSameOwner: true, IssuedAt: clk.Now(),
	})
	d.applyRemotePeerPolicies([]c.PeerPolicyManifest{pWrongKey}, nil, nil)
	if got := d.PeerPolicyStatus().CachedPeers[0].Manifest.Revision; got != 2 {
		t.Fatalf("key swap accepted: got rev %d", got)
	}

	// Reject mTLS key mismatch even with matching manifest signer.
	pRev3Good, _ := c.SignPeerPolicy(priv1, c.PeerPolicyManifest{
		Machine: peerID, Revision: 3, AllowSameOwner: true, IssuedAt: clk.Now(),
	})
	d.applyRemotePeerPolicies([]c.PeerPolicyManifest{pRev3Good}, nil, map[c.MachineID]ed25519.PublicKey{peerID: pub2})
	if got := d.PeerPolicyStatus().CachedPeers[0].Manifest.Revision; got != 2 {
		t.Fatalf("mTLS pubkey mismatch accepted: got rev %d", got)
	}

	// Valid rev3 with matching mTLS pubkey accepted.
	d.applyRemotePeerPolicies([]c.PeerPolicyManifest{pRev3Good}, nil, map[c.MachineID]ed25519.PublicKey{peerID: pub1})
	if got := d.PeerPolicyStatus().CachedPeers[0].Manifest.Revision; got != 3 {
		t.Fatalf("valid rev3 rejected: got rev %d", got)
	}
}

func TestDaemonLoopbackPeerPolicyAuthAndNoWriteMCP(t *testing.T) {
	clk := fakes.NewClock()
	wd := t.TempDir()
	d := New(Config{
		WorkDir:   wd,
		MachineID: c.NewMachineID(),
		Owner:     c.NewUserID(),
		Clock:     clk,
		Provider:  "script",
	}, wsclient.NewInMemory(clk))
	stop, err := d.startMCPServer()
	if err != nil {
		t.Fatal(err)
	}
	defer stop()

	ep, sec := d.LocalMCPEndpoint()
	base := strings.TrimSuffix(ep, "/mcp/local")

	// Without secret -> 401.
	reqNoAuth, _ := http.NewRequest(http.MethodGet, base+"/local/peer-policy", nil)
	respNoAuth, err := http.DefaultClient.Do(reqNoAuth)
	if err != nil {
		t.Fatal(err)
	}
	respNoAuth.Body.Close()
	if respNoAuth.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 without local.secret, got %d", respNoAuth.StatusCode)
	}

	// With secret -> 200.
	reqAuth, _ := http.NewRequest(http.MethodGet, base+"/local/peer-policy", nil)
	reqAuth.Header.Set("Authorization", "Bearer "+sec)
	respAuth, err := http.DefaultClient.Do(reqAuth)
	if err != nil {
		t.Fatal(err)
	}
	respAuth.Body.Close()
	if respAuth.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 with local.secret, got %d", respAuth.StatusCode)
	}

	// Confirm MCP tools/list exposes ZERO peer-policy write tools.
	rec := httptest.NewRecorder()
	reqMCP := httptest.NewRequest(http.MethodPost, ep, bytes.NewBufferString(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`))
	reqMCP.Header.Set("Authorization", "Bearer "+sec)
	d.handleMCPLocal(rec, reqMCP)
	if strings.Contains(rec.Body.String(), "peer_rule") || strings.Contains(rec.Body.String(), "peer_policy") || strings.Contains(rec.Body.String(), "grant_peer") {
		t.Fatalf("MCP tools/list must never expose peer policy write tools: %s", rec.Body.String())
	}
	_ = time.Second
}

func TestDaemonTamperedStartupPolicyFailsClosedWithoutOverwrite(t *testing.T) {
	clk := fakes.NewClock()
	wd := t.TempDir()
	alice := c.NewUserID()
	mSelf := c.NewMachineID()
	mSameOwner := c.NewMachineID()

	// Write a tampered peer_policy.json before daemon starts.
	tampered := []byte(`{"version":1,"machine":"` + string(mSelf) + `","pub_key":"AAAA","revision":1,"allow_same_owner":true,"rules":[]}`)
	polPath := filepath.Join(wd, PeerPolicyFileName)
	if err := os.WriteFile(polPath, tampered, 0o600); err != nil {
		t.Fatal(err)
	}

	d := New(Config{
		WorkDir:   wd,
		MachineID: mSelf,
		Owner:     alice,
		Clock:     clk,
		Provider:  "script",
	}, wsclient.NewInMemory(clk))

	d.applyRemotePeerPolicies(nil, map[c.MachineID]c.UserID{mSameOwner: alice}, nil)

	// ensureLocalPeerPolicy must refuse to overwrite the tampered file.
	if _, err := d.ensureLocalPeerPolicy(); !c.IsCode(err, c.CodeUnauthenticated) {
		t.Fatalf("expected CodeUnauthenticated from ensureLocalPeerPolicy on tampered startup file, got %v", err)
	}
	afterRaw, err := os.ReadFile(polPath)
	if err != nil || !bytes.Equal(afterRaw, tampered) {
		t.Fatalf("daemon overwrote tampered peer_policy.json: err=%v raw=%s", err, string(afterRaw))
	}
	// Inbound call must fail closed even from same-owner peer.
	if err := d.authorizeInboundPeer(mSameOwner, c.ToolConsoleExec); !c.IsCode(err, c.CodeDenied) {
		t.Fatalf("expected CodeDenied on tampered startup policy, got %v", err)
	}
	if ok, _ := d.peerHasAnyAccess(mSameOwner); ok {
		t.Fatal("peerHasAnyAccess must return false when local policy is tampered")
	}
}

func TestDaemonCommandBlacklistEnforcement(t *testing.T) {
	ctx := context.Background()
	clk := fakes.NewClock()
	wd := t.TempDir()
	alice := c.NewUserID()
	bob := c.NewUserID()
	mSelf := c.NewMachineID()
	mPeer := c.NewMachineID()

	d := New(Config{
		WorkDir:   wd,
		MachineID: mSelf,
		Owner:     alice,
		Clock:     clk,
		Provider:  "script",
	}, wsclient.NewInMemory(clk))
	d.applyRemotePeerPolicies(nil, map[c.MachineID]c.UserID{mPeer: bob}, nil)

	if _, err := d.UpdateLocalPeerPolicy(ctx, func(m *c.PeerPolicyManifest) {
		m.DeniedCommands = []string{"rm -rf", "shutdown"}
		m.Rules = []c.PeerPolicyEntry{
			{
				From:           mPeer,
				Tools:          []string{c.ToolConsoleExec, c.ToolConsoleOpen, c.ToolConsoleWrite},
				DeniedCommands: []string{"git push --force"},
			},
		}
	}); err != nil {
		t.Fatalf("UpdateLocalPeerPolicy: %v", err)
	}

	// Authorized peer can run safe command via console_exec.
	if _, err := d.execLocalTool(ctx, nil, c.RoleSubagent, mPeer, c.ToolConsoleExec, json.RawMessage(`{"command":"echo ok"}`)); err != nil {
		t.Fatalf("expected safe console_exec allowed, got: %v", err)
	}
	// Authorized peer is STILL blocked by global and per-peer command prefix blacklists.
	for _, cmd := range []string{
		"rm -rf /tmp/nonexistent",
		"echo hi && shutdown -h now",
		"GIT PUSH --FORCE origin main",
	} {
		raw, _ := json.Marshal(c.ConsoleExecArgs{Command: cmd})
		if _, err := d.execLocalTool(ctx, nil, c.RoleSubagent, mPeer, c.ToolConsoleExec, raw); !c.IsCode(err, c.CodeDenied) {
			t.Fatalf("expected CodeDenied for %q, got: %v", cmd, err)
		}
	}
	// Self-call is NOT blocked by peer command blacklist.
	if err := d.authorizeInboundPeerCommand(mSelf, "rm -rf /tmp/self"); err != nil {
		t.Fatalf("self-call must not be blocked: %v", err)
	}
	// console_open shell check blocks denied shell prefix.
	if _, err := d.toolConsoleOpen(ctx, nil, mPeer, json.RawMessage(`{"shell":"shutdown"}`)); !c.IsCode(err, c.CodeDenied) {
		t.Fatalf("expected CodeDenied for blocked console_open shell, got: %v", err)
	}
	// Line-buffered console filter catches split-chunk commands and handles backspace/Ctrl+C.
	dc := &daemonConsole{}
	check := func(cmd string) error { return d.authorizeInboundPeerCommand(mPeer, cmd) }
	if err := dc.filterCommandInput([]byte("rm "), check); err != nil {
		t.Fatalf("partial prefix before newline should buffer: %v", err)
	}
	if err := dc.filterCommandInput([]byte("-rf /tmp\n"), check); !c.IsCode(err, c.CodeDenied) {
		t.Fatalf("split-chunk denied command must be blocked on newline, got: %v", err)
	}
	if err := dc.filterCommandInput([]byte("rm -rf\x03echo safe\n"), check); err != nil {
		t.Fatalf("Ctrl+C should clear pending line before safe command: %v", err)
	}
	if err := dc.filterCommandInput([]byte("shutdownx\x7f\n"), check); !c.IsCode(err, c.CodeDenied) {
		t.Fatalf("backspace yielding blocked prefix must be denied, got: %v", err)
	}

	// Default cross-owner agent CLI restriction: bob cannot run agy/codex in terminal,
	// while alice's own same-owner machine can.
	mSameOwner := c.NewMachineID()
	d.applyRemotePeerPolicies(nil, map[c.MachineID]c.UserID{mSameOwner: alice}, nil)
	if err := d.authorizeInboundPeerCommand(mPeer, `agy -p "hi"`); !c.IsCode(err, c.CodeDenied) {
		t.Fatalf("expected cross-owner agy blocked by default, got: %v", err)
	}
	if err := d.authorizeInboundPeerCommand(mPeer, `codex exec "test"`); !c.IsCode(err, c.CodeDenied) {
		t.Fatalf("expected cross-owner codex blocked by default, got: %v", err)
	}
	if err := d.authorizeInboundPeerCommand(mSameOwner, `agy -p "hi"`); err != nil {
		t.Fatalf("expected same-owner agy allowed by default, got: %v", err)
	}
}
