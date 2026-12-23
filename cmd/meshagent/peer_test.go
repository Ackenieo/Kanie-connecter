package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/machine/daemon"
)

func TestMeshagentPeerCLIAndTamperVerify(t *testing.T) {
	ctx := context.Background()
	wd := t.TempDir()
	selfID := c.NewMachineID()
	peerA := c.NewMachineID()
	peerB := c.NewMachineID()

	var out bytes.Buffer
	if err := runPeerCmd(ctx, []string{"grant", "-workdir", wd, "-machine", string(selfID), "-from", string(peerA), "-tools", "console_exec,file_transfer", "-expires", "2h"}, &out); err != nil {
		t.Fatalf("peer grant: %v", err)
	}
	if !strings.Contains(out.String(), "rev=1") || !strings.Contains(out.String(), "synced=pending") {
		t.Fatalf("unexpected grant output: %s", out.String())
	}

	out.Reset()
	if err := runPeerCmd(ctx, []string{"revoke", "-workdir", wd, "-machine", string(selfID), "-from", string(peerB), "-deny"}, &out); err != nil {
		t.Fatalf("peer revoke -deny: %v", err)
	}
	if !strings.Contains(out.String(), "rev=2") || !strings.Contains(out.String(), "action=denied") {
		t.Fatalf("unexpected revoke output: %s", out.String())
	}

	out.Reset()
	if err := runPeerCmd(ctx, []string{"set-default", "-workdir", wd, "-machine", string(selfID), "-same-owner=false"}, &out); err != nil {
		t.Fatalf("peer set-default: %v", err)
	}
	if !strings.Contains(out.String(), "allow_same_owner=false") {
		t.Fatalf("unexpected set-default output: %s", out.String())
	}

	out.Reset()
	if err := runPeerCmd(ctx, []string{"list", "-workdir", wd, "-machine", string(selfID)}, &out); err != nil {
		t.Fatalf("peer list: %v", err)
	}
	if !strings.Contains(out.String(), string(peerA)) || !strings.Contains(out.String(), "(denied)") {
		t.Fatalf("unexpected list output: %s", out.String())
	}

	out.Reset()
	if err := runPeerCmd(ctx, []string{"verify", "-workdir", wd, "-machine", string(selfID)}, &out); err != nil {
		t.Fatalf("peer verify: %v", err)
	}
	if !strings.Contains(out.String(), "local=ok") {
		t.Fatalf("unexpected verify output: %s", out.String())
	}

	// Tamper a field on disk; verify must fail with CodeUnauthenticated.
	polPath := filepath.Join(wd, daemon.PeerPolicyFileName)
	raw, err := os.ReadFile(polPath)
	if err != nil {
		t.Fatal(err)
	}
	var m c.PeerPolicyManifest
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	m.AllowSameOwner = true
	bad, _ := json.Marshal(m)
	if err := os.WriteFile(polPath, bad, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := runPeerCmd(ctx, []string{"verify", "-workdir", wd, "-machine", string(selfID)}, &out); !c.IsCode(err, c.CodeUnauthenticated) {
		t.Fatalf("expected CodeUnauthenticated after tampering, got %v", err)
	}
}

func TestMeshagentPeerLiveReload(t *testing.T) {
	ctx := context.Background()
	wd := t.TempDir()
	selfID := c.NewMachineID()
	peerA := c.NewMachineID()

	const wantSecret = "local_sec_test_123"
	var gotAuth string
	var gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{}`))
	}))
	defer srv.Close()

	if err := os.WriteFile(filepath.Join(wd, "local.endpoint"), []byte(srv.URL+"/mcp/local\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wd, "local.secret"), []byte(wantSecret+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	var out bytes.Buffer
	if err := runPeerCmd(ctx, []string{"grant", "-workdir", wd, "-machine", string(selfID), "-from", string(peerA), "-tools", "console_exec"}, &out); err != nil {
		t.Fatalf("peer grant live reload: %v", err)
	}
	if !strings.Contains(out.String(), "synced=live") {
		t.Fatalf("expected synced=live, got %s", out.String())
	}
	if gotPath != "/local/peer-policy/reload" || gotAuth != "Bearer "+wantSecret {
		t.Fatalf("unexpected reload request path=%q auth=%q", gotPath, gotAuth)
	}
}

func TestMeshagentPeerDeniedCommandsCLI(t *testing.T) {
	ctx := context.Background()
	wd := t.TempDir()
	selfID := c.NewMachineID()
	peerA := c.NewMachineID()

	var out bytes.Buffer
	if err := runPeerCmd(ctx, []string{"grant", "-workdir", wd, "-machine", string(selfID), "-from", string(peerA), "-tools", "console_exec", "-deny-cmds", "git push --force", "-allow-agent-cli"}, &out); err != nil {
		t.Fatalf("peer grant with -deny-cmds: %v", err)
	}
	out.Reset()
	if err := runPeerCmd(ctx, []string{"deny-cmd", "-workdir", wd, "-machine", string(selfID), "-cmd", "RM -RF,shutdown"}, &out); err != nil {
		t.Fatalf("peer deny-cmd global: %v", err)
	}
	out.Reset()
	if err := runPeerCmd(ctx, []string{"deny-cmd", "-workdir", wd, "-machine", string(selfID), "-from", string(peerA), "-cmd", "remove-item"}, &out); err != nil {
		t.Fatalf("peer deny-cmd per-peer: %v", err)
	}
	out.Reset()
	if err := runPeerCmd(ctx, []string{"allow-cmd", "-workdir", wd, "-machine", string(selfID), "-cmd", "shutdown"}, &out); err != nil {
		t.Fatalf("peer allow-cmd global: %v", err)
	}
	out.Reset()
	if err := runPeerCmd(ctx, []string{"list", "-workdir", wd, "-machine", string(selfID)}, &out); err != nil {
		t.Fatalf("peer list: %v", err)
	}
	got := out.String()
	if !strings.Contains(got, "denied_commands=rm -rf") || strings.Contains(got, "shutdown") {
		t.Fatalf("unexpected global denied_commands in list: %s", got)
	}
	if !strings.Contains(got, "denied_commands=git push --force,remove-item") || !strings.Contains(got, "allow_agent_cli=true") {
		t.Fatalf("unexpected per-peer denied_commands/allow_agent_cli in list: %s", got)
	}
	out.Reset()
	if err := runPeerCmd(ctx, []string{"verify", "-workdir", wd, "-machine", string(selfID)}, &out); err != nil {
		t.Fatalf("peer verify: %v", err)
	}
	if !strings.Contains(out.String(), "local=ok") {
		t.Fatalf("unexpected verify output: %s", out.String())
	}
}
