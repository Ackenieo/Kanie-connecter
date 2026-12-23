package main

import (
	"bytes"
	"context"
	"encoding/json"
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
