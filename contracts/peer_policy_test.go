package contracts

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"strings"
	"testing"
	"time"
)

func TestPeerPolicySignVerifyAndTamper(t *testing.T) {
	pubA, privA, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	pubB, privB, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	midA := NewMachineID()
	midB := NewMachineID()
	now := time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)
	exp := now.Add(time.Hour)

	if err := VerifyMachineKeyProof(pubA, SignMachineKeyProof(privA)); err != nil {
		t.Fatalf("VerifyMachineKeyProof valid: %v", err)
	}
	if err := VerifyMachineKeyProof(pubB, SignMachineKeyProof(privA)); !IsCode(err, CodeUnauthenticated) {
		t.Fatalf("expected CodeUnauthenticated for mismatched key proof, got %v", err)
	}

	m1, err := SignPeerPolicy(privA, PeerPolicyManifest{
		Machine:        midA,
		Revision:       3,
		AllowSameOwner: true,
		Rules: []PeerPolicyEntry{
			{From: midB, Tools: []string{ToolWorkspaceDiff, ToolConsoleExec, ToolConsoleExec}, ExpiresAt: &exp},
		},
		IssuedAt: now,
	})
	if err != nil {
		t.Fatalf("SignPeerPolicy: %v", err)
	}
	m2, err := SignPeerPolicy(privA, PeerPolicyManifest{
		Machine:        midA,
		Revision:       3,
		AllowSameOwner: true,
		Rules: []PeerPolicyEntry{
			{From: midB, Tools: []string{ToolConsoleExec, ToolWorkspaceDiff}, ExpiresAt: &exp},
		},
		IssuedAt: now,
	})
	if err != nil {
		t.Fatalf("SignPeerPolicy reorder: %v", err)
	}
	if !EqualPeerPolicy(m1, m2) {
		t.Fatal("canonicalization must be invariant to tool order and duplicates")
	}

	cases := []struct {
		name     string
		mutate   func(*PeerPolicyManifest)
		wantMach MachineID
		pinPub   ed25519.PublicKey
		minRev   uint64
		wantCode Code
	}{
		{"valid", func(*PeerPolicyManifest) {}, midA, pubA, 3, ""},
		{"wrong_machine", func(*PeerPolicyManifest) {}, midB, pubA, 1, CodeDenied},
		{"wrong_pinned_key", func(*PeerPolicyManifest) {}, midA, pubB, 1, CodeUnauthenticated},
		{"rollback", func(*PeerPolicyManifest) {}, midA, pubA, 4, CodeConflict},
		{"tampered_tools", func(m *PeerPolicyManifest) { m.Rules[0].Tools = []string{"*"} }, midA, pubA, 1, CodeUnauthenticated},
		{"tampered_default", func(m *PeerPolicyManifest) { m.AllowSameOwner = false }, midA, pubA, 1, CodeUnauthenticated},
		{"tampered_sig", func(m *PeerPolicyManifest) { m.Signature[0] ^= 1 }, midA, pubA, 1, CodeUnauthenticated},
		{"zero_revision", func(m *PeerPolicyManifest) { m.Revision = 0 }, midA, pubA, 1, CodeInvalidArgument},
		{"wrong_version", func(m *PeerPolicyManifest) { m.Version = 99 }, midA, pubA, 1, CodeInvalidArgument},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cp := ClonePeerPolicy(m1)
			tc.mutate(&cp)
			err := VerifyPeerPolicy(cp, tc.wantMach, tc.pinPub, tc.minRev)
			if tc.wantCode == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
			} else if !IsCode(err, tc.wantCode) {
				t.Fatalf("expected %s, got %v", tc.wantCode, err)
			}
		})
	}

	// Ensure wrong signer cannot forge for midA with midB's key when pubA is pinned.
	forged, err := SignPeerPolicy(privB, PeerPolicyManifest{Machine: midA, Revision: 4, IssuedAt: now})
	if err != nil {
		t.Fatal(err)
	}
	if err := VerifyPeerPolicy(forged, midA, pubA, 1); !IsCode(err, CodeUnauthenticated) {
		t.Fatalf("expected CodeUnauthenticated for forged signer, got %v", err)
	}
	// Duplicate caller entries rejected.
	if _, err := SignPeerPolicy(privA, PeerPolicyManifest{
		Machine:  midA,
		Revision: 1,
		Rules: []PeerPolicyEntry{
			{From: midB, Tools: []string{ToolConsoleExec}},
			{From: midB, Tools: []string{ToolWorkspaceDiff}},
		},
		IssuedAt: now,
	}); !IsCode(err, CodeInvalidArgument) {
		t.Fatalf("expected CodeInvalidArgument for duplicate From entry, got %v", err)
	}
	// Verify canonical bytes carry domain separator.
	raw, err := m1.CanonicalBytes()
	if err != nil || !bytes.HasPrefix(raw, []byte(peerPolicyDomainPrefix)) {
		t.Fatalf("canonical bytes missing domain prefix: err=%v", err)
	}
}

func TestEvaluatePeerPolicyAndDualAuth(t *testing.T) {
	alice := User{ID: NewUserID(), Name: "alice", Role: RoleMember}
	bob := User{ID: NewUserID(), Name: "bob", Role: RoleMember}
	mA1 := Machine{ID: NewMachineID(), Owner: alice.ID, Tools: LocalTools}
	mA2 := Machine{ID: NewMachineID(), Owner: alice.ID, Tools: LocalTools}
	mB := Machine{ID: NewMachineID(), Owner: bob.ID, Shared: true, Tools: LocalTools}

	now := time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)
	past := now.Add(-time.Minute)
	future := now.Add(time.Minute)

	_, privA2, _ := ed25519.GenerateKey(rand.Reader)
	_, privB, _ := ed25519.GenerateKey(rand.Reader)

	// Same owner default allow (no manifest).
	if !EvaluatePeerPolicy(mA1, mA2, nil, ToolConsoleExec, now) {
		t.Fatal("same-owner default allow failed")
	}
	// Cross owner default deny (no manifest).
	if EvaluatePeerPolicy(mA1, mB, nil, ToolConsoleExec, now) {
		t.Fatal("cross-owner must deny by default")
	}

	// Same-owner explicitly denied via empty Tools list.
	blockA1, _ := SignPeerPolicy(privA2, PeerPolicyManifest{
		Machine: mA2.ID, Revision: 1, AllowSameOwner: true,
		Rules: []PeerPolicyEntry{{From: mA1.ID, Tools: []string{}}}, IssuedAt: now,
	})
	if EvaluatePeerPolicy(mA1, mA2, &blockA1, ToolConsoleExec, now) {
		t.Fatal("explicit empty Tools entry must deny same-owner peer")
	}
	if blockA1.AllowsPeerAny(mA1.ID, true, now) {
		t.Fatal("AllowsPeerAny must be false for explicit deny")
	}

	// Strict zero-trust AllowSameOwner=false.
	strictA2, _ := SignPeerPolicy(privA2, PeerPolicyManifest{
		Machine: mA2.ID, Revision: 2, AllowSameOwner: false, IssuedAt: now,
	})
	if EvaluatePeerPolicy(mA1, mA2, &strictA2, ToolConsoleExec, now) {
		t.Fatal("AllowSameOwner=false must deny unlisted same-owner peer")
	}

	// Cross-owner explicit grant with expiry.
	grantB, _ := SignPeerPolicy(privB, PeerPolicyManifest{
		Machine: mB.ID, Revision: 1, AllowSameOwner: true,
		Rules: []PeerPolicyEntry{{From: mA1.ID, Tools: []string{ToolConsoleExec}, ExpiresAt: &future}}, IssuedAt: now,
	})
	if err := AuthorizeCall(CallContext{
		OnBehalfOf: alice, Caller: mA1, Target: mB, Tool: ToolConsoleExec, TargetPolicy: &grantB, Now: now,
	}); err != nil {
		t.Fatalf("expected cross-owner granted call allowed: %v", err)
	}
	// Ungranted tool denied.
	if !IsCode(AuthorizeCall(CallContext{
		OnBehalfOf: alice, Caller: mA1, Target: mB, Tool: ToolAgentSpawn, TargetPolicy: &grantB, Now: now,
	}), CodeDenied) {
		t.Fatal("ungranted tool must be denied")
	}
	// Expired entry denied.
	expiredB, _ := SignPeerPolicy(privB, PeerPolicyManifest{
		Machine: mB.ID, Revision: 2, AllowSameOwner: true,
		Rules: []PeerPolicyEntry{{From: mA1.ID, Tools: []string{"*"}, ExpiresAt: &past}}, IssuedAt: now,
	})
	if !IsCode(AuthorizeCall(CallContext{
		OnBehalfOf: alice, Caller: mA1, Target: mB, Tool: ToolConsoleExec, TargetPolicy: &expiredB, Now: now,
	}), CodeDenied) {
		t.Fatal("expired rule must be denied")
	}
	// Dual auth: even with "*" target policy, non-dispatcher user cannot call private machine.
	mBPrivate := mB
	mBPrivate.Shared = false
	wildcardB, _ := SignPeerPolicy(privB, PeerPolicyManifest{
		Machine: mBPrivate.ID, Revision: 3, AllowSameOwner: true,
		Rules: []PeerPolicyEntry{{From: mA1.ID, Tools: []string{"*"}}}, IssuedAt: now,
	})
	if !IsCode(AuthorizeCall(CallContext{
		OnBehalfOf: alice, Caller: mA1, Target: mBPrivate, Tool: ToolConsoleExec, TargetPolicy: &wildcardB, Now: now,
	}), CodeDenied) {
		t.Fatal("peer policy must not bypass CanDispatch")
	}
	if !IsCode(AuthorizeTransferWithPolicy(mA1, mBPrivate, alice, &wildcardB, nil, now), CodeDenied) {
		t.Fatal("peer policy must not bypass CanDispatch on file transfer")
	}
	if err := AuthorizeTransferWithPolicy(mA1, mB, alice, &wildcardB, nil, now); err != nil {
		t.Fatalf("expected wildcard transfer allowed on shared machine: %v", err)
	}
}

func TestPeerPolicyDeniedCommandsPrefixAndTamper(t *testing.T) {
	pubA, privA, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	midA := NewMachineID()
	midB := NewMachineID()
	midC := NewMachineID()
	now := time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)

	// Signed manifest with global + per-peer denied prefixes.
	m, err := SignPeerPolicy(privA, PeerPolicyManifest{
		Machine:        midA,
		Revision:       2,
		AllowSameOwner: true,
		DeniedCommands: []string{"  RM  -rf ", "Shutdown", "rm -rf"},
		Rules: []PeerPolicyEntry{
			{
				From:           midB,
				Tools:          []string{ToolConsoleExec, ToolConsoleWrite},
				DeniedCommands: []string{"Git Push --Force", "Remove-Item"},
			},
		},
		IssuedAt: now,
	})
	if err != nil {
		t.Fatalf("SignPeerPolicy: %v", err)
	}
	if err := VerifyPeerPolicy(m, midA, pubA, 2); err != nil {
		t.Fatalf("VerifyPeerPolicy: %v", err)
	}
	if len(m.DeniedCommands) != 2 || m.DeniedCommands[0] != "rm -rf" || m.DeniedCommands[1] != "shutdown" {
		t.Fatalf("unexpected normalized global denied commands: %v", m.DeniedCommands)
	}

	// Tampering with DeniedCommands invalidates signature.
	tampered := ClonePeerPolicy(m)
	tampered.DeniedCommands = nil
	if !IsCode(VerifyPeerPolicy(tampered, midA, pubA, 1), CodeUnauthenticated) {
		t.Fatal("clearing DeniedCommands must break signature")
	}

	// Prefix matching cases.
	for _, tc := range []struct {
		caller  MachineID
		cmd     string
		blocked bool
		prefix  string
	}{
		{midB, "rm -rf /tmp/foo", true, "rm -rf"},
		{midB, "RM   -RF /", true, "rm -rf"},
		{midB, "echo ok && rm -rf /tmp", true, "rm -rf"},
		{midB, "ls; shutdown -h now", true, "shutdown"},
		{midB, "git push --force origin main", true, "git push --force"},
		{midB, "Remove-Item -Recurse C:\\temp", true, "remove-item"},
		{midC, "git push --force origin main", false, ""}, // per-peer rule only applies to midB
		{midC, "rm -rf /tmp", true, "rm -rf"},             // global applies to midC
		{midC, "shutdown2 status", false, ""},             // word boundary prevents false positive
		{midA, "rm -rf /tmp/local", false, ""},            // self-call never blocked
	} {
		prefix, blocked := EvaluatePeerCommand(tc.caller, midA, &m, tc.cmd)
		if blocked != tc.blocked || prefix != tc.prefix {
			t.Errorf("EvaluatePeerCommand(%s, %q) = (%q, %v), want (%q, %v)",
				tc.caller, tc.cmd, prefix, blocked, tc.prefix, tc.blocked)
		}
	}

	// Single-word prefix "rm" matches "rm foo" and "rm" but NOT "rmdir foo".
	if p, blocked := MatchDeniedCommandPrefix("rm foo", []string{"rm"}); !blocked || p != "rm" {
		t.Fatalf("expected rm blocked, got (%q, %v)", p, blocked)
	}
	if _, blocked := MatchDeniedCommandPrefix("rmdir foo", []string{"rm"}); blocked {
		t.Fatal("rm prefix must not falsely block rmdir")
	}

	// Validation: empty prefix rejected.
	if _, err := SignPeerPolicy(privA, PeerPolicyManifest{
		Machine:        midA,
		Revision:       1,
		DeniedCommands: []string{"   "},
		IssuedAt:       now,
	}); !IsCode(err, CodeInvalidArgument) {
		t.Fatalf("expected CodeInvalidArgument for blank prefix, got %v", err)
	}
}

func TestPeerPolicyCrossOwnerAgentCLIRestriction(t *testing.T) {
	pubA, privA, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	alice := UserID("usr_alice")
	bob := UserID("usr_bob")
	target := Machine{ID: NewMachineID(), Owner: alice}
	sameOwner := Machine{ID: NewMachineID(), Owner: alice}
	crossDefault := Machine{ID: NewMachineID(), Owner: bob}
	crossAllowed := Machine{ID: NewMachineID(), Owner: bob}
	now := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)

	m, err := SignPeerPolicy(privA, PeerPolicyManifest{
		Machine:        target.ID,
		Revision:       1,
		AllowSameOwner: true,
		DeniedCommands: []string{"gemini"},
		Rules: []PeerPolicyEntry{
			{From: crossDefault.ID, Tools: []string{ToolConsoleExec}},
			{From: crossAllowed.ID, Tools: []string{ToolConsoleExec}, AllowAgentCLI: true},
		},
		IssuedAt: now,
	})
	if err != nil {
		t.Fatalf("SignPeerPolicy: %v", err)
	}
	if err := VerifyPeerPolicy(m, target.ID, pubA, 1); err != nil {
		t.Fatalf("VerifyPeerPolicy: %v", err)
	}

	// Tampering with AllowAgentCLI breaks signature.
	tampered := ClonePeerPolicy(m)
	tampered.Rules[0].AllowAgentCLI = !tampered.Rules[0].AllowAgentCLI
	if !IsCode(VerifyPeerPolicy(tampered, target.ID, pubA, 1), CodeUnauthenticated) {
		t.Fatal("flipping AllowAgentCLI must invalidate signature")
	}

	// Cross-owner peer without AllowAgentCLI is blocked from direct/path/wrapped agent CLIs.
	for _, cmd := range []string{
		`agy -p "hi"`,
		`codex exec "fix bug"`,
		`C:\Users\alice\AppData\Local\Programs\claude.exe -p hi`,
		`& 'C:\Tools\opencode.cmd' run test`,
		`echo ok && "/usr/local/bin/claude" --version`,
		`powershell -Command "agy -p hi"`,
		`cmd /c codex`,
		`bash -c 'env FOO=1 claude -p hi'`,
		`my-custom-agent -p hi`,
	} {
		reason, blocked := EvaluatePeerTerminalCommand(crossDefault, target, &m, cmd, []string{"my-custom-agent"})
		if !blocked || !strings.Contains(reason, "cross-owner") {
			t.Errorf("cross-owner command %q should be blocked, got (%q, %v)", cmd, reason, blocked)
		}
	}

	// Non-invocation mentions must NOT false-positive.
	for _, cmd := range []string{
		`echo agy`,
		`git log --grep=claude`,
		`ls ~/.codex`,
	} {
		if reason, blocked := EvaluatePeerTerminalCommand(crossDefault, target, &m, cmd, nil); blocked {
			t.Errorf("safe command %q falsely blocked: %s", cmd, reason)
		}
	}

	// Same-owner peer is allowed to invoke agent CLIs by default (unless explicitly blacklisted).
	if reason, blocked := EvaluatePeerTerminalCommand(sameOwner, target, &m, `agy -p "hi"`, nil); blocked {
		t.Errorf("same-owner agy should be allowed, got: %s", reason)
	}
	if _, blocked := EvaluatePeerTerminalCommand(sameOwner, target, &m, `gemini -p "hi"`, nil); !blocked {
		t.Error("explicit DeniedCommands must still block same-owner peer")
	}

	// Cross-owner peer with explicit AllowAgentCLI can invoke agy, but DeniedCommands still wins.
	if reason, blocked := EvaluatePeerTerminalCommand(crossAllowed, target, &m, `agy -p "hi"`, nil); blocked {
		t.Errorf("cross-owner with AllowAgentCLI should allow agy, got: %s", reason)
	}
	if _, blocked := EvaluatePeerTerminalCommand(crossAllowed, target, &m, `gemini -p "hi"`, nil); !blocked {
		t.Error("explicit DeniedCommands must override AllowAgentCLI")
	}

	// Even with nil manifest, cross-owner agent CLI is blocked by default.
	if _, blocked := EvaluatePeerTerminalCommand(crossDefault, target, nil, `codex -p hi`, nil); !blocked {
		t.Error("cross-owner agent CLI must be blocked even with nil manifest")
	}
	// Unknown owner fails closed as cross-owner.
	unknownOwner := Machine{ID: NewMachineID()}
	if _, blocked := EvaluatePeerTerminalCommand(unknownOwner, target, nil, `claude -p hi`, nil); !blocked {
		t.Error("unknown-owner caller must be treated as cross-owner for agent CLI guard")
	}
	// Self-call is never blocked.
	if _, blocked := EvaluatePeerTerminalCommand(target, target, &m, `gemini -p hi`, nil); blocked {
		t.Error("self-call must never be blocked")
	}
}
