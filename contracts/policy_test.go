package contracts

import "testing"

func TestPolicy(t *testing.T) {
	admin := User{ID: NewUserID(), Role: RoleAdmin}
	alice := User{ID: NewUserID(), Role: RoleMember}
	bob := User{ID: NewUserID(), Role: RoleMember}
	viewer := User{ID: NewUserID(), Role: RoleViewer}

	ma := Machine{ID: NewMachineID(), Owner: alice.ID, Tools: LocalTools}
	mb := Machine{ID: NewMachineID(), Owner: bob.ID, Tools: LocalTools}
	shared := Machine{ID: NewMachineID(), Owner: admin.ID, Shared: true, Tools: LocalTools}

	t.Run("dispatch", func(t *testing.T) {
		check := func(name string, got, want bool) {
			t.Helper()
			if got != want {
				t.Errorf("%s: got %v want %v", name, got, want)
			}
		}
		check("owner", CanDispatch(alice, ma), true)
		check("other member", CanDispatch(alice, mb), false)
		check("shared", CanDispatch(alice, shared), true)
		check("admin", CanDispatch(admin, mb), true)
		check("viewer shared", CanDispatch(viewer, shared), false)
		mb2 := mb
		mb2.Dispatchers = []UserID{alice.ID}
		check("dispatcher list", CanDispatch(alice, mb2), true)
		mr := ma
		mr.Revoked = true
		check("revoked", CanDispatch(alice, mr), false)
	})

	t.Run("submit quota", func(t *testing.T) {
		if err := CheckSubmit(alice, nil, 2, 3); err != nil {
			t.Fatal(err)
		}
		if !IsCode(CheckSubmit(alice, nil, 3, 3), CodeQuotaExceeded) {
			t.Fatal("quota not enforced")
		}
		if !IsCode(CheckSubmit(viewer, nil, 0, 3), CodeDenied) {
			t.Fatal("viewer submitted")
		}
		if !IsCode(CheckSubmit(alice, &mb, 0, 3), CodeDenied) {
			t.Fatal("pinned to foreign machine")
		}
	})

	t.Run("delegate depth", func(t *testing.T) {
		parent := Task{ID: NewTaskID(), State: TaskRunning, CreatedBy: alice.ID}
		if err := CheckDelegate(alice, parent, &shared); err != nil {
			t.Fatal(err)
		}
		child := parent
		child.Depth = 1
		if !IsCode(CheckDelegate(alice, child, &shared), CodeDenied) {
			t.Fatal("depth-1 delegated")
		}
		if !IsCode(CheckDelegate(alice, parent, &mb), CodeDenied) {
			t.Fatal("delegated to machine the human cannot use")
		}
	})

	t.Run("machine_call", func(t *testing.T) {
		mb2 := mb
		mb2.Dispatchers = []UserID{alice.ID}
		rule := PeerRule{From: ma.ID, To: mb2.ID, Tools: []string{ToolConsoleExec}}
		ok := CallContext{OnBehalfOf: alice, Caller: ma, Target: mb2, Tool: ToolConsoleExec, Peers: []PeerRule{rule}}
		if err := AuthorizeCall(ok); err != nil {
			t.Fatalf("allowed call denied: %v", err)
		}
		c := ok
		c.Peers = nil
		if !IsCode(AuthorizeCall(c), CodeDenied) {
			t.Error("missing peer rule allowed")
		}
		c = ok
		c.Tool = ToolAgentSpawn
		if !IsCode(AuthorizeCall(c), CodeDenied) {
			t.Error("tool outside rule allowed")
		}
		c = ok
		c.Hop = 1
		if !IsCode(AuthorizeCall(c), CodeDenied) {
			t.Error("transitive call allowed")
		}
		c = ok
		c.Target = mb // alice not a dispatcher: machine laundering must fail
		c.Peers = []PeerRule{{From: ma.ID, To: mb.ID, Tools: []string{"*"}}}
		if !IsCode(AuthorizeCall(c), CodeDenied) {
			t.Error("peer rule bypassed user permission")
		}
		c = ok
		c.Tool = "rm_everything"
		if !IsCode(AuthorizeCall(c), CodeNotFound) {
			t.Error("unknown tool not rejected")
		}
		// Same owner: one person's fleet needs no peer rule.
		ma2 := Machine{ID: NewMachineID(), Owner: alice.ID, Tools: LocalTools}
		same := CallContext{OnBehalfOf: alice, Caller: ma, Target: ma2, Tool: ToolConsoleExec}
		if err := AuthorizeCall(same); err != nil {
			t.Errorf("same-owner call denied: %v", err)
		}
		same.OnBehalfOf = bob // still needs the human to be allowed on target
		if !IsCode(AuthorizeCall(same), CodeDenied) {
			t.Error("same-owner reachability bypassed user permission")
		}
	})

	t.Run("confirm", func(t *testing.T) {
		task := Task{ID: NewTaskID(), CreatedBy: alice.ID}
		if !CanConfirm(alice, task, mb) || !CanConfirm(bob, task, mb) {
			t.Error("creator / machine owner must confirm")
		}
		if CanConfirm(admin, task, mb) {
			t.Error("admin must not approve on others' behalf")
		}
	})

	t.Run("transfer", func(t *testing.T) {
		ma2 := Machine{ID: NewMachineID(), Owner: alice.ID, Tools: LocalTools}
		if err := AuthorizeTransfer(ma, ma2, alice, nil); err != nil {
			t.Fatalf("same-owner transfer denied: %v", err)
		}
		if !IsCode(AuthorizeTransfer(ma, mb, alice, nil), CodeDenied) {
			t.Fatal("expected CodeDenied for cross-owner transfer without peer rule")
		}
		mbShared := mb
		mbShared.Dispatchers = []UserID{alice.ID}
		rule := PeerRule{From: ma.ID, To: mbShared.ID, Tools: []string{"file_transfer"}}
		if err := AuthorizeTransfer(ma, mbShared, alice, []PeerRule{rule}); err != nil {
			t.Fatalf("explicit peer rule transfer denied: %v", err)
		}
		revoked := ma2
		revoked.Revoked = true
		if !IsCode(AuthorizeTransfer(ma, revoked, alice, nil), CodeDenied) {
			t.Fatal("revoked target transfer must be denied")
		}
	})
}

func TestTeamLeadMemoryRBAC(t *testing.T) {
	topUser := &Task{ID: NewTaskID(), Depth: 0, Source: SourceUser}
	topLegacy := &Task{ID: NewTaskID(), Depth: 0}
	delegated := &Task{ID: NewTaskID(), Depth: 1, Source: SourceDelegate}
	delegatedByDepth := &Task{ID: NewTaskID(), Depth: 1}
	hookWorker := &Task{ID: NewTaskID(), Depth: 0, Source: SourceHookWorker}

	cases := []struct {
		name     string
		origin   CallOrigin
		task     *Task
		declared CallerRole
		wantRole CallerRole
		wantLead bool
	}{
		{"local_main", OriginLocal, nil, "", RoleTeamLead, true},
		{"local_escalate_ignored_still_lead", OriginLocal, nil, RoleTeamLead, RoleTeamLead, true},
		{"local_native_subagent_downgrades", OriginLocal, nil, RoleSubagent, RoleSubagent, false},
		{"local_hook_downgrade", OriginLocal, nil, RoleHookWorker, RoleHookWorker, false},
		{"task_top_user_is_lead", OriginTask, topUser, "", RoleTeamLead, true},
		{"task_top_legacy_is_lead", OriginTask, topLegacy, "", RoleTeamLead, true},
		{"task_top_subagent_header_downgrades", OriginTask, topUser, RoleSubagent, RoleSubagent, false},
		{"task_delegated_cannot_escalate", OriginTask, delegated, RoleTeamLead, RoleSubagent, false},
		{"task_depth1_cannot_escalate", OriginTask, delegatedByDepth, RoleTeamLead, RoleSubagent, false},
		{"task_hook_worker_cannot_escalate", OriginTask, hookWorker, RoleTeamLead, RoleHookWorker, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ResolveCallerRole(tc.origin, tc.task, tc.declared)
			if got != tc.wantRole {
				t.Fatalf("ResolveCallerRole() = %q, want %q", got, tc.wantRole)
			}
			if CanUseTeamLeadMemory(got) != tc.wantLead {
				t.Fatalf("CanUseTeamLeadMemory(%q) = %v, want %v", got, CanUseTeamLeadMemory(got), tc.wantLead)
			}
		})
	}
}
