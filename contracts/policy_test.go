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
		deniedFT := ma2
		deniedFT.DeniedTools = []string{"file_transfer"}
		if !IsCode(AuthorizeTransfer(ma, deniedFT, alice, nil), CodeDenied) {
			t.Fatal("file_transfer denied tool must reject transfer")
		}
		deniedAll := ma2
		deniedAll.DeniedTools = []string{"*"}
		if !IsCode(AuthorizeTransfer(ma, deniedAll, alice, nil), CodeDenied) {
			t.Fatal("wildcard denied tools must reject transfer")
		}
	})

	t.Run("project_and_tool_isolation", func(t *testing.T) {
		projA := NewProjectID()
		projB := NewProjectID()

		unrestricted := ma
		if !CanAccessProject(unrestricted, projA) || !CanAccessProject(unrestricted, projB) {
			t.Fatal("empty AllowedProjects should allow any project")
		}

		scoped := ma
		scoped.AllowedProjects = []ProjectID{projA}
		scoped.DeniedTools = []string{ToolConsoleExec}
		if !CanAccessProject(scoped, projA) || CanAccessProject(scoped, projB) || CanAccessProject(scoped, "") {
			t.Fatal("project isolation failed")
		}
		if !IsCode(CheckMachineProject(scoped, projB), CodeDenied) {
			t.Fatal("expected CodeDenied for disallowed project")
		}
		if ToolAllowedOnMachine(scoped, ToolConsoleExec) {
			t.Fatal("denied tool must not be allowed")
		}
		if !ToolAllowedOnMachine(scoped, ToolWorkspaceDiff) {
			t.Fatal("non-denied local tool should remain allowed")
		}

		allDenied := ma
		allDenied.DeniedTools = []string{"*"}
		if ToolAllowedOnMachine(allDenied, ToolWorkspaceDiff) {
			t.Fatal("wildcard DeniedTools should block all tools")
		}

		mb2 := mb
		mb2.Dispatchers = []UserID{alice.ID}
		mb2.AllowedProjects = []ProjectID{projA}
		mb2.DeniedTools = []string{ToolAgentSpawn}
		rule := PeerRule{From: ma.ID, To: mb2.ID, Tools: []string{"*"}}

		ok := CallContext{OnBehalfOf: alice, Caller: ma, Target: mb2, Project: projA, Tool: ToolConsoleExec, Peers: []PeerRule{rule}}
		if err := AuthorizeCall(ok); err != nil {
			t.Fatalf("allowed scoped call denied: %v", err)
		}

		crossProj := ok
		crossProj.Project = projB
		if !IsCode(AuthorizeCall(crossProj), CodeDenied) {
			t.Fatal("cross-project call should be denied")
		}

		deniedTool := ok
		deniedTool.Tool = ToolAgentSpawn
		if !IsCode(AuthorizeCall(deniedTool), CodeDenied) {
			t.Fatal("denied tool call should be denied even with wildcard peer rule")
		}

		revokedTarget := ok
		revokedTarget.Target.Revoked = true
		if !IsCode(AuthorizeCall(revokedTarget), CodeDenied) {
			t.Fatal("revoked target should be denied")
		}
	})
}
