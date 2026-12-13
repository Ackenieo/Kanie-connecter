package broker_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/coder/websocket"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

func TestLocalOriginCallActsAsOwner(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	alice, _ := env.dir.CreateUser(ctx, "alice", c.RoleMember)
	bob, _ := env.dir.CreateUser(ctx, "bob", c.RoleMember)
	mA, tokA, _ := env.dir.RegisterMachine(ctx, "mA", alice.ID)
	mB, tokB, _ := env.dir.RegisterMachine(ctx, "mB", alice.ID)
	mC, _, _ := env.dir.RegisterMachine(ctx, "mC", bob.ID)
	cA, _ := dialMachine(t, env.httpSrv.URL, tokA, c.Hello{Machine: mA.ID})
	cB, _ := dialMachine(t, env.httpSrv.URL, tokB, c.Hello{Machine: mB.ID})

	tests := []struct {
		name string
		req  c.CallRequest
		code c.Code
	}{
		{"local must not carry task", c.CallRequest{Origin: c.OriginLocal, Task: c.NewTaskID(), Target: mB.ID, Tool: c.ToolConsoleExec}, c.CodeInvalidArgument},
		{"unknown origin", c.CallRequest{Origin: "weird", Target: mB.ID, Tool: c.ToolConsoleExec}, c.CodeInvalidArgument},
		{"cross owner without peer rule", c.CallRequest{Origin: c.OriginLocal, Target: mC.ID, Tool: c.ToolConsoleExec}, c.CodeDenied},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.req.Call = c.NewToolCallID()
			if _, err := env.router.Call(ctx, mA.ID, tt.req); !c.IsCode(err, tt.code) {
				t.Fatalf("want %s, got %v", tt.code, err)
			}
		})
	}

	// Same owner, no task, no peer rule: delivered with owner as OnBehalfOf.
	done := make(chan c.CallInvoke, 1)
	go func() {
		invEnv := readEnv(t, cB)
		var inv c.CallInvoke
		_ = invEnv.Decode(&inv)
		writeEnv(t, cB, c.MsgCallReply, c.CallReply{Call: inv.Call, Result: &c.ToolResult{}})
		done <- inv
	}()
	reqID := writeEnv(t, cA, c.MsgCallRequest, c.CallRequest{
		Call: c.NewToolCallID(), Origin: c.OriginLocal, Target: mB.ID,
		Tool: c.ToolConsoleExec, Deadline: env.clk.Now().Add(5 * time.Second),
	})
	resp := readEnv(t, cA)
	inv := <-done
	var cr c.CallResponse
	_ = resp.Decode(&cr)
	if resp.ReplyTo != reqID || cr.Error != nil {
		t.Fatalf("local call failed: %+v %+v", resp, cr.Error)
	}
	if inv.OnBehalfOf != alice.ID || inv.Origin != c.OriginLocal || inv.Task != "" || inv.Hop != 1 {
		t.Fatalf("bad invoke metadata: %+v", inv)
	}
}

func TestLocalOriginMeshTools(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	alice, _ := env.dir.CreateUser(ctx, "alice", c.RoleMember)
	mA, tokA, _ := env.dir.RegisterMachine(ctx, "mA", alice.ID)
	mB, _, _ := env.dir.RegisterMachine(ctx, "mB", alice.ID)
	cA, _ := dialMachine(t, env.httpSrv.URL, tokA, c.Hello{Machine: mA.ID})

	list := localMesh(t, cA, c.ToolMachineList, c.MachineListArgs{})
	if list.Error != nil {
		t.Fatalf("machine_list: %v", list.Error)
	}
	var infos []c.MachineInfo
	_ = json.Unmarshal([]byte(list.Result.Content[0].Text), &infos)
	if len(infos) != 2 {
		t.Fatalf("want both owned machines, got %+v", infos)
	}

	del := localMesh(t, cA, c.ToolDelegate, c.DelegateArgs{Prompt: "hi", Machine: mB.ID})
	if del.Error != nil {
		t.Fatalf("delegate: %v", del.Error)
	}
	var out struct {
		Task c.TaskID `json:"task"`
	}
	_ = json.Unmarshal([]byte(del.Result.Content[0].Text), &out)
	child, err := env.tasks.Get(ctx, out.Task)
	if err != nil || child.CreatedBy != alice.ID || child.ParentID != "" {
		t.Fatalf("delegated task: %+v %v", child, err)
	}

	if r := localMesh(t, cA, c.ToolMilestone, map[string]string{"name": "x"}); !c.IsCode(r.Error, c.CodeInvalidArgument) {
		t.Fatalf("milestone without task must be rejected, got %+v", r.Error)
	}
}

func localMesh(t *testing.T, ws *websocket.Conn, tool string, args any) c.MeshResponse {
	t.Helper()
	reqID := writeEnv(t, ws, c.MsgMeshRequest, c.MeshRequest{Origin: c.OriginLocal, Tool: tool, Arguments: mustJSON(args)})
	for {
		e := readEnv(t, ws)
		if e.Type != c.MsgMeshResponse || e.ReplyTo != reqID {
			continue // skip offers etc.
		}
		var r c.MeshResponse
		_ = e.Decode(&r)
		return r
	}
}
