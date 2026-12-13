package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/Ackenieo/ssrconnecter/cli"
	c "github.com/Ackenieo/ssrconnecter/contracts"
)

func TestMeshdXferAuthAndHTTP(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	dsn := os.Getenv("TEST_DATABASE_URL")
	app, err := buildMeshApp(ctx, appConfig{
		ReposRoot:   t.TempDir(),
		XferDir:     t.TempDir(),
		MaxGitPacks: 2,
		DSN:         dsn,
		AdminToken:  "adm_test_secret",
		InMemory:    dsn == "",
	})
	if err != nil {
		t.Fatalf("buildMeshApp: %v", err)
	}
	defer app.close()
	app.startBackground(ctx)

	if app.pool != nil {
		if _, err := app.pool.Exec(ctx, `TRUNCATE TABLE transfers, audit_events, grants, task_events, tasks, peer_rules, machines, user_tokens, bind_codes, im_bindings, users, memories CASCADE`); err != nil {
			t.Fatalf("truncate postgres: %v", err)
		}
	}

	ts := httptest.NewServer(app.mux)
	defer ts.Close()

	admin := cli.NewClient(ts.URL, "adm_test_secret", ts.Client())
	alice, _ := admin.CreateUser(ctx, c.CreateUserRequest{Name: "alice", Role: c.RoleMember})
	bob, _ := admin.CreateUser(ctx, c.CreateUserRequest{Name: "bob", Role: c.RoleMember})
	mAlice, _ := admin.RegisterMachine(ctx, c.RegisterMachineRequest{Name: "alice-pc", Owner: alice.ID})
	mBob, _ := admin.RegisterMachine(ctx, c.RegisterMachineRequest{Name: "bob-pc", Owner: bob.ID})
	tokResp, _ := admin.CreateUserToken(ctx, alice.ID, "ut")

	// Cross-owner transfer without peer rule must return 403 denied.
	body, _ := json.Marshal(c.CreateTransferRequest{
		FileName:    "a.txt",
		FromMachine: mAlice.Machine.ID,
		ToMachine:   mBob.Machine.ID,
	})
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL+c.RouteXferCreate, bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+mAlice.Token)
	resp, err := ts.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 for cross-owner xfer without peer rule, got %d", resp.StatusCode)
	}

	// Same-owner user token can create, upload, and list transfers.
	mAlice2, _ := admin.RegisterMachine(ctx, c.RegisterMachineRequest{Name: "alice-2", Owner: alice.ID})
	body2, _ := json.Marshal(c.CreateTransferRequest{
		FileName:    "hello.txt",
		FromMachine: mAlice.Machine.ID,
		ToMachine:   mAlice2.Machine.ID,
		DstPath:     "hello.txt",
	})
	req2, _ := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL+c.RouteXferCreate, bytes.NewReader(body2))
	req2.Header.Set("Authorization", "Bearer "+tokResp.RawToken)
	resp2, err := ts.Client().Do(req2)
	if err != nil {
		t.Fatal(err)
	}
	var created c.CreateTransferResponse
	_ = json.NewDecoder(resp2.Body).Decode(&created)
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK || !created.Transfer.ID.Valid() {
		t.Fatalf("create transfer failed: status=%d resp=%+v", resp2.StatusCode, created)
	}

	putReq, _ := http.NewRequestWithContext(ctx, http.MethodPut, ts.URL+"/v1/xfer/"+string(created.Transfer.ID), bytes.NewReader([]byte("xfer-ok")))
	putReq.Header.Set(c.HeaderXferGrant, created.UploadGrant)
	putResp, err := ts.Client().Do(putReq)
	if err != nil {
		t.Fatal(err)
	}
	putResp.Body.Close()
	if putResp.StatusCode != http.StatusOK {
		t.Fatalf("PUT failed: %d", putResp.StatusCode)
	}

	listReq, _ := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+c.RouteXferCreate, nil)
	listReq.Header.Set("Authorization", "Bearer "+tokResp.RawToken)
	listResp, err := ts.Client().Do(listReq)
	if err != nil {
		t.Fatal(err)
	}
	var list c.ListTransfersResponse
	_ = json.NewDecoder(listResp.Body).Decode(&list)
	listResp.Body.Close()
	if listResp.StatusCode != http.StatusOK || len(list.Transfers) != 1 || list.Transfers[0].State != c.XferReady {
		t.Fatalf("unexpected xfer list: status=%d list=%+v", listResp.StatusCode, list)
	}
}
