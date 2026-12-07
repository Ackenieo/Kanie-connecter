package main

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Ackenieo/ssrconnecter/cli"
	"github.com/Ackenieo/ssrconnecter/cloud/identity"
	c "github.com/Ackenieo/ssrconnecter/contracts"
)

func TestAdminRenameMachine(t *testing.T) {
	ctx := context.Background()
	dir := identity.NewInMemory()
	owner, err := dir.CreateUser(ctx, "owner", c.RoleMember)
	if err != nil {
		t.Fatal(err)
	}
	m, token, err := dir.RegisterMachine(ctx, "old-name", owner.ID)
	if err != nil {
		t.Fatal(err)
	}
	m.Capabilities = []string{"gpu"}
	m.Shared = true
	if err := dir.UpdateMachine(ctx, m); err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	(&apiServer{dir: dir, adminToken: "test-admin"}).registerRoutes(mux)
	server := httptest.NewServer(mux)
	defer server.Close()

	path := "/v1/admin/machines/" + string(m.ID)
	for _, tc := range []struct {
		token, body string
		want        int
	}{
		{token, "{\"name\":\"blocked\"}", http.StatusUnauthorized},
		{"test-admin", "{\"name\":\" \"}", http.StatusBadRequest},
	} {
		req := httptest.NewRequest(http.MethodPatch, path, strings.NewReader(tc.body))
		req.Header.Set("Authorization", "Bearer "+tc.token)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != tc.want {
			t.Errorf("rename status = %d, want %d", rec.Code, tc.want)
		}
	}
	original, err := dir.Machine(ctx, m.ID)
	if err != nil || original.Name != m.Name {
		t.Fatalf("blocked rename changed machine: %+v, %v", original, err)
	}

	var output bytes.Buffer
	if err := cli.RunWithClient(ctx, []string{"--server", server.URL, "--token", "test-admin",
		"machine", "rename", "--machine", string(m.ID), "--name", " GPU 主机 "}, &output, server.Client()); err != nil {
		t.Fatal(err)
	}
	got, err := dir.AuthenticateMachine(ctx, token)
	if err != nil || got.ID != m.ID || got.Name != "GPU 主机" || got.Owner != owner.ID || !got.Shared ||
		len(got.Capabilities) != 1 || got.Capabilities[0] != "gpu" {
		t.Fatalf("machine after rename = %+v, %v", got, err)
	}
}
