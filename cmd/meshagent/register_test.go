package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync/atomic"
	"testing"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

func TestResolveMachineIdentity_FirstBootRegistersAndPersists(t *testing.T) {
	var hits atomic.Int32
	var gotReq c.SelfRegisterMachineRequest
	var gotPath, gotMethod string

	wantID := c.NewMachineID()
	const wantTok = "mch_tok_first_boot_secret"

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		gotPath = r.URL.Path
		gotMethod = r.Method
		if err := json.NewDecoder(r.Body).Decode(&gotReq); err != nil {
			t.Fatalf("decode request: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(c.RegisterMachineResponse{
			Machine: c.Machine{
				ID:     wantID,
				Name:   gotReq.Name,
				Owner:  gotReq.Owner,
				Shared: gotReq.Shared,
			},
			Token: wantTok,
		})
	}))
	defer srv.Close()

	workDir := filepath.Join(t.TempDir(), "agent")
	wsURL := "ws" + srv.URL[len("http"):] + "/v1/machine/connect?x=1#frag"

	id, err := resolveMachineIdentity(context.Background(), registerOpts{
		CloudURL:  wsURL,
		WorkDir:   workDir,
		Name:      "dev-box",
		Owner:     "usr_0123456789abcdefghjkmnpqrs",
		ExtraCaps: []string{"gpu", "os:" + runtime.GOOS, "gpu"},
	})
	if err != nil {
		t.Fatalf("resolveMachineIdentity: %v", err)
	}
	if hits.Load() != 1 {
		t.Fatalf("hits = %d, want 1", hits.Load())
	}
	if gotMethod != http.MethodPost || gotPath != c.RouteMachineSelfRegister {
		t.Fatalf("got %s %s, want POST %s", gotMethod, gotPath, c.RouteMachineSelfRegister)
	}
	if gotReq.Name != "dev-box" || gotReq.Owner != "usr_0123456789abcdefghjkmnpqrs" || !gotReq.Shared {
		t.Fatalf("unexpected request: %+v", gotReq)
	}
	wantCaps := []string{"os:" + runtime.GOOS, "gpu"}
	if !slices.Equal(gotReq.Capabilities, wantCaps) {
		t.Fatalf("caps = %v, want %v", gotReq.Capabilities, wantCaps)
	}
	if id.MachineID != wantID || id.Name != "dev-box" || id.Token != wantTok {
		t.Fatalf("unexpected identity: %+v", id)
	}

	identityPath := filepath.Join(workDir, identityFileName)
	info, err := os.Stat(identityPath)
	if err != nil {
		t.Fatalf("stat machine.json: %v", err)
	}
	if runtime.GOOS != "windows" && info.Mode().Perm() != 0o600 {
		t.Fatalf("machine.json perm = %o, want 0600", info.Mode().Perm())
	}

	raw, err := os.ReadFile(identityPath)
	if err != nil {
		t.Fatalf("read machine.json: %v", err)
	}
	var disk savedIdentity
	if err := json.Unmarshal(raw, &disk); err != nil {
		t.Fatalf("unmarshal machine.json: %v", err)
	}
	if disk != id {
		t.Fatalf("disk identity = %+v, want %+v", disk, id)
	}
}

func TestResolveMachineIdentity_SecondBootLoadsSavedWithoutHTTP(t *testing.T) {
	var hits atomic.Int32
	wantID := c.NewMachineID()
	const wantTok = "mch_tok_persisted"

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(c.RegisterMachineResponse{
			Machine: c.Machine{ID: wantID, Name: "persisted-box"},
			Token:   wantTok,
		})
	}))
	defer srv.Close()

	workDir := filepath.Join(t.TempDir(), "agent")
	if _, err := resolveMachineIdentity(context.Background(), registerOpts{
		RegisterURL: srv.URL + c.RouteMachineSelfRegister,
		WorkDir:     workDir,
		Name:        "persisted-box",
	}); err != nil {
		t.Fatalf("first boot: %v", err)
	}
	if hits.Load() != 1 {
		t.Fatalf("first boot hits = %d, want 1", hits.Load())
	}

	// Second boot against unreachable/counting server must reuse machine.json.
	id, err := resolveMachineIdentity(context.Background(), registerOpts{
		RegisterURL: srv.URL + c.RouteMachineSelfRegister,
		WorkDir:     workDir,
	})
	if err != nil {
		t.Fatalf("second boot: %v", err)
	}
	if hits.Load() != 1 {
		t.Fatalf("second boot unexpectedly hit register endpoint (hits=%d)", hits.Load())
	}
	if id.MachineID != wantID || id.Name != "persisted-box" || id.Token != wantTok {
		t.Fatalf("second boot identity = %+v, want machine=%s name=persisted-box", id, wantID)
	}
}

func TestResolveMachineIdentity_ExplicitTokenSkipsDiskAndHTTP(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	workDir := t.TempDir()
	// Even if machine.json exists with a different token, explicit -token wins.
	if err := saveIdentityFile(workDir, filepath.Join(workDir, identityFileName), savedIdentity{
		MachineID: c.NewMachineID(),
		Name:      "disk-box",
		Token:     "mch_tok_from_disk",
	}); err != nil {
		t.Fatalf("seed machine.json: %v", err)
	}

	id, err := resolveMachineIdentity(context.Background(), registerOpts{
		RegisterURL: srv.URL + c.RouteMachineSelfRegister,
		WorkDir:     workDir,
		Token:       "  explicit-secret-token  ",
	})
	if err != nil {
		t.Fatalf("resolveMachineIdentity: %v", err)
	}
	if hits.Load() != 0 {
		t.Fatalf("hits = %d, want 0", hits.Load())
	}
	if id.Token != "explicit-secret-token" || id.MachineID != "" || id.Name != "" {
		t.Fatalf("unexpected identity: %+v", id)
	}
}

func TestDeriveRegisterURL(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  string
	}{
		{
			name:  "ws",
			input: "ws://127.0.0.1:8080/v1/machine/connect",
			want:  "http://127.0.0.1:8080/v1/machine/register",
		},
		{
			name:  "wss with query and fragment",
			input: "wss://mesh.example.com:8443/v1/machine/connect?foo=bar#sec",
			want:  "https://mesh.example.com:8443/v1/machine/register",
		},
		{
			name:  "http",
			input: "http://localhost:9000/anything",
			want:  "http://localhost:9000/v1/machine/register",
		},
		{
			name:  "empty",
			input: "",
			want:  "",
		},
		{
			name:  "missing host",
			input: "/v1/machine/connect",
			want:  "",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := deriveRegisterURL(tc.input); got != tc.want {
				t.Fatalf("deriveRegisterURL(%q) = %q, want %q", tc.input, got, tc.want)
			}
		})
	}
}

func TestResolveMachineIdentity_ServerErrorReturnsContractCode(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(c.Errorf(c.CodeInvalidArgument, "bad machine name"))
	}))
	defer srv.Close()

	_, err := resolveMachineIdentity(context.Background(), registerOpts{
		RegisterURL: srv.URL + c.RouteMachineSelfRegister,
		WorkDir:     t.TempDir(),
		Name:        "bad",
	})
	if !c.IsCode(err, c.CodeInvalidArgument) {
		t.Fatalf("err = %v, want CodeInvalidArgument", err)
	}
}
