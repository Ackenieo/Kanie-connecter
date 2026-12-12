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
	"strings"
	"sync/atomic"
	"testing"

	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/machine/daemon"
)

func newMockChallengeRegisterServer(t *testing.T, pair *c.BootKeyPair, wantID c.MachineID, wantTok string, regHits *atomic.Int32, gotReq *c.SelfRegisterMachineRequest) *httptest.Server {
	t.Helper()
	var expectedPlain string
	const chID = "ch_test_1"

	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case c.RouteMachineChallenge:
			ct, plain, err := pair.EncryptChallenge("nonce123")
			if err != nil {
				t.Fatalf("EncryptChallenge: %v", err)
			}
			expectedPlain = plain
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(c.BootKeyChallenge{
				ChallengeID: chID,
				KeyID:       pair.KeyID,
				Ciphertext:  ct,
			})
		case c.RouteMachineSelfRegister:
			if regHits != nil {
				regHits.Add(1)
			}
			var req c.SelfRegisterMachineRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Fatalf("decode request: %v", err)
			}
			if req.ChallengeID != chID || !c.VerifyBootChallengePlaintext(expectedPlain, req.ChallengePlaintext) {
				w.WriteHeader(http.StatusUnauthorized)
				_ = json.NewEncoder(w).Encode(c.Errorf(c.CodeUnauthenticated, "boot key challenge mismatch"))
				return
			}
			if gotReq != nil {
				*gotReq = req
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(c.RegisterMachineResponse{
				Machine: c.Machine{
					ID:     wantID,
					Name:   req.Name,
					Owner:  req.Owner,
					Shared: req.Shared,
				},
				Token: wantTok,
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
}

func writeTestKeyFile(t *testing.T, dir, name string, pair *c.BootKeyPair) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(pair.PrivatePEM), 0o600); err != nil {
		t.Fatalf("write key file: %v", err)
	}
	return p
}

func TestResolveMachineIdentity_FirstBootRegistersAndPersists(t *testing.T) {
	pair, err := c.GenerateBootKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	var regHits atomic.Int32
	var gotReq c.SelfRegisterMachineRequest
	wantID := c.NewMachineID()
	const wantTok = "mch_tok_first_boot_secret"

	srv := newMockChallengeRegisterServer(t, pair, wantID, wantTok, &regHits, &gotReq)
	defer srv.Close()

	workDir := filepath.Join(t.TempDir(), "agent")
	keyPath := writeTestKeyFile(t, t.TempDir(), "server.key", pair)
	wsURL := "ws" + srv.URL[len("http"):] + "/v1/machine/connect?x=1#frag"

	wantProj := c.NewProjectID()
	id, err := resolveMachineIdentity(context.Background(), registerOpts{
		CloudURL:        wsURL,
		WorkDir:         workDir,
		Name:            "dev-box",
		Owner:           "usr_0123456789abcdefghjkmnpqrs",
		KeyFile:         keyPath,
		ExtraCaps:       []string{"gpu", "os:" + runtime.GOOS, "gpu"},
		AllowedProjects: []c.ProjectID{wantProj},
		DeniedTools:     []string{c.ToolConsoleExec},
	})
	if err != nil {
		t.Fatalf("resolveMachineIdentity: %v", err)
	}
	if regHits.Load() != 1 {
		t.Fatalf("regHits = %d, want 1", regHits.Load())
	}
	if gotReq.Name != "dev-box" || gotReq.Owner != "usr_0123456789abcdefghjkmnpqrs" || gotReq.Shared {
		t.Fatalf("unexpected request (owner-scoped machine must default shared=false): %+v", gotReq)
	}
	if !slices.Equal(gotReq.AllowedProjects, []c.ProjectID{wantProj}) || !slices.Equal(gotReq.DeniedTools, []string{c.ToolConsoleExec}) {
		t.Fatalf("unexpected isolation fields in request: %+v", gotReq)
	}
	if !strings.HasPrefix(gotReq.ChallengePlaintext, c.BootKeyChallengePrefix+":") {
		t.Fatalf("expected decrypted Katieo challenge plaintext, got %q", gotReq.ChallengePlaintext)
	}
	wantCaps := []string{"os:" + runtime.GOOS, "gpu"}
	if !slices.Equal(gotReq.Capabilities, wantCaps) {
		t.Fatalf("caps = %v, want %v", gotReq.Capabilities, wantCaps)
	}
	if id.MachineID != wantID || id.Name != "dev-box" || id.Token != wantTok {
		t.Fatalf("unexpected identity: %+v", id)
	}

	// Verify machine.json and synced <workdir>/mesh.key exist.
	identityPath := filepath.Join(workDir, identityFileName)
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
	savedKey, err := os.ReadFile(filepath.Join(workDir, daemon.DefaultKeyFileName))
	if err != nil || string(savedKey) != pair.PrivatePEM {
		t.Fatalf("expected %s synced to workdir, err=%v", daemon.DefaultKeyFileName, err)
	}
}

func TestResolveMachineIdentity_MissingOrWrongKeyRejected(t *testing.T) {
	serverPair, err := c.GenerateBootKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	wrongPair, err := c.GenerateBootKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	srv := newMockChallengeRegisterServer(t, serverPair, c.NewMachineID(), "tok", nil, nil)
	defer srv.Close()

	// Missing key file fails before registration.
	if _, err := resolveMachineIdentity(context.Background(), registerOpts{
		RegisterURL: srv.URL + c.RouteMachineSelfRegister,
		WorkDir:     filepath.Join(t.TempDir(), "nokey"),
		Name:        "no-key-box",
	}); !c.IsCode(err, c.CodeUnauthenticated) {
		t.Fatalf("expected CodeUnauthenticated when key missing, got %v", err)
	}

	// Wrong key file fails decryption.
	wrongKeyPath := writeTestKeyFile(t, t.TempDir(), "wrong.key", wrongPair)
	if _, err := resolveMachineIdentity(context.Background(), registerOpts{
		RegisterURL: srv.URL + c.RouteMachineSelfRegister,
		WorkDir:     filepath.Join(t.TempDir(), "wrongkey"),
		Name:        "wrong-key-box",
		KeyFile:     wrongKeyPath,
	}); !c.IsCode(err, c.CodeUnauthenticated) {
		t.Fatalf("expected CodeUnauthenticated when key wrong, got %v", err)
	}
}

func TestResolveMachineIdentity_SecondBootLoadsSavedWithoutHTTP(t *testing.T) {
	pair, err := c.GenerateBootKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	var regHits atomic.Int32
	wantID := c.NewMachineID()
	const wantTok = "mch_tok_persisted"

	srv := newMockChallengeRegisterServer(t, pair, wantID, wantTok, &regHits, nil)
	defer srv.Close()

	workDir := filepath.Join(t.TempDir(), "agent")
	keyPath := writeTestKeyFile(t, t.TempDir(), "server.key", pair)
	if _, err := resolveMachineIdentity(context.Background(), registerOpts{
		RegisterURL: srv.URL + c.RouteMachineSelfRegister,
		WorkDir:     workDir,
		Name:        "persisted-box",
		KeyFile:     keyPath,
	}); err != nil {
		t.Fatalf("first boot: %v", err)
	}
	if regHits.Load() != 1 {
		t.Fatalf("first boot regHits = %d, want 1", regHits.Load())
	}

	// Second boot must reuse machine.json without hitting register endpoint.
	id, err := resolveMachineIdentity(context.Background(), registerOpts{
		RegisterURL: srv.URL + c.RouteMachineSelfRegister,
		WorkDir:     workDir,
	})
	if err != nil {
		t.Fatalf("second boot: %v", err)
	}
	if regHits.Load() != 1 {
		t.Fatalf("second boot unexpectedly hit register endpoint (hits=%d)", regHits.Load())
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
	pair, err := c.GenerateBootKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == c.RouteMachineChallenge {
			ct, _, _ := pair.EncryptChallenge("n1")
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(c.BootKeyChallenge{ChallengeID: "c1", KeyID: pair.KeyID, Ciphertext: ct})
			return
		}
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(c.Errorf(c.CodeInvalidArgument, "bad machine name"))
	}))
	defer srv.Close()

	keyPath := writeTestKeyFile(t, t.TempDir(), "server.key", pair)
	_, err = resolveMachineIdentity(context.Background(), registerOpts{
		RegisterURL: srv.URL + c.RouteMachineSelfRegister,
		WorkDir:     t.TempDir(),
		Name:        "bad",
		KeyFile:     keyPath,
	})
	if !c.IsCode(err, c.CodeInvalidArgument) {
		t.Fatalf("err = %v, want CodeInvalidArgument", err)
	}
}
