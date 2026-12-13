package main

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
)

func TestAgentConfigSaveLoadAndEnv(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("MESH_MACHINE_TOKEN", "secret-machine-token")
	t.Setenv("MESH_ADMIN_TOKEN", "secret-admin-token")
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:7890")
	t.Setenv("PATH", dir)

	captured := captureServiceEnv()
	if _, has := captured["MESH_MACHINE_TOKEN"]; has {
		t.Fatalf("captureServiceEnv must exclude MESH_MACHINE_TOKEN")
	}
	if _, has := captured["MESH_ADMIN_TOKEN"]; has {
		t.Fatalf("captureServiceEnv must exclude MESH_ADMIN_TOKEN")
	}
	if captured["HTTP_PROXY"] != "http://127.0.0.1:7890" {
		t.Fatalf("expected HTTP_PROXY captured, got %+v", captured)
	}

	cfg, err := normalizeAgentConfig(agentConfig{
		CloudURL: "ws://43.159.133.11:8080/v1/machine/connect",
		WorkDir:  filepath.Join(dir, "rel-work"),
		FSRoots:  []string{filepath.Join(dir, "extra-root")},
		KeyFile:  filepath.Join(dir, "mesh.key"),
		LogFile:  filepath.Join(dir, "meshagent.log"),
		Provider: "agy",
		Env:      captured,
	})
	if err != nil {
		t.Fatalf("normalizeAgentConfig: %v", err)
	}
	for _, p := range []string{cfg.WorkDir, cfg.FSRoots[0], cfg.KeyFile, cfg.LogFile} {
		if !filepath.IsAbs(p) {
			t.Fatalf("expected absolute path, got %q", p)
		}
	}

	cfgPath := filepath.Join(dir, "agent.json")
	if err := saveAgentConfig(cfgPath, cfg); err != nil {
		t.Fatalf("saveAgentConfig: %v", err)
	}
	loaded, err := loadAgentConfig(cfgPath)
	if err != nil {
		t.Fatalf("loadAgentConfig: %v", err)
	}
	if loaded.CloudURL != cfg.CloudURL || loaded.Provider != "agy" || loaded.MaxTasks != 2 {
		t.Fatalf("unexpected loaded config: %+v", loaded)
	}

	// applyConfigEnv merges missing PATH segments and unset proxy vars.
	extraBin := filepath.Join(dir, "bin")
	t.Setenv("PATH", dir)
	t.Setenv("HTTPS_PROXY", "")
	applyConfigEnv(map[string]string{
		"PATH":        extraBin,
		"HTTP_PROXY":  "http://127.0.0.1:9999",
		"HTTPS_PROXY": "http://127.0.0.1:7890",
	})
	if !strings.Contains(os.Getenv("PATH"), extraBin) {
		t.Fatalf("expected %q merged into PATH=%q", extraBin, os.Getenv("PATH"))
	}
	// HTTP_PROXY was already set so it must not be overwritten.
	if os.Getenv("HTTP_PROXY") != "http://127.0.0.1:7890" {
		t.Fatalf("existing HTTP_PROXY should be preserved, got %q", os.Getenv("HTTP_PROXY"))
	}
}

func TestOpenRotatingLog(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "meshagent.log")

	f1, err := openRotatingLog(logPath, 32)
	if err != nil {
		t.Fatalf("openRotatingLog #1: %v", err)
	}
	if _, err := f1.WriteString(strings.Repeat("a", 40)); err != nil {
		f1.Close()
		t.Fatal(err)
	}
	if err := f1.Close(); err != nil {
		t.Fatal(err)
	}

	f2, err := openRotatingLog(logPath, 32)
	if err != nil {
		t.Fatalf("openRotatingLog #2: %v", err)
	}
	if _, err := f2.WriteString("fresh\n"); err != nil {
		f2.Close()
		t.Fatal(err)
	}
	if err := f2.Close(); err != nil {
		t.Fatal(err)
	}

	bak, err := os.ReadFile(logPath + ".1")
	if err != nil {
		t.Fatalf("expected rotated backup .1: %v", err)
	}
	if len(bak) != 40 {
		t.Fatalf("backup size = %d, want 40", len(bak))
	}
	cur, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(cur) != "fresh\n" {
		t.Fatalf("current log = %q, want fresh", cur)
	}
}

func TestResolveMachineIdentityWaitForNetwork(t *testing.T) {
	pair, err := c.GenerateBootKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	keyPath := writeTestKeyFile(t, t.TempDir(), "boot.key", pair)

	var chAttempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case c.RouteMachineChallenge:
			if chAttempts.Add(1) <= 2 {
				w.WriteHeader(http.StatusServiceUnavailable)
				_ = json.NewEncoder(w).Encode(c.Error{Code: c.CodeUnavailable, Message: "booting"})
				return
			}
			ct, _, err := pair.EncryptChallenge("nonce")
			if err != nil {
				t.Fatal(err)
			}
			_ = json.NewEncoder(w).Encode(c.BootKeyChallenge{
				ChallengeID: "ch_retry_1",
				KeyID:       pair.KeyID,
				Ciphertext:  ct,
			})
		case c.RouteMachineSelfRegister:
			_ = json.NewEncoder(w).Encode(c.RegisterMachineResponse{
				Machine: c.Machine{ID: "mch_01retry00000000000000001", Name: "boot-pc"},
				Token:   "tok-boot-ok",
			})
		}
	}))
	defer srv.Close()

	var sleeps []time.Duration
	id, err := resolveMachineIdentity(context.Background(), registerOpts{
		CloudURL:       "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/machine/connect",
		WorkDir:        t.TempDir(),
		KeyFile:        keyPath,
		WaitForNetwork: true,
		RetryBase:      time.Second,
		RetryMax:       4 * time.Second,
		SleepFunc: func(_ context.Context, d time.Duration) error {
			sleeps = append(sleeps, d)
			return nil
		},
	})
	if err != nil {
		t.Fatalf("resolveMachineIdentity with retry: %v", err)
	}
	if id.Token != "tok-boot-ok" || !slices.Equal(sleeps, []time.Duration{time.Second, 2 * time.Second}) {
		t.Fatalf("unexpected retry outcome: id=%+v sleeps=%v", id, sleeps)
	}

	// Non-retryable CodeDenied fails immediately without sleeping.
	deniedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_ = json.NewEncoder(w).Encode(c.Error{Code: c.CodeDenied, Message: "bad key"})
	}))
	defer deniedSrv.Close()

	sleeps = nil
	_, err = resolveMachineIdentity(context.Background(), registerOpts{
		CloudURL:       "ws" + strings.TrimPrefix(deniedSrv.URL, "http") + "/v1/machine/connect",
		WorkDir:        t.TempDir(),
		KeyFile:        keyPath,
		WaitForNetwork: true,
		SleepFunc: func(_ context.Context, d time.Duration) error {
			sleeps = append(sleeps, d)
			return nil
		},
	})
	if !c.IsCode(err, c.CodeDenied) || len(sleeps) != 0 {
		t.Fatalf("expected immediate CodeDenied with 0 sleeps, got err=%v sleeps=%v", err, sleeps)
	}
}

func TestRenderServiceManifests(t *testing.T) {
	spec := serviceSpec{
		Name:       "MachineMeshAgent",
		BinaryPath: `C:\mesh\meshagent.exe`,
		ConfigPath: `C:\mesh\agent & data\agent.json`,
		WorkDir:    `C:\mesh\data`,
		LogFile:    `C:\mesh\data\meshagent.log`,
		Trigger:    "boot",
		RunAsUser:  `DESKTOP\alice`,
	}
	bootXML, err := renderWindowsTaskXML(spec)
	if err != nil {
		t.Fatalf("renderWindowsTaskXML(boot): %v", err)
	}
	var parsed any
	if err := xml.Unmarshal([]byte(bootXML), &parsed); err != nil {
		t.Fatalf("invalid boot XML: %v\n%s", err, bootXML)
	}
	if !strings.Contains(bootXML, "<BootTrigger>") || !strings.Contains(bootXML, "&amp;") {
		t.Fatalf("unexpected boot XML: %s", bootXML)
	}

	spec.Trigger = "logon"
	logonXML, err := renderWindowsTaskXML(spec)
	if err != nil {
		t.Fatalf("renderWindowsTaskXML(logon): %v", err)
	}
	if !strings.Contains(logonXML, "<LogonTrigger>") || !strings.Contains(logonXML, "InteractiveToken") {
		t.Fatalf("unexpected logon XML: %s", logonXML)
	}

	sysUnit := renderSystemdUnit(serviceSpec{
		Name:        "meshagent",
		BinaryPath:  "/usr/local/bin/meshagent",
		ConfigPath:  "/var/lib/meshagent/agent.json",
		WorkDir:     "/var/lib/meshagent",
		SystemScope: true,
		RunAsUser:   "mesh",
	})
	if !strings.Contains(sysUnit, "After=network-online.target") || !strings.Contains(sysUnit, "User=mesh") || !strings.Contains(sysUnit, "WantedBy=multi-user.target") {
		t.Fatalf("unexpected systemd unit:\n%s", sysUnit)
	}

	plist, err := renderLaunchdPlist(serviceSpec{
		Name:       "com.machinemesh.agent",
		BinaryPath: "/usr/local/bin/meshagent",
		ConfigPath: "/Users/alice/.mesh/agent.json",
		WorkDir:    "/Users/alice/.mesh",
		LogFile:    "/Users/alice/.mesh/meshagent.log",
	})
	if err != nil {
		t.Fatalf("renderLaunchdPlist: %v", err)
	}
	if err := xml.Unmarshal([]byte(plist), &parsed); err != nil {
		t.Fatalf("invalid plist XML: %v\n%s", err, plist)
	}
}

func TestRunServiceInstallStartStopStatusUninstall(t *testing.T) {
	for _, tc := range []struct {
		goos      string
		wantBin   string
		extraFlag []string
	}{
		{goos: "windows", wantBin: "schtasks", extraFlag: []string{"-trigger", "logon"}},
		{goos: "linux", wantBin: "systemctl"},
		{goos: "darwin", wantBin: "launchctl"},
	} {
		t.Run(tc.goos, func(t *testing.T) {
			home := t.TempDir()
			work := filepath.Join(home, "agent-work")
			var cmds []string
			runner := func(_ context.Context, name string, args ...string) ([]byte, error) {
				cmds = append(cmds, name+" "+strings.Join(args, " "))
				return []byte("ok\n"), nil
			}

			installArgs := append([]string{
				"install",
				"-cloud", "ws://43.159.133.11:8080/v1/machine/connect",
				"-workdir", work,
				"-token", "tok-static-123",
				"-provider", "agy",
			}, tc.extraFlag...)

			var out bytes.Buffer
			if err := runServiceCmdWith(context.Background(), installArgs, &out, tc.goos, home, runner); err != nil {
				t.Fatalf("service install(%s): %v", tc.goos, err)
			}
			if !strings.Contains(out.String(), "installed service") {
				t.Fatalf("unexpected install output: %q", out.String())
			}

			rawCfg, err := os.ReadFile(filepath.Join(work, agentConfigFileName))
			if err != nil {
				t.Fatalf("read agent.json: %v", err)
			}
			if strings.Contains(string(rawCfg), "tok-static-123") {
				t.Fatalf("agent.json must not store bearer token")
			}
			id, ok, err := readSavedIdentity(filepath.Join(work, identityFileName))
			if err != nil || !ok || id.Token != "tok-static-123" {
				t.Fatalf("expected persisted machine.json with token, got id=%+v ok=%v err=%v", id, ok, err)
			}

			for _, act := range []string{"start", "stop", "status", "uninstall"} {
				out.Reset()
				if err := runServiceCmdWith(context.Background(), []string{act}, &out, tc.goos, home, runner); err != nil {
					t.Fatalf("service %s(%s): %v", act, tc.goos, err)
				}
			}

			joined := strings.Join(cmds, "\n")
			if !strings.Contains(joined, tc.wantBin) {
				t.Fatalf("expected %s calls, got:\n%s", tc.wantBin, joined)
			}
			if tc.goos == "linux" {
				if _, err := os.Stat(filepath.Join(home, ".config", "systemd", "user", "meshagent.service")); !os.IsNotExist(err) {
					t.Fatalf("expected systemd unit removed on uninstall, err=%v", err)
				}
			}
			if tc.goos == "darwin" {
				if _, err := os.Stat(filepath.Join(home, "Library", "LaunchAgents", "com.machinemesh.agent.plist")); !os.IsNotExist(err) {
					t.Fatalf("expected launchd plist removed on uninstall, err=%v", err)
				}
			}
		})
	}
}
