package e2e_test

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	c "github.com/Ackenieo/ssrconnecter/contracts"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestMVPRealBinarySmoke(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	binDir := t.TempDir()
	ext := ""
	if runtime.GOOS == "windows" {
		ext = ".exe"
	}
	meshdBin := filepath.Join(binDir, "meshd"+ext)
	agentBin := filepath.Join(binDir, "meshagent"+ext)
	ctlBin := filepath.Join(binDir, "meshctl"+ext)

	buildBin := func(outPath, pkg string) {
		t.Helper()
		cmd := exec.CommandContext(ctx, "go", "build", "-o", outPath, pkg)
		cmd.Dir = repoRoot(t)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("go build %s: %v\n%s", pkg, err, out)
		}
	}
	buildBin(meshdBin, "./cmd/meshd")
	buildBin(agentBin, "./cmd/meshagent")
	buildBin(ctlBin, "./cmd/meshctl")

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	baseURL := "http://" + addr

	bootKeyPath := filepath.Join(t.TempDir(), "boot.key")
	meshdArgs := []string{"-addr", addr, "-repos", t.TempDir(), "-admin-token", "adm_smoke", "-boot-key-out", bootKeyPath}
	if dsn := os.Getenv("TEST_DATABASE_URL"); dsn != "" {
		pool, pErr := pgxpool.New(ctx, dsn)
		if pErr != nil {
			t.Fatalf("pgxpool.New: %v", pErr)
		}
		if mErr := ensureTestMigrations(ctx, pool); mErr != nil {
			pool.Close()
			t.Fatalf("ensureTestMigrations: %v", mErr)
		}
		if _, tErr := pool.Exec(ctx, `TRUNCATE TABLE audit_events, grants, task_events, tasks, peer_rules, machines, bind_codes, im_bindings, users, memories CASCADE`); tErr != nil {
			pool.Close()
			t.Fatalf("truncate postgres: %v", tErr)
		}
		pool.Close()
		meshdArgs = append(meshdArgs, "-dsn", dsn)
	} else {
		meshdArgs = append(meshdArgs, "-inmemory")
	}
	meshdCmd := exec.CommandContext(ctx, meshdBin, meshdArgs...)
	if err := meshdCmd.Start(); err != nil {
		t.Fatalf("start meshd: %v", err)
	}
	t.Cleanup(func() {
		_ = meshdCmd.Process.Kill()
		_ = meshdCmd.Wait()
	})

	waitUntil(t, 10*time.Second, "meshd /healthz", func() bool {
		resp, gErr := http.Get(baseURL + c.RouteHealthz)
		if gErr != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	})

	runCtl := func(args ...string) []byte {
		t.Helper()
		full := append([]string{"--server", baseURL, "--token", "adm_smoke", "--json"}, args...)
		out, cErr := exec.CommandContext(ctx, ctlBin, full...).CombinedOutput()
		if cErr != nil {
			t.Fatalf("meshctl %v: %v\n%s", args, cErr, out)
		}
		return out
	}

	var u c.User
	_ = json.Unmarshal(runCtl("user", "create", "--name", "smoke", "--role", "member"), &u)
	var reg c.RegisterMachineResponse
	_ = json.Unmarshal(runCtl("machine", "register", "--name", "smoke-box", "--owner", string(u.ID)), &reg)

	agentCmd := exec.CommandContext(ctx, agentBin,
		"-cloud", "ws://"+addr+"/v1/machine/connect",
		"-token", reg.Token,
		"-key", bootKeyPath,
		"-workdir", t.TempDir(),
		"-provider", "script",
	)
	if err := agentCmd.Start(); err != nil {
		t.Fatalf("start meshagent: %v", err)
	}
	t.Cleanup(func() {
		_ = agentCmd.Process.Kill()
		_ = agentCmd.Wait()
	})

	waitUntil(t, 10*time.Second, "smoke-box online", func() bool {
		var list c.ListMachinesResponse
		if json.Unmarshal(runCtl("machine", "list"), &list) != nil {
			return false
		}
		return len(list.Machines) == 1 && list.Machines[0].Online
	})

	proj := c.NewProjectID()
	var task c.Task
	_ = json.Unmarshal(runCtl("task", "submit", "--user", string(u.ID), "--project", string(proj), "--machine", string(reg.Machine.ID), "--prompt", "binary smoke build"), &task)
	var st c.TaskStatusResponse
	_ = json.Unmarshal(runCtl("task", "status", "--task", string(task.ID), "--wait", "20"), &st)
	if st.Task.State != c.TaskSucceeded || !st.Task.HeadChangeset.Valid() {
		t.Fatalf("binary smoke task failed: %+v", st.Task)
	}
}
