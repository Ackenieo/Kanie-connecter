package e2e_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Ackenieo/ssrconnecter/cli"
	c "github.com/Ackenieo/ssrconnecter/contracts"
	"github.com/Ackenieo/ssrconnecter/machine/daemon"
	"github.com/Ackenieo/ssrconnecter/machine/wsclient"
)

type rangeCaptureTransport struct {
	base   http.RoundTripper
	mu     sync.Mutex
	ranges []string
}

func (rt *rangeCaptureTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if rng := req.Header.Get("Range"); rng != "" {
		rt.mu.Lock()
		rt.ranges = append(rt.ranges, rng)
		rt.mu.Unlock()
	}
	return rt.base.RoundTrip(req)
}

func TestFileTransferChannelE2E(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	stack := newRealStack(t)

	alice := runMeshctlJSON[c.User](t, stack.httpSrv.URL, stack.adminToken, "user", "create", "--name", "alice-xfer", "--role", "member")
	bob := runMeshctlJSON[c.User](t, stack.httpSrv.URL, stack.adminToken, "user", "create", "--name", "bob-xfer", "--role", "member")
	_, aliceTok, err := stack.dir.CreateUserToken(ctx, alice.ID, "laptop")
	if err != nil {
		t.Fatal(err)
	}

	regA := runMeshctlJSON[c.RegisterMachineResponse](t, stack.httpSrv.URL, stack.adminToken, "machine", "register", "--name", "xfer-a", "--owner", string(alice.ID))
	regB := runMeshctlJSON[c.RegisterMachineResponse](t, stack.httpSrv.URL, stack.adminToken, "machine", "register", "--name", "xfer-b", "--owner", string(alice.ID))
	regC := runMeshctlJSON[c.RegisterMachineResponse](t, stack.httpSrv.URL, stack.adminToken, "machine", "register", "--name", "xfer-c", "--owner", string(bob.ID))

	workA := t.TempDir()
	workB := t.TempDir()
	workC := t.TempDir()

	dCtx, dCancel := context.WithCancel(ctx)
	dA := daemon.New(daemon.Config{CloudURL: stack.wsURL(), Token: regA.Token, WorkDir: workA, Provider: "script", Clock: stack.clk, HeartbeatInterval: 5 * time.Minute}, wsclient.NewInMemory(stack.clk))
	dB := daemon.New(daemon.Config{CloudURL: stack.wsURL(), Token: regB.Token, WorkDir: workB, Provider: "script", Clock: stack.clk, HeartbeatInterval: 5 * time.Minute}, wsclient.NewInMemory(stack.clk))
	dC := daemon.New(daemon.Config{CloudURL: stack.wsURL(), Token: regC.Token, WorkDir: workC, Provider: "script", Clock: stack.clk, HeartbeatInterval: 5 * time.Minute}, wsclient.NewInMemory(stack.clk))

	errChs := make([]chan error, 3)
	for i, d := range []*daemon.Daemon{dA, dB, dC} {
		ch := make(chan error, 1)
		errChs[i] = ch
		go func(dm *daemon.Daemon, out chan error) { out <- dm.Run(dCtx) }(d, ch)
	}
	t.Cleanup(func() {
		dCancel()
		for _, ch := range errChs {
			<-ch
		}
	})

	waitUntil(t, 5*time.Second, "all 3 machines online with local MCP", func() bool {
		ep, sec := dA.LocalMCPEndpoint()
		if ep == "" || sec == "" {
			return false
		}
		list := runMeshctlJSON[c.ListMachinesResponse](t, stack.httpSrv.URL, stack.adminToken, "machine", "list")
		online := map[c.MachineID]bool{}
		for _, m := range list.Machines {
			online[m.ID] = m.Online
		}
		return online[regA.Machine.ID] && online[regB.Machine.ID] && online[regC.Machine.ID]
	})

	epA, secA := dA.LocalMCPEndpoint()

	// 1. Push 5 MiB binary from dA local MCP -> mB (zero tasks, zero peer rules, zero admin token).
	const bigSize = 5 << 20
	bigPayload := make([]byte, bigSize)
	for i := range bigPayload {
		bigPayload[i] = byte((i*31 + 17) & 0xff)
	}
	bigSum := sha256.Sum256(bigPayload)
	wantBigSHA := hex.EncodeToString(bigSum[:])

	if err := os.WriteFile(filepath.Join(workA, "big.bin"), bigPayload, 0o600); err != nil {
		t.Fatal(err)
	}
	pushRes := callLocalMCPTool(t, ctx, epA, secA, c.ToolFilePush, map[string]any{
		"target": regB.Machine.ID,
		"src":    "big.bin",
		"dst":    "recv/big.bin",
	})
	if pushRes.IsError || len(pushRes.Content) == 0 {
		t.Fatalf("mesh_file_push 5MiB failed: %+v", pushRes)
	}
	var pushOut c.FileTransferResult
	if err := json.Unmarshal([]byte(pushRes.Content[0].Text), &pushOut); err != nil {
		t.Fatalf("decode push result: %v (%s)", err, pushRes.Content[0].Text)
	}
	if pushOut.Size != bigSize || pushOut.SHA256 != wantBigSHA || pushOut.State != c.XferDelivered {
		t.Fatalf("unexpected push result: %+v", pushOut)
	}
	gotBig, err := os.ReadFile(filepath.Join(workB, "recv", "big.bin"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotBig, bigPayload) {
		t.Fatalf("5 MiB payload mismatch on mB (len=%d)", len(gotBig))
	}

	// 2. Pull file from mB -> mA via dA local MCP.
	reportBytes := []byte("report-from-mB-line1\nreport-from-mB-line2\n")
	reportSum := sha256.Sum256(reportBytes)
	wantReportSHA := hex.EncodeToString(reportSum[:])
	if err := os.MkdirAll(filepath.Join(workB, "out"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(workB, "out", "report.bin"), reportBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	pullRes := callLocalMCPTool(t, ctx, epA, secA, c.ToolFilePull, map[string]any{
		"target": regB.Machine.ID,
		"src":    "out/report.bin",
		"dst":    "pulled/report.bin",
	})
	if pullRes.IsError || len(pullRes.Content) == 0 {
		t.Fatalf("mesh_file_pull failed: %+v", pullRes)
	}
	var pullOut c.FileTransferResult
	if err := json.Unmarshal([]byte(pullRes.Content[0].Text), &pullOut); err != nil {
		t.Fatalf("decode pull result: %v (%s)", err, pullRes.Content[0].Text)
	}
	if pullOut.SHA256 != wantReportSHA || pullOut.Size != int64(len(reportBytes)) {
		t.Fatalf("unexpected pull result: %+v", pullOut)
	}
	gotReport, err := os.ReadFile(filepath.Join(workA, "pulled", "report.bin"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotReport, reportBytes) {
		t.Fatalf("pulled report mismatch: %q", gotReport)
	}

	// 3. Security boundary: path-jail traversal ../escape.txt must be denied.
	escapeRes := callLocalMCPTool(t, ctx, epA, secA, c.ToolFilePush, map[string]any{
		"target": regB.Machine.ID,
		"src":    "big.bin",
		"dst":    "../escape.txt",
	})
	if !escapeRes.IsError || len(escapeRes.Content) == 0 || !strings.Contains(escapeRes.Content[0].Text, "denied") {
		t.Fatalf("expected denied for ../escape.txt, got %+v", escapeRes)
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(workB), "escape.txt")); !os.IsNotExist(err) {
		t.Fatalf("escape.txt must not exist outside workB, stat err=%v", err)
	}

	// 4. Security boundary: cross-owner push (alice -> bob's mC without peer rule) must be denied.
	crossRes := callLocalMCPTool(t, ctx, epA, secA, c.ToolFilePush, map[string]any{
		"target": regC.Machine.ID,
		"src":    "big.bin",
		"dst":    "steal.bin",
	})
	if !crossRes.IsError || len(crossRes.Content) == 0 || !strings.Contains(crossRes.Content[0].Text, "denied") {
		t.Fatalf("expected denied for cross-owner push to mC, got %+v", crossRes)
	}

	// 5. Partial .meshpart Range resume download + SHA-256 verification.
	created, err := stack.xferSrv.Create(ctx, c.CreateTransferRequest{
		FileName:  "resume-big.bin",
		Size:      bigSize,
		CreatedBy: alice.ID,
		ToMachine: regB.Machine.ID,
	})
	if err != nil {
		t.Fatal(err)
	}
	rt := &rangeCaptureTransport{base: stack.httpSrv.Client().Transport}
	if rt.base == nil {
		rt.base = http.DefaultTransport
	}
	xc := wsclient.XferClient{
		BaseURL:    stack.httpSrv.URL,
		HTTPClient: &http.Client{Transport: rt, Timeout: 15 * time.Second},
	}
	if _, err := xc.UploadFile(ctx, created.Transfer.ID, created.UploadGrant, filepath.Join(workA, "big.bin")); err != nil {
		t.Fatalf("upload for resume test: %v", err)
	}
	resumeDst := filepath.Join(t.TempDir(), "resumed.bin")
	const partialBytes = 1 << 20
	if err := os.WriteFile(resumeDst+".meshpart", bigPayload[:partialBytes], 0o600); err != nil {
		t.Fatal(err)
	}
	gotSHA, gotSize, err := xc.DownloadFile(ctx, created.Transfer.ID, created.DownloadGrant, resumeDst, wantBigSHA)
	if err != nil {
		t.Fatalf("DownloadFile resume: %v", err)
	}
	if gotSHA != wantBigSHA || gotSize != bigSize {
		t.Fatalf("resumed download mismatch: sha=%s size=%d", gotSHA, gotSize)
	}
	resumedBytes, err := os.ReadFile(resumeDst)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(resumedBytes, bigPayload) {
		t.Fatalf("resumed file bytes mismatch")
	}
	rt.mu.Lock()
	sawRange := len(rt.ranges) > 0 && rt.ranges[0] == "bytes=1048576-"
	rt.mu.Unlock()
	if !sawRange {
		t.Fatalf("expected Range bytes=1048576-, observed %v", rt.ranges)
	}

	// 6. CLI `meshctl file ls` with user token (zero admin token).
	t.Setenv("MESH_ADMIN_TOKEN", "")
	t.Setenv("MESH_USER_TOKEN", aliceTok)
	var cliOut bytes.Buffer
	if err := cli.RunWithClient(ctx, []string{"--server", stack.httpSrv.URL, "file", "ls"}, &cliOut, stack.httpSrv.Client()); err != nil {
		t.Fatalf("meshctl file ls: %v", err)
	}
	if !strings.Contains(cliOut.String(), string(created.Transfer.ID)) || !strings.Contains(cliOut.String(), wantBigSHA) {
		t.Fatalf("meshctl file ls missing staged transfer: %s", cliOut.String())
	}
}
