package daemon

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/Ackenieo/ssrconnecter/cloud/xfer"
	c "github.com/Ackenieo/ssrconnecter/contracts"
	"github.com/Ackenieo/ssrconnecter/contracts/fakes"
)

func TestDaemonHandleXferOfferDownloadAndUpload(t *testing.T) {
	workDir := t.TempDir()
	clk := fakes.NewClock()
	xfSrv, err := xfer.NewServer(xfer.Config{
		RootDir:      t.TempDir(),
		MaxFileBytes: 10 << 20,
		Clock:        clk,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}

	dlPayload := []byte("daemon-offer-download-payload")
	staged, err := xfSrv.StageReader(context.Background(), c.CreateTransferRequest{
		FileName: "from_cloud.txt",
	}, strings.NewReader(string(dlPayload)))
	if err != nil {
		t.Fatal(err)
	}
	upSlot, err := xfSrv.Create(context.Background(), c.CreateTransferRequest{
		FileName: "from_daemon.txt",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(workDir, "send_me.txt"), []byte("daemon-offer-upload-payload"), 0o644); err != nil {
		t.Fatal(err)
	}

	doneCh := make(chan c.XferDone, 3)
	mux := http.NewServeMux()
	mux.HandleFunc("HEAD "+c.RouteXferItem, xfSrv.HandleHead)
	mux.HandleFunc("PUT "+c.RouteXferItem, xfSrv.HandlePut)
	mux.HandleFunc("GET "+c.RouteXferItem, xfSrv.HandleGet)
	mux.HandleFunc("GET /v1/machine/connect", func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		ctx := r.Context()
		_, _, _ = conn.Read(ctx) // hello
		sendFrame(ctx, conn, c.MsgWelcome, c.Welcome{
			Session: "sx", ServerTime: clk.Now(), HeartbeatSeconds: 30, LeaseSeconds: 90,
		})

		// 1. Valid download offer -> writes inside WorkDir.
		sendFrame(ctx, conn, c.MsgXferOffer, c.XferOffer{
			Transfer:       staged.Transfer.ID,
			Direction:      "download",
			Path:           "sub/got.txt",
			Grant:          staged.DownloadGrant,
			ExpectedSHA256: staged.Transfer.SHA256,
		})
		// 2. Valid upload offer -> reads from WorkDir.
		sendFrame(ctx, conn, c.MsgXferOffer, c.XferOffer{
			Transfer:  upSlot.Transfer.ID,
			Direction: "upload",
			Path:      "send_me.txt",
			Grant:     upSlot.UploadGrant,
		})
		// 3. Escaping path offer -> must reply with CodeDenied error.
		sendFrame(ctx, conn, c.MsgXferOffer, c.XferOffer{
			Transfer:  c.NewTransferID(),
			Direction: "download",
			Path:      "../escape.txt",
			Grant:     staged.DownloadGrant,
		})

		for {
			_, raw, err := conn.Read(ctx)
			if err != nil {
				return
			}
			var env c.Envelope
			if json.Unmarshal(raw, &env) != nil {
				continue
			}
			if env.Type == c.MsgXferDone {
				var xd c.XferDone
				_ = env.Decode(&xd)
				doneCh <- xd
			}
		}
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	d := New(Config{
		CloudURL:          "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/machine/connect",
		XferURL:           srv.URL,
		Token:             "mt_test",
		WorkDir:           workDir,
		MachineID:         c.NewMachineID(),
		Clock:             clk,
		ReconnectBase:     10 * time.Millisecond,
		ReconnectMax:      50 * time.Millisecond,
		HeartbeatInterval: time.Minute,
	}, fakes.NewWorkspace(clk))

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	runErr := make(chan error, 1)
	go func() { runErr <- d.Run(ctx) }()

	got := map[c.TransferID]c.XferDone{}
	for i := 0; i < 3; i++ {
		xd := <-doneCh
		got[xd.Transfer] = xd
	}
	cancel()
	if err := <-runErr; err != nil {
		t.Fatalf("daemon run err: %v", err)
	}

	if d1 := got[staged.Transfer.ID]; d1.Error != nil || d1.Size != int64(len(dlPayload)) {
		t.Fatalf("download offer failed: %+v", d1)
	}
	if b, err := os.ReadFile(filepath.Join(workDir, "sub", "got.txt")); err != nil || string(b) != string(dlPayload) {
		t.Fatalf("downloaded file mismatch: %q err=%v", string(b), err)
	}
	if u1 := got[upSlot.Transfer.ID]; u1.Error != nil || u1.Size != int64(len("daemon-offer-upload-payload")) {
		t.Fatalf("upload offer failed: %+v", u1)
	}
	var sawDenied bool
	for id, xd := range got {
		if id != staged.Transfer.ID && id != upSlot.Transfer.ID {
			if xd.Error != nil && xd.Error.Code == c.CodeDenied {
				sawDenied = true
			}
		}
	}
	if !sawDenied {
		t.Fatalf("expected CodeDenied for escaping path offer, got %+v", got)
	}
}
