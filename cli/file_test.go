package cli

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

func TestCLIFilePutGetList(t *testing.T) {
	dir := t.TempDir()
	srcFile := filepath.Join(dir, "upload.bin")
	payload := []byte("file-transfer-cli-payload-0123456789")
	if err := os.WriteFile(srcFile, payload, 0o600); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(payload)
	wantSHA := hex.EncodeToString(sum[:])
	xferID := c.TransferID("xfr_01testclifile000000000000001")

	var stored []byte
	var gotAuth []string
	var deliveredTo c.MachineID
	var fetchedFrom c.MachineID

	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/xfer", func(w http.ResponseWriter, r *http.Request) {
		gotAuth = append(gotAuth, r.Header.Get("Authorization"))
		var req c.CreateTransferRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(c.CreateTransferResponse{
			Transfer: c.TransferRecord{
				ID:          xferID,
				State:       c.XferPending,
				FileName:    req.FileName,
				Size:        req.Size,
				FromMachine: req.FromMachine,
				ToMachine:   req.ToMachine,
			},
			UploadGrant:   "up-grant",
			DownloadGrant: "dl-grant",
		})
	})
	mux.HandleFunc("PUT /v1/xfer/{id}", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get(c.HeaderXferGrant) != "up-grant" {
			http.Error(w, "bad grant", http.StatusForbidden)
			return
		}
		var err error
		stored, err = io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(c.TransferRecord{
			ID:       xferID,
			State:    c.XferReady,
			FileName: "upload.bin",
			Size:     int64(len(stored)),
			SHA256:   wantSHA,
		})
	})
	mux.HandleFunc("POST /v1/xfer/{id}/deliver", func(w http.ResponseWriter, r *http.Request) {
		var req c.TransferDeliverRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		deliveredTo = req.Machine
		_ = json.NewEncoder(w).Encode(c.XferDone{
			Transfer: xferID,
			SHA256:   wantSHA,
			Size:     int64(len(stored)),
		})
	})
	mux.HandleFunc("POST /v1/xfer/{id}/fetch", func(w http.ResponseWriter, r *http.Request) {
		var req c.TransferFetchRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		fetchedFrom = req.Machine
		_ = json.NewEncoder(w).Encode(c.TransferRecord{
			ID:       xferID,
			State:    c.XferReady,
			FileName: "remote.bin",
			Size:     int64(len(stored)),
			SHA256:   wantSHA,
		})
	})
	mux.HandleFunc("HEAD /v1/xfer/{id}", func(w http.ResponseWriter, r *http.Request) {
		g := r.Header.Get(c.HeaderXferGrant)
		if g != "up-grant" && g != "dl-grant" {
			http.Error(w, "bad grant", http.StatusForbidden)
			return
		}
		w.Header().Set(c.HeaderXferReceived, "0")
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("GET /v1/xfer/{id}", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get(c.HeaderXferGrant) != "dl-grant" {
			http.Error(w, "bad download grant", http.StatusForbidden)
			return
		}
		w.Header().Set("Content-Length", "36")
		_, _ = w.Write(stored)
	})
	mux.HandleFunc("GET /v1/xfer", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(c.ListTransfersResponse{
			Transfers: []c.TransferRecord{{
				ID:       xferID,
				State:    c.XferDelivered,
				FileName: "upload.bin",
				Size:     int64(len(stored)),
				SHA256:   wantSHA,
			}},
		})
	})

	srv := httptest.NewServer(mux)
	defer srv.Close()

	t.Setenv("MESH_ADMIN_TOKEN", "")
	t.Setenv("MESH_USER_TOKEN", "usr-tok-123")

	var out bytes.Buffer
	if err := RunWithClient(context.Background(), []string{
		"--server", srv.URL,
		"file", "put", srcFile, "mch_target:out/upload.bin",
	}, &out, srv.Client()); err != nil {
		t.Fatalf("file put: %v", err)
	}
	if !strings.Contains(out.String(), "delivered "+string(xferID)) {
		t.Fatalf("unexpected put output: %s", out.String())
	}
	if deliveredTo != "mch_target" || !bytes.Equal(stored, payload) {
		t.Fatalf("unexpected upload/deliver state: machine=%s bytes=%d", deliveredTo, len(stored))
	}
	if len(gotAuth) == 0 || gotAuth[0] != "Bearer usr-tok-123" {
		t.Fatalf("expected MESH_USER_TOKEN bearer auth, got %v", gotAuth)
	}

	out.Reset()
	dstFile := filepath.Join(dir, "downloaded.bin")
	if err := RunWithClient(context.Background(), []string{
		"--server", srv.URL,
		"file", "get", "mch_source:in/remote.bin", dstFile,
	}, &out, srv.Client()); err != nil {
		t.Fatalf("file get: %v", err)
	}
	gotBytes, err := os.ReadFile(dstFile)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotBytes, payload) || fetchedFrom != "mch_source" {
		t.Fatalf("downloaded mismatch: machine=%s len=%d", fetchedFrom, len(gotBytes))
	}

	out.Reset()
	if err := RunWithClient(context.Background(), []string{
		"--server", srv.URL,
		"file", "ls",
	}, &out, srv.Client()); err != nil {
		t.Fatalf("file ls: %v", err)
	}
	if !strings.Contains(out.String(), string(xferID)) || !strings.Contains(out.String(), wantSHA) {
		t.Fatalf("unexpected ls output: %s", out.String())
	}
}
