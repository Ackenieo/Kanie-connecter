package wsclient

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/Ackenieo/ssrconnecter/cloud/xfer"
	c "github.com/Ackenieo/ssrconnecter/contracts"
	"github.com/Ackenieo/ssrconnecter/contracts/fakes"
)

func TestResolveAllowedPath(t *testing.T) {
	base := t.TempDir()
	root := filepath.Join(base, "work")
	outside := filepath.Join(base, "outside")
	_ = os.MkdirAll(root, 0o755)
	_ = os.MkdirAll(outside, 0o755)

	got, err := ResolveAllowedPath("sub/file.txt", []string{root})
	if err != nil {
		t.Fatalf("relative inside root failed: %v", err)
	}
	wantAbs, _ := filepath.EvalSymlinks(root)
	if got != filepath.Join(wantAbs, "sub", "file.txt") {
		t.Fatalf("got=%q want prefix=%q", got, wantAbs)
	}

	for _, bad := range []string{"../outside/secret.txt", filepath.Join(outside, "secret.txt")} {
		if _, err := ResolveAllowedPath(bad, []string{root}); !c.IsCode(err, c.CodeDenied) {
			t.Fatalf("path %q expected CodeDenied, got %v", bad, err)
		}
	}

	// Symlink pointing outside root must be rejected (best-effort if OS lacks symlink priv).
	linkPath := filepath.Join(root, "escape-link")
	if err := os.Symlink(outside, linkPath); err == nil {
		if _, err := ResolveAllowedPath("escape-link/secret.txt", []string{root}); !c.IsCode(err, c.CodeDenied) {
			t.Fatalf("symlink escape expected CodeDenied, got %v", err)
		}
	}
}

func TestXferClientUploadAndResumeDownload(t *testing.T) {
	clk := fakes.NewClock()
	srv, err := xfer.NewServer(xfer.Config{
		RootDir:      t.TempDir(),
		MaxFileBytes: 10 << 20,
		Clock:        clk,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("HEAD "+c.RouteXferItem, srv.HandleHead)
	mux.HandleFunc("PUT "+c.RouteXferItem, srv.HandlePut)
	mux.HandleFunc("GET "+c.RouteXferItem, srv.HandleGet)
	ts := httptest.NewServer(mux)
	defer ts.Close()

	ctx := context.Background()
	data := bytes.Repeat([]byte("chunk-resume-payload-0123456789!"), 2048) // 64 KiB
	sum := sha256.Sum256(data)
	wantSHA := hex.EncodeToString(sum[:])

	srcPath := filepath.Join(t.TempDir(), "src.bin")
	if err := os.WriteFile(srcPath, data, 0o644); err != nil {
		t.Fatal(err)
	}

	created, err := srv.Create(ctx, c.CreateTransferRequest{
		FileName: "src.bin",
		Size:     int64(len(data)),
	})
	if err != nil {
		t.Fatal(err)
	}

	cl := &XferClient{
		BaseURL:    ts.URL,
		HTTPClient: ts.Client(),
		ChunkSize:  16 << 10, // force 4 sequential chunks
	}
	rec, err := cl.UploadFile(ctx, created.Transfer.ID, created.UploadGrant, srcPath)
	if err != nil {
		t.Fatalf("UploadFile: %v", err)
	}
	if rec.State != c.XferReady || rec.SHA256 != wantSHA {
		t.Fatalf("unexpected upload rec: %+v", rec)
	}

	// Pre-populate partial .meshpart with first 20 KiB to exercise Range resume.
	dstDir := t.TempDir()
	dstPath := filepath.Join(dstDir, "out.bin")
	if err := os.WriteFile(dstPath+".meshpart", data[:20<<10], 0o644); err != nil {
		t.Fatal(err)
	}
	gotSHA, gotSize, err := cl.DownloadFile(ctx, created.Transfer.ID, created.DownloadGrant, dstPath, wantSHA)
	if err != nil {
		t.Fatalf("DownloadFile resume: %v", err)
	}
	if gotSHA != wantSHA || gotSize != int64(len(data)) {
		t.Fatalf("got sha=%s size=%d want sha=%s size=%d", gotSHA, gotSize, wantSHA, len(data))
	}
	gotBytes, err := os.ReadFile(dstPath)
	if err != nil || !bytes.Equal(gotBytes, data) {
		t.Fatalf("downloaded bytes mismatch: err=%v len=%d", err, len(gotBytes))
	}

	// Wrong expectedSHA256 must fail and delete corrupt part.
	badDst := filepath.Join(dstDir, "bad.bin")
	if _, _, err := cl.DownloadFile(ctx, created.Transfer.ID, created.DownloadGrant, badDst, "0000"); !c.IsCode(err, c.CodeConflict) {
		t.Fatalf("expected CodeConflict on sha mismatch, got %v", err)
	}
	if _, err := os.Stat(badDst); !os.IsNotExist(err) {
		t.Fatal("badDst should not exist after sha mismatch")
	}
}
