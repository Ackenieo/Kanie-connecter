package xfer_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/machine-mesh/mesh/cloud/xfer"
	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/contracts/fakes"
)

func TestXferUploadResumeDownloadRangeAndAuth(t *testing.T) {
	clk := fakes.NewClock()
	srv, err := xfer.NewServer(xfer.Config{
		RootDir:      t.TempDir(),
		MaxFileBytes: 10 << 20,
		QuotaBytes:   20 << 20,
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
	payload := bytes.Repeat([]byte("mesh-xfer-chunk-0123456789ABCDEF"), 1024) // 32 KiB
	wantHash := sha256.Sum256(payload)
	wantSHA := hex.EncodeToString(wantHash[:])

	created, err := srv.Create(ctx, c.CreateTransferRequest{
		FileName:    "artifact.bin",
		Size:        int64(len(payload)),
		FromMachine: c.NewMachineID(),
		ToMachine:   c.NewMachineID(),
		CreatedBy:   c.NewUserID(),
	})
	if err != nil {
		t.Fatal(err)
	}
	itemURL := ts.URL + "/v1/xfer/" + string(created.Transfer.ID)

	// 1. Download grant cannot upload (401).
	badReq, _ := http.NewRequest(http.MethodPut, itemURL, bytes.NewReader(payload[:100]))
	badReq.Header.Set(c.HeaderXferGrant, created.DownloadGrant)
	badResp, err := http.DefaultClient.Do(badReq)
	if err != nil {
		t.Fatal(err)
	}
	badResp.Body.Close()
	if badResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 with download grant on PUT, got %d", badResp.StatusCode)
	}

	// 2. Partial chunk upload (first half, X-Mesh-Final: false).
	half := len(payload) / 2
	req1, _ := http.NewRequest(http.MethodPut, itemURL, bytes.NewReader(payload[:half]))
	req1.Header.Set(c.HeaderXferGrant, created.UploadGrant)
	req1.Header.Set(c.HeaderXferOffset, "0")
	req1.Header.Set(c.HeaderXferFinal, "false")
	resp1, err := http.DefaultClient.Do(req1)
	if err != nil {
		t.Fatal(err)
	}
	resp1.Body.Close()
	if resp1.StatusCode != http.StatusOK {
		t.Fatalf("chunk 1 failed: %d", resp1.StatusCode)
	}

	// 3. HEAD returns exact resume offset.
	hReq, _ := http.NewRequest(http.MethodHead, itemURL, nil)
	hReq.Header.Set(c.HeaderXferGrant, created.UploadGrant)
	hResp, err := http.DefaultClient.Do(hReq)
	if err != nil {
		t.Fatal(err)
	}
	hResp.Body.Close()
	if hResp.Header.Get(c.HeaderXferReceived) != strconv.Itoa(half) {
		t.Fatalf("HEAD received=%q want=%d", hResp.Header.Get(c.HeaderXferReceived), half)
	}

	// 4. Wrong offset -> 409 Conflict with X-Mesh-Received-Bytes.
	misReq, _ := http.NewRequest(http.MethodPut, itemURL, bytes.NewReader(payload[half:]))
	misReq.Header.Set(c.HeaderXferGrant, created.UploadGrant)
	misReq.Header.Set(c.HeaderXferOffset, "0")
	misResp, err := http.DefaultClient.Do(misReq)
	if err != nil {
		t.Fatal(err)
	}
	misResp.Body.Close()
	if misResp.StatusCode != http.StatusConflict || misResp.Header.Get(c.HeaderXferReceived) != strconv.Itoa(half) {
		t.Fatalf("expected 409 conflict with received=%d, got status=%d hdr=%q", half, misResp.StatusCode, misResp.Header.Get(c.HeaderXferReceived))
	}

	// 5. Final chunk with SHA-256 verification.
	req2, _ := http.NewRequest(http.MethodPut, itemURL, bytes.NewReader(payload[half:]))
	req2.Header.Set(c.HeaderXferGrant, created.UploadGrant)
	req2.Header.Set(c.HeaderXferOffset, strconv.Itoa(half))
	req2.Header.Set(c.HeaderXferFinal, "true")
	req2.Header.Set(c.HeaderXferSHA256, wantSHA)
	resp2, err := http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatal(err)
	}
	var rec c.TransferRecord
	_ = json.NewDecoder(resp2.Body).Decode(&rec)
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK || rec.State != c.XferReady || rec.SHA256 != wantSHA {
		t.Fatalf("finalize failed: status=%d rec=%+v", resp2.StatusCode, rec)
	}

	// 6. Download with Range header -> 206 Partial Content.
	dlReq, _ := http.NewRequest(http.MethodGet, itemURL, nil)
	dlReq.Header.Set(c.HeaderXferGrant, created.DownloadGrant)
	dlReq.Header.Set("Range", "bytes="+strconv.Itoa(half)+"-")
	dlResp, err := http.DefaultClient.Do(dlReq)
	if err != nil {
		t.Fatal(err)
	}
	tail, _ := io.ReadAll(dlResp.Body)
	dlResp.Body.Close()
	if dlResp.StatusCode != http.StatusPartialContent || !bytes.Equal(tail, payload[half:]) {
		t.Fatalf("Range GET status=%d len=%d want=%d", dlResp.StatusCode, len(tail), len(payload)-half)
	}

	// 7. Grant expiry rejects download with 401.
	clk.Advance(c.DefaultXferGrantTTL + time.Second)
	expReq, _ := http.NewRequest(http.MethodGet, itemURL, nil)
	expReq.Header.Set(c.HeaderXferGrant, created.DownloadGrant)
	expResp, err := http.DefaultClient.Do(expReq)
	if err != nil {
		t.Fatal(err)
	}
	expResp.Body.Close()
	if expResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 after grant expiry, got %d", expResp.StatusCode)
	}
}

func TestXferSemaphoreQuotaAndTTLGC(t *testing.T) {
	clk := fakes.NewClock()
	srv, err := xfer.NewServer(xfer.Config{
		RootDir:       t.TempDir(),
		MaxConcurrent: 1,
		QuotaBytes:    300,
		TTL:           time.Hour,
		Clock:         clk,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	// Stage 2 files of 200 bytes each; QuotaBytes=300 must evict the first.
	r1, err := srv.StageReader(ctx, c.CreateTransferRequest{FileName: "a.bin"}, strings.NewReader(strings.Repeat("a", 200)))
	if err != nil {
		t.Fatal(err)
	}
	clk.Advance(time.Second)
	r2, err := srv.StageReader(ctx, c.CreateTransferRequest{FileName: "b.bin"}, strings.NewReader(strings.Repeat("b", 200)))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := srv.Get(ctx, r1.Transfer.ID); !c.IsCode(err, c.CodeNotFound) {
		t.Fatalf("expected first transfer evicted by quota, got %v", err)
	}
	if got, err := srv.Get(ctx, r2.Transfer.ID); err != nil || got.State != c.XferReady {
		t.Fatalf("expected second transfer kept, got %+v err=%v", got, err)
	}

	// Advance past TTL and verify Sweep cleans r2.
	clk.Advance(time.Hour + time.Second)
	removed, err := srv.Sweep(ctx)
	if err != nil || removed < 1 {
		t.Fatalf("expected >=1 swept on TTL expiry, got %d err=%v", removed, err)
	}
	if _, err := srv.Get(ctx, r2.Transfer.ID); !c.IsCode(err, c.CodeNotFound) {
		t.Fatalf("expected r2 removed after TTL sweep, got %v", err)
	}

	// Verify semaphore rejects cancelled waiter with 503 when saturated.
	cr1, _ := srv.Create(ctx, c.CreateTransferRequest{FileName: "slow.bin"})
	cr2, _ := srv.Create(ctx, c.CreateTransferRequest{FileName: "wait.bin"})
	entered := make(chan struct{})
	release := make(chan struct{})
	done1 := make(chan struct{})
	go func() {
		defer close(done1)
		req1 := httptest.NewRequest(http.MethodPut, "/v1/xfer/"+string(cr1.Transfer.ID), &blockingReader{
			entered: entered,
			release: release,
		})
		req1.SetPathValue("id", string(cr1.Transfer.ID))
		req1.Header.Set(c.HeaderXferGrant, cr1.UploadGrant)
		srv.HandlePut(httptest.NewRecorder(), req1)
	}()
	<-entered

	ctx2, cancel2 := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel2()
	req2 := httptest.NewRequest(http.MethodPut, "/v1/xfer/"+string(cr2.Transfer.ID), strings.NewReader("x")).WithContext(ctx2)
	req2.SetPathValue("id", string(cr2.Transfer.ID))
	req2.Header.Set(c.HeaderXferGrant, cr2.UploadGrant)
	rec2 := httptest.NewRecorder()
	srv.HandlePut(rec2, req2)
	close(release)
	<-done1
	if rec2.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 Service Unavailable when semaphore full, got %d (%s)", rec2.Code, rec2.Body.String())
	}
}

func TestXferConcurrentPutSerializedAndNoCorruption(t *testing.T) {
	clk := fakes.NewClock()
	srv, err := xfer.NewServer(xfer.Config{
		RootDir:       t.TempDir(),
		MaxConcurrent: 4,
		MaxFileBytes:  1024,
		Clock:         clk,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	cr, err := srv.Create(ctx, c.CreateTransferRequest{FileName: "race.bin"})
	if err != nil {
		t.Fatal(err)
	}
	payload := strings.Repeat("Z", 512)
	var wg sync.WaitGroup
	codes := make([]int, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			req := httptest.NewRequest(http.MethodPut, "/v1/xfer/"+string(cr.Transfer.ID), strings.NewReader(payload))
			req.SetPathValue("id", string(cr.Transfer.ID))
			req.Header.Set(c.HeaderXferGrant, cr.UploadGrant)
			req.Header.Set(c.HeaderXferOffset, "0")
			rec := httptest.NewRecorder()
			srv.HandlePut(rec, req)
			codes[idx] = rec.Code
		}(i)
	}
	wg.Wait()
	okCount := 0
	for _, code := range codes {
		if code == http.StatusOK {
			okCount++
		}
	}
	if okCount != 1 {
		t.Fatalf("expected exactly one concurrent PUT at offset=0 to succeed, got codes=%v", codes)
	}
	got, err := srv.Get(ctx, cr.Transfer.ID)
	if err != nil || got.Size != 512 {
		t.Fatalf("expected intact 512-byte staged file, got %+v err=%v", got, err)
	}
}

type blockingReader struct {
	entered chan struct{}
	release chan struct{}
	once    bool
}

func (b *blockingReader) Read(p []byte) (int, error) {
	if !b.once {
		b.once = true
		close(b.entered)
		<-b.release
	}
	return 0, io.EOF
}
