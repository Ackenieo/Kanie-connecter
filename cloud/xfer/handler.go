package xfer

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
)

// HandleHead returns current staged offset/state/hash for a valid upload or download grant.
func (s *Server) HandleHead(w http.ResponseWriter, r *http.Request) {
	id := c.TransferID(r.PathValue("id"))
	grant := extractGrant(r)
	rec, err := s.VerifyGrant(r.Context(), id, "upload", grant)
	if err != nil {
		rec, err = s.VerifyGrant(r.Context(), id, "download", grant)
		if err != nil {
			writeXferErr(w, err)
			return
		}
	}

	received := rec.Received
	if rec.State == c.XferPending || rec.State == c.XferUploading {
		if st, stErr := os.Stat(s.partPath(id)); stErr == nil {
			received = st.Size()
		}
	}
	w.Header().Set(c.HeaderXferReceived, strconv.FormatInt(received, 10))
	w.Header().Set(c.HeaderXferState, string(rec.State))
	if rec.SHA256 != "" {
		w.Header().Set(c.HeaderXferSHA256, rec.SHA256)
	}
	if rec.State == c.XferReady || rec.State == c.XferDelivered {
		w.Header().Set("Content-Length", strconv.FormatInt(rec.Size, 10))
	}
	w.WriteHeader(http.StatusOK)
}

// HandlePut appends/resumes streamed bytes into .part and optionally finalizes
// the file into content-addressed disk storage.
func (s *Server) HandlePut(w http.ResponseWriter, r *http.Request) {
	id := c.TransferID(r.PathValue("id"))
	if _, err := s.VerifyGrant(r.Context(), id, "upload", extractGrant(r)); err != nil {
		writeXferErr(w, err)
		return
	}
	if err := s.acquireSem(r.Context()); err != nil {
		writeXferErr(w, err)
		return
	}
	defer s.releaseSem()

	unlockTransfer := s.lockTransfer(id)
	defer unlockTransfer()

	if cur, gErr := s.store.get(r.Context(), id); gErr != nil {
		writeXferErr(w, gErr)
		return
	} else if cur.State == c.XferReady || cur.State == c.XferDelivered {
		writeXferErr(w, c.Errorf(c.CodeConflict, "transfer %s already finalized", id))
		return
	}

	var offset int64
	if rawOff := strings.TrimSpace(r.Header.Get(c.HeaderXferOffset)); rawOff != "" {
		v, err := strconv.ParseInt(rawOff, 10, 64)
		if err != nil || v < 0 {
			writeXferErr(w, c.Errorf(c.CodeInvalidArgument, "invalid %s", c.HeaderXferOffset))
			return
		}
		offset = v
	}

	partPath := s.partPath(id)
	var currentSize int64
	if st, err := os.Stat(partPath); err == nil {
		currentSize = st.Size()
	} else if !errors.Is(err, os.ErrNotExist) {
		writeXferErr(w, c.Errorf(c.CodeInternal, "stat part failed"))
		return
	}
	if offset != currentSize {
		w.Header().Set(c.HeaderXferReceived, strconv.FormatInt(currentSize, 10))
		writeXferErr(w, c.Errorf(c.CodeConflict, "offset mismatch: got %d expected %d", offset, currentSize))
		return
	}

	if s.cfg.QuotaBytes > 0 && s.stagedDiskBytes() > s.cfg.QuotaBytes {
		_, _ = s.Sweep(r.Context())
	}

	f, err := os.OpenFile(partPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		writeXferErr(w, c.Errorf(c.CodeInternal, "open part failed"))
		return
	}
	src := io.LimitReader(r.Body, s.cfg.MaxFileBytes-currentSize+1)
	if s.cfg.RateLimitBytesPerSec > 0 {
		src = newRateReader(r.Context(), src, s.cfg.RateLimitBytesPerSec)
	}
	buf := make([]byte, 32<<10)
	written, copyErr := io.CopyBuffer(f, src, buf)
	closeErr := f.Close()
	if copyErr != nil {
		writeXferErr(w, c.Errorf(c.CodeUnavailable, "stream upload failed: %v", copyErr))
		return
	}
	if closeErr != nil {
		writeXferErr(w, c.Errorf(c.CodeInternal, "close part failed"))
		return
	}

	newSize := currentSize + written
	if st, sErr := os.Stat(partPath); sErr == nil {
		newSize = st.Size()
	}
	if newSize > s.cfg.MaxFileBytes {
		_ = os.Remove(partPath)
		writeXferErr(w, c.Errorf(c.CodeInvalidArgument, "transfer exceeds max size %d", s.cfg.MaxFileBytes))
		return
	}

	finalHdr := strings.TrimSpace(r.Header.Get(c.HeaderXferFinal))
	if strings.EqualFold(finalHdr, "false") {
		if err := s.store.setUploading(r.Context(), id, newSize); err != nil {
			writeXferErr(w, err)
			return
		}
		rec, err := s.store.get(r.Context(), id)
		if err != nil {
			writeXferErr(w, err)
			return
		}
		w.Header().Set(c.HeaderXferReceived, strconv.FormatInt(newSize, 10))
		writeXferJSON(w, http.StatusOK, rec)
		return
	}

	shaHex, err := fileSHA256(partPath)
	if err != nil {
		writeXferErr(w, err)
		return
	}
	if wantSHA := strings.ToLower(strings.TrimSpace(r.Header.Get(c.HeaderXferSHA256))); wantSHA != "" && wantSHA != shaHex {
		_ = os.Remove(partPath)
		writeXferErr(w, c.Errorf(c.CodeInvalidArgument, "sha256 mismatch: got %s want %s", shaHex, wantSHA))
		return
	}
	s.pinBlob(shaHex)
	if err := s.promotePartToBlob(partPath, shaHex); err != nil {
		s.unpinBlob(shaHex)
		writeXferErr(w, err)
		return
	}
	rec, err := s.store.markReady(r.Context(), id, shaHex, newSize)
	s.unpinBlob(shaHex)
	if err != nil {
		s.removeBlobIfUnreferenced(r.Context(), shaHex)
		writeXferErr(w, err)
		return
	}
	_, _ = s.Sweep(r.Context())
	s.recordAudit(r.Context(), c.AuditXferComplete, string(rec.CreatedBy), rec.CreatedBy, rec.FromMachine, rec.ToMachine, fmt.Sprintf("transfer=%s sha256=%s size=%d", rec.ID, shaHex, newSize), true, "")

	w.Header().Set(c.HeaderXferReceived, strconv.FormatInt(newSize, 10))
	w.Header().Set(c.HeaderXferSHA256, shaHex)
	writeXferJSON(w, http.StatusOK, rec)
}

// HandleGet serves staged content-addressed blobs with RFC 7233 Range support.
func (s *Server) HandleGet(w http.ResponseWriter, r *http.Request) {
	id := c.TransferID(r.PathValue("id"))
	rec, err := s.VerifyGrant(r.Context(), id, "download", extractGrant(r))
	if err != nil {
		writeXferErr(w, err)
		return
	}
	if rec.SHA256 == "" {
		writeXferErr(w, c.Errorf(c.CodeConflict, "transfer has no staged blob"))
		return
	}
	if err := s.acquireSem(r.Context()); err != nil {
		writeXferErr(w, err)
		return
	}
	defer s.releaseSem()

	f, err := os.Open(s.blobPath(rec.SHA256))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			writeXferErr(w, c.Errorf(c.CodeNotFound, "staged blob expired or missing"))
			return
		}
		writeXferErr(w, c.Errorf(c.CodeInternal, "open staged blob failed"))
		return
	}
	defer f.Close()

	safeName := filepath.Base(rec.FileName)
	w.Header().Set(c.HeaderXferSHA256, rec.SHA256)
	w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s"`, strings.ReplaceAll(safeName, `"`, "_")))
	var rw http.ResponseWriter = w
	if s.cfg.RateLimitBytesPerSec > 0 {
		rw = &rateResponseWriter{ResponseWriter: w, ctx: r.Context(), bps: s.cfg.RateLimitBytesPerSec, start: time.Now()}
	}
	http.ServeContent(rw, r, safeName, rec.CreatedAt, f)
}

func extractGrant(r *http.Request) string {
	if g := strings.TrimSpace(r.Header.Get(c.HeaderXferGrant)); g != "" {
		return g
	}
	hdr := r.Header.Get("Authorization")
	const prefix = "Bearer "
	if len(hdr) >= len(prefix) && strings.EqualFold(hdr[:len(prefix)], prefix) {
		return strings.TrimSpace(hdr[len(prefix):])
	}
	return ""
}

func fileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", c.Errorf(c.CodeInternal, "open part for hash failed")
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.CopyBuffer(h, f, make([]byte, 32<<10)); err != nil {
		return "", c.Errorf(c.CodeInternal, "hash part failed")
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

type rateReader struct {
	ctx   context.Context
	r     io.Reader
	bps   int64
	start time.Time
	total int64
}

func newRateReader(ctx context.Context, r io.Reader, bps int64) *rateReader {
	return &rateReader{ctx: ctx, r: r, bps: bps, start: time.Now()}
}

func (rr *rateReader) Read(p []byte) (int, error) {
	n, err := rr.r.Read(p)
	if n > 0 && rr.bps > 0 {
		rr.total += int64(n)
		throttleWait(rr.ctx, rr.start, rr.total, rr.bps)
	}
	return n, err
}

type rateResponseWriter struct {
	http.ResponseWriter
	ctx   context.Context
	bps   int64
	start time.Time
	total int64
}

func (rw *rateResponseWriter) Write(p []byte) (int, error) {
	n, err := rw.ResponseWriter.Write(p)
	if n > 0 && rw.bps > 0 {
		rw.total += int64(n)
		throttleWait(rw.ctx, rw.start, rw.total, rw.bps)
	}
	return n, err
}

func throttleWait(ctx context.Context, start time.Time, total, bps int64) {
	want := time.Duration(float64(total) / float64(bps) * float64(time.Second))
	if elapsed := time.Since(start); want > elapsed {
		t := time.NewTimer(want - elapsed)
		defer t.Stop()
		select {
		case <-t.C:
		case <-ctx.Done():
		}
	}
}

func writeXferJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeXferErr(w http.ResponseWriter, err error) {
	var ce *c.Error
	if !errors.As(err, &ce) {
		ce = c.Errorf(c.CodeInternal, "%s", err.Error())
	}
	writeXferJSON(w, c.HTTPStatus(ce.Code), ce)
}
