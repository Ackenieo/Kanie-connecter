package wsclient

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
)

const defaultXferChunkSize int64 = 4 << 20

// XferClient streams files to/from cloud /v1/xfer/{id} with resume support
// and atomic .meshpart rename on download.
type XferClient struct {
	BaseURL    string
	HTTPClient *http.Client
	ChunkSize  int64
}

// ResolveAllowedPath resolves rawPath relative to allowedRoots[0] (when not
// absolute), resolves symlinks along the deepest existing ancestor, and ensures
// the resulting path resides inside one of allowedRoots.
func ResolveAllowedPath(rawPath string, allowedRoots []string) (string, error) {
	rawPath = strings.TrimSpace(rawPath)
	if rawPath == "" {
		return "", c.Errorf(c.CodeInvalidArgument, "file path is required")
	}
	if len(allowedRoots) == 0 {
		return "", c.Errorf(c.CodeDenied, "no allowed filesystem roots configured")
	}

	resolvedRoots := make([]string, 0, len(allowedRoots))
	for _, root := range allowedRoots {
		if strings.TrimSpace(root) == "" {
			continue
		}
		absRoot, err := filepath.Abs(root)
		if err != nil {
			continue
		}
		resolvedRoots = append(resolvedRoots, resolveDeepestPath(absRoot))
	}
	if len(resolvedRoots) == 0 {
		return "", c.Errorf(c.CodeDenied, "no valid filesystem roots configured")
	}

	candidate := rawPath
	if !filepath.IsAbs(candidate) {
		candidate = filepath.Join(resolvedRoots[0], candidate)
	}
	absCand, err := filepath.Abs(candidate)
	if err != nil {
		return "", c.Errorf(c.CodeInvalidArgument, "invalid path %q: %v", rawPath, err)
	}
	resolved := resolveDeepestPath(absCand)

	for _, root := range resolvedRoots {
		if isWithinRoot(resolved, root) {
			return resolved, nil
		}
	}
	return "", c.Errorf(c.CodeDenied, "path %q is outside allowed workspace roots", rawPath)
}

func resolveDeepestPath(absPath string) string {
	clean := filepath.Clean(absPath)
	if eval, err := filepath.EvalSymlinks(clean); err == nil {
		return filepath.Clean(eval)
	}
	var tail []string
	cur := clean
	for {
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
		if eval, err := filepath.EvalSymlinks(cur); err == nil {
			parts := append([]string{filepath.Clean(eval)}, reversedStrings(tail)...)
			return filepath.Clean(filepath.Join(parts...))
		}
	}
	return clean
}

func reversedStrings(in []string) []string {
	out := make([]string, len(in))
	for i := range in {
		out[i] = in[len(in)-1-i]
	}
	return out
}

func isWithinRoot(target, root string) bool {
	if runtime.GOOS == "windows" {
		target = strings.ToLower(target)
		root = strings.ToLower(root)
	}
	rel, err := filepath.Rel(root, target)
	if err != nil {
		return false
	}
	return rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)))
}

func (x *XferClient) client() *http.Client {
	if x.HTTPClient != nil {
		return x.HTTPClient
	}
	return &http.Client{Timeout: 5 * time.Minute}
}

func (x *XferClient) itemURL(id c.TransferID) string {
	return strings.TrimRight(x.BaseURL, "/") + "/v1/xfer/" + string(id)
}

// UploadFile streams filePath to /v1/xfer/{id}, resuming from HEAD offset.
func (x *XferClient) UploadFile(ctx context.Context, xferID c.TransferID, grant, filePath string) (c.TransferRecord, error) {
	info, err := os.Stat(filePath)
	if err != nil {
		return c.TransferRecord{}, c.Errorf(c.CodeNotFound, "stat upload file: %v", err)
	}
	if info.IsDir() {
		return c.TransferRecord{}, c.Errorf(c.CodeInvalidArgument, "cannot upload directory %q", filePath)
	}
	totalSize := info.Size()
	if totalSize > c.MaxTransferBytes {
		return c.TransferRecord{}, c.Errorf(c.CodeInvalidArgument, "file size %d exceeds limit %d", totalSize, c.MaxTransferBytes)
	}
	shaHex, err := computeFileSHA256(filePath)
	if err != nil {
		return c.TransferRecord{}, err
	}

	offset, err := x.headOffset(ctx, xferID, grant)
	if err != nil {
		return c.TransferRecord{}, err
	}
	if offset > totalSize {
		return c.TransferRecord{}, c.Errorf(c.CodeConflict, "remote offset %d exceeds local size %d", offset, totalSize)
	}

	f, err := os.Open(filePath)
	if err != nil {
		return c.TransferRecord{}, c.Errorf(c.CodeInternal, "open upload file: %v", err)
	}
	defer f.Close()

	chunkSize := x.ChunkSize
	if chunkSize <= 0 {
		chunkSize = defaultXferChunkSize
	}

	var finalRec c.TransferRecord
	for {
		rem := totalSize - offset
		chunkLen := min(rem, chunkSize)
		isFinal := offset+chunkLen >= totalSize
		if _, err := f.Seek(offset, io.SeekStart); err != nil {
			return c.TransferRecord{}, c.Errorf(c.CodeInternal, "seek upload file: %v", err)
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodPut, x.itemURL(xferID), io.LimitReader(f, chunkLen))
		if err != nil {
			return c.TransferRecord{}, c.Errorf(c.CodeInvalidArgument, "build upload request: %v", err)
		}
		req.ContentLength = chunkLen
		req.Header.Set(c.HeaderXferGrant, grant)
		req.Header.Set(c.HeaderXferOffset, strconv.FormatInt(offset, 10))
		if isFinal {
			req.Header.Set(c.HeaderXferFinal, "true")
			req.Header.Set(c.HeaderXferSHA256, shaHex)
		} else {
			req.Header.Set(c.HeaderXferFinal, "false")
		}

		resp, err := x.client().Do(req)
		if err != nil {
			return c.TransferRecord{}, c.Errorf(c.CodeUnavailable, "upload chunk failed: %v", err)
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		resp.Body.Close()
		if readErr != nil {
			return c.TransferRecord{}, c.Errorf(c.CodeUnavailable, "read upload response: %v", readErr)
		}
		if resp.StatusCode >= http.StatusBadRequest {
			return c.TransferRecord{}, decodeHTTPError(resp.StatusCode, body)
		}
		if err := json.Unmarshal(body, &finalRec); err != nil {
			return c.TransferRecord{}, c.Errorf(c.CodeInternal, "decode transfer record: %v", err)
		}

		offset += chunkLen
		if isFinal {
			return finalRec, nil
		}
	}
}

func (x *XferClient) headOffset(ctx context.Context, xferID c.TransferID, grant string) (int64, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, x.itemURL(xferID), nil)
	if err != nil {
		return 0, c.Errorf(c.CodeInvalidArgument, "build HEAD request: %v", err)
	}
	req.Header.Set(c.HeaderXferGrant, grant)
	resp, err := x.client().Do(req)
	if err != nil {
		return 0, c.Errorf(c.CodeUnavailable, "HEAD transfer failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode >= http.StatusBadRequest {
		return 0, c.Errorf(c.CodeFromHTTP(resp.StatusCode), "HEAD transfer returned %d", resp.StatusCode)
	}
	raw := strings.TrimSpace(resp.Header.Get(c.HeaderXferReceived))
	if raw == "" {
		return 0, nil
	}
	off, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || off < 0 {
		return 0, c.Errorf(c.CodeInternal, "invalid %s %q", c.HeaderXferReceived, raw)
	}
	return off, nil
}

// DownloadFile streams /v1/xfer/{id} into <dstPath>.meshpart (resuming via Range),
// verifies SHA-256, and atomically renames to dstPath.
func (x *XferClient) DownloadFile(ctx context.Context, xferID c.TransferID, grant, dstPath, expectedSHA256 string) (string, int64, error) {
	if dir := filepath.Dir(dstPath); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return "", 0, c.Errorf(c.CodeInternal, "create dst dir: %v", err)
		}
	}

	partPath := dstPath + ".meshpart"
	var existing int64
	if st, err := os.Lstat(partPath); err == nil {
		if st.Mode()&os.ModeSymlink != 0 {
			return "", 0, c.Errorf(c.CodeDenied, "refusing symlink part file")
		}
		existing = st.Size()
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, x.itemURL(xferID), nil)
	if err != nil {
		return "", 0, c.Errorf(c.CodeInvalidArgument, "build download request: %v", err)
	}
	req.Header.Set(c.HeaderXferGrant, grant)
	if existing > 0 {
		req.Header.Set("Range", "bytes="+strconv.FormatInt(existing, 10)+"-")
	}

	resp, err := x.client().Do(req)
	if err != nil {
		return "", 0, c.Errorf(c.CodeUnavailable, "download request failed: %v", err)
	}
	if resp.StatusCode == http.StatusRequestedRangeNotSatisfiable && existing > 0 {
		resp.Body.Close()
		_ = os.Remove(partPath)
		existing = 0
		req2, _ := http.NewRequestWithContext(ctx, http.MethodGet, x.itemURL(xferID), nil)
		req2.Header.Set(c.HeaderXferGrant, grant)
		resp, err = x.client().Do(req2)
		if err != nil {
			return "", 0, c.Errorf(c.CodeUnavailable, "download retry failed: %v", err)
		}
	}
	defer resp.Body.Close()

	if resp.StatusCode >= http.StatusBadRequest {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		return "", 0, decodeHTTPError(resp.StatusCode, body)
	}

	flags := os.O_CREATE | os.O_WRONLY
	if resp.StatusCode == http.StatusPartialContent && existing > 0 {
		flags |= os.O_APPEND
	} else {
		flags |= os.O_TRUNC
	}
	f, err := os.OpenFile(partPath, flags, 0o644)
	if err != nil {
		return "", 0, c.Errorf(c.CodeInternal, "open part file: %v", err)
	}
	_, copyErr := io.CopyBuffer(f, resp.Body, make([]byte, 32<<10))
	closeErr := f.Close()
	if copyErr != nil {
		return "", 0, c.Errorf(c.CodeUnavailable, "download stream failed: %v", copyErr)
	}
	if closeErr != nil {
		return "", 0, c.Errorf(c.CodeInternal, "close downloaded part: %v", closeErr)
	}

	st, err := os.Stat(partPath)
	if err != nil {
		return "", 0, c.Errorf(c.CodeInternal, "stat downloaded part: %v", err)
	}
	gotSHA, err := computeFileSHA256(partPath)
	if err != nil {
		return "", 0, err
	}
	wantSHA := strings.ToLower(strings.TrimSpace(expectedSHA256))
	if wantSHA == "" {
		wantSHA = strings.ToLower(strings.TrimSpace(resp.Header.Get(c.HeaderXferSHA256)))
	}
	if wantSHA != "" && gotSHA != wantSHA {
		_ = os.Remove(partPath)
		return "", 0, c.Errorf(c.CodeConflict, "downloaded sha256 mismatch: got %s want %s", gotSHA, wantSHA)
	}

	if err := os.Rename(partPath, dstPath); err != nil {
		return "", 0, c.Errorf(c.CodeInternal, "commit downloaded file: %v", err)
	}
	return gotSHA, st.Size(), nil
}

func computeFileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", c.Errorf(c.CodeInternal, "open file for hash: %v", err)
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.CopyBuffer(h, f, make([]byte, 32<<10)); err != nil {
		return "", c.Errorf(c.CodeInternal, "hash file: %v", err)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func decodeHTTPError(status int, body []byte) error {
	var ce c.Error
	if json.Unmarshal(body, &ce) == nil && ce.Code != "" {
		return &ce
	}
	msg := strings.TrimSpace(string(body))
	if msg == "" {
		msg = http.StatusText(status)
	}
	if len(msg) > 256 {
		msg = msg[:256]
	}
	return c.Errorf(c.CodeFromHTTP(status), "%s", msg)
}
