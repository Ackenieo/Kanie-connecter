package xfer

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/jackc/pgx/v5/pgxpool"
	c "github.com/machine-mesh/mesh/contracts"
	"time"
)

// Config configures the cloud HTTP file transfer staging server.
type Config struct {
	RootDir              string
	MaxConcurrent        int
	MaxFileBytes         int64
	QuotaBytes           int64
	TTL                  time.Duration
	GrantTTL             time.Duration
	RateLimitBytesPerSec int64
	Clock                c.Clock
	Audit                c.AuditSink
}

type partLockEntry struct {
	mu   sync.Mutex
	refs int
}

// Server implements contracts.TransferService and HTTP streaming handlers
// under /v1/xfer with strict 2C2G concurrency and disk quota guardrails.
type Server struct {
	cfg           Config
	store         metadataStore
	sem           chan struct{}
	diskMu        sync.Mutex
	inFlightBlobs map[string]int

	partLockMu sync.Mutex
	partLocks  map[c.TransferID]*partLockEntry
}

var _ c.TransferService = (*Server)(nil)

// NewServer constructs a file transfer server backed by Postgres (when pool != nil)
// or in-memory metadata (when pool == nil) and disk staging under cfg.RootDir.
func NewServer(cfg Config, pool *pgxpool.Pool) (*Server, error) {
	if cfg.RootDir == "" {
		return nil, c.Errorf(c.CodeInvalidArgument, "xfer RootDir is required")
	}
	if cfg.MaxConcurrent <= 0 {
		cfg.MaxConcurrent = c.DefaultXferMaxConcurrent
	}
	if cfg.MaxFileBytes <= 0 {
		cfg.MaxFileBytes = c.MaxTransferBytes
	}
	if cfg.QuotaBytes <= 0 {
		cfg.QuotaBytes = c.DefaultXferQuotaBytes
	}
	if cfg.TTL <= 0 {
		cfg.TTL = c.DefaultXferTTL
	}
	if cfg.GrantTTL <= 0 {
		cfg.GrantTTL = c.DefaultXferGrantTTL
	}
	if cfg.Clock == nil {
		cfg.Clock = c.SystemClock{}
	}

	for _, sub := range []string{"parts", "blobs"} {
		if err := os.MkdirAll(filepath.Join(cfg.RootDir, sub), 0o700); err != nil {
			return nil, c.Errorf(c.CodeInternal, "create xfer dir %s: %v", sub, err)
		}
	}

	var st metadataStore
	if pool != nil {
		st = newPGStore(pool, cfg.Clock)
	} else {
		st = newMemStore(cfg.Clock)
	}
	return &Server{
		cfg:           cfg,
		store:         st,
		sem:           make(chan struct{}, cfg.MaxConcurrent),
		inFlightBlobs: make(map[string]int),
		partLocks:     make(map[c.TransferID]*partLockEntry),
	}, nil
}

func (s *Server) Create(ctx context.Context, req c.CreateTransferRequest) (c.CreateTransferResponse, error) {
	if req.Size < 0 || req.Size > s.cfg.MaxFileBytes {
		return c.CreateTransferResponse{}, c.Errorf(c.CodeInvalidArgument, "file size must be 0..%d", s.cfg.MaxFileBytes)
	}
	upGrant, err := newGrantToken("xfu_")
	if err != nil {
		return c.CreateTransferResponse{}, err
	}
	dlGrant, err := newGrantToken("xfd_")
	if err != nil {
		return c.CreateTransferResponse{}, err
	}
	now := s.cfg.Clock.Now()
	rec, err := s.store.create(
		ctx, req, sha256Bytes(upGrant), sha256Bytes(dlGrant),
		now.Add(s.cfg.GrantTTL), now.Add(s.cfg.TTL),
	)
	if err != nil {
		return c.CreateTransferResponse{}, err
	}
	s.recordAudit(ctx, c.AuditXferCreate, string(req.CreatedBy), req.CreatedBy, req.FromMachine, req.ToMachine, "transfer="+string(rec.ID), true, "")
	return c.CreateTransferResponse{
		Transfer:      rec,
		UploadGrant:   upGrant,
		DownloadGrant: dlGrant,
	}, nil
}

func (s *Server) Get(ctx context.Context, id c.TransferID) (c.TransferRecord, error) {
	return s.store.get(ctx, id)
}

func (s *Server) List(ctx context.Context, user c.UserID, machine c.MachineID) ([]c.TransferRecord, error) {
	return s.store.list(ctx, user, machine)
}

func (s *Server) VerifyGrant(ctx context.Context, id c.TransferID, direction, rawGrant string) (c.TransferRecord, error) {
	if rawGrant == "" {
		return c.TransferRecord{}, c.Errorf(c.CodeUnauthenticated, "missing transfer grant")
	}
	return s.store.verifyGrant(ctx, id, direction, sha256Bytes(rawGrant), s.cfg.Clock.Now())
}

func (s *Server) MarkDelivered(ctx context.Context, id c.TransferID) error {
	return s.store.markDelivered(ctx, id)
}

// StageReader streams an internal reader directly into content-addressed staging
// without going through HTTP (used e.g. for Telegram bot documents).
func (s *Server) StageReader(ctx context.Context, req c.CreateTransferRequest, r io.Reader) (c.CreateTransferResponse, error) {
	created, err := s.Create(ctx, req)
	if err != nil {
		return c.CreateTransferResponse{}, err
	}
	if err := s.acquireSem(ctx); err != nil {
		return c.CreateTransferResponse{}, err
	}
	defer s.releaseSem()

	partPath := s.partPath(created.Transfer.ID)
	f, err := os.OpenFile(partPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return c.CreateTransferResponse{}, c.Errorf(c.CodeInternal, "open stage part: %v", err)
	}
	h := sha256.New()
	buf := make([]byte, 32<<10)
	n, copyErr := io.CopyBuffer(io.MultiWriter(f, h), io.LimitReader(r, s.cfg.MaxFileBytes+1), buf)
	closeErr := f.Close()
	if copyErr != nil {
		_ = os.Remove(partPath)
		return c.CreateTransferResponse{}, c.Errorf(c.CodeInternal, "stage stream failed: %v", copyErr)
	}
	if closeErr != nil {
		_ = os.Remove(partPath)
		return c.CreateTransferResponse{}, c.Errorf(c.CodeInternal, "close staged part: %v", closeErr)
	}
	if n > s.cfg.MaxFileBytes {
		_ = os.Remove(partPath)
		return c.CreateTransferResponse{}, c.Errorf(c.CodeInvalidArgument, "file exceeds max size %d", s.cfg.MaxFileBytes)
	}

	shaHex := hex.EncodeToString(h.Sum(nil))
	s.pinBlob(shaHex)
	if err := s.promotePartToBlob(partPath, shaHex); err != nil {
		s.unpinBlob(shaHex)
		_ = os.Remove(partPath)
		return c.CreateTransferResponse{}, err
	}
	rec, err := s.store.markReady(ctx, created.Transfer.ID, shaHex, n)
	s.unpinBlob(shaHex)
	if err != nil {
		s.removeBlobIfUnreferenced(ctx, shaHex)
		return c.CreateTransferResponse{}, err
	}
	_, _ = s.Sweep(ctx)
	created.Transfer = rec
	return created, nil
}

func (s *Server) lockTransfer(id c.TransferID) func() {
	s.partLockMu.Lock()
	e := s.partLocks[id]
	if e == nil {
		e = &partLockEntry{}
		s.partLocks[id] = e
	}
	e.refs++
	s.partLockMu.Unlock()

	e.mu.Lock()
	return func() {
		e.mu.Unlock()
		s.partLockMu.Lock()
		e.refs--
		if e.refs == 0 {
			delete(s.partLocks, id)
		}
		s.partLockMu.Unlock()
	}
}

func (s *Server) pinBlob(sha256Hex string) {
	if sha256Hex == "" {
		return
	}
	s.diskMu.Lock()
	s.inFlightBlobs[sha256Hex]++
	s.diskMu.Unlock()
}

func (s *Server) unpinBlob(sha256Hex string) {
	if sha256Hex == "" {
		return
	}
	s.diskMu.Lock()
	if n := s.inFlightBlobs[sha256Hex]; n <= 1 {
		delete(s.inFlightBlobs, sha256Hex)
	} else {
		s.inFlightBlobs[sha256Hex] = n - 1
	}
	s.diskMu.Unlock()
}

func (s *Server) isBlobPinned(sha256Hex string) bool {
	s.diskMu.Lock()
	defer s.diskMu.Unlock()
	return s.inFlightBlobs[sha256Hex] > 0
}

func (s *Server) partPath(id c.TransferID) string {
	return filepath.Join(s.cfg.RootDir, "parts", string(id)+".part")
}

func (s *Server) blobPath(sha256Hex string) string {
	return filepath.Join(s.cfg.RootDir, "blobs", sha256Hex)
}

func (s *Server) promotePartToBlob(partPath, sha256Hex string) error {
	dst := s.blobPath(sha256Hex)
	if _, err := os.Stat(dst); err == nil {
		_ = os.Remove(partPath)
		return nil
	}
	if err := os.Rename(partPath, dst); err != nil {
		if _, stErr := os.Stat(dst); stErr == nil {
			_ = os.Remove(partPath)
			return nil
		}
		return c.Errorf(c.CodeInternal, "commit blob failed: %v", err)
	}
	return nil
}

func (s *Server) acquireSem(ctx context.Context) error {
	select {
	case s.sem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return c.Errorf(c.CodeUnavailable, "transfer capacity busy")
	}
}

func (s *Server) releaseSem() {
	<-s.sem
}

func (s *Server) recordAudit(ctx context.Context, kind c.AuditKind, actor string, onBehalf c.UserID, from, to c.MachineID, detail string, allowed bool, code c.Code) {
	if s.cfg.Audit == nil {
		return
	}
	if len(detail) > c.MaxAuditDetail {
		detail = detail[:c.MaxAuditDetail]
	}
	_ = s.cfg.Audit.Append(ctx, c.AuditEvent{
		Kind:       kind,
		Actor:      actor,
		OnBehalfOf: onBehalf,
		Machine:    from,
		Target:     to,
		Allowed:    allowed,
		Code:       code,
		Detail:     detail,
	})
}

func newGrantToken(prefix string) (string, error) {
	var b [24]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", c.Errorf(c.CodeInternal, "generate transfer grant failed")
	}
	return prefix + hex.EncodeToString(b[:]), nil
}

func sha256Bytes(raw string) []byte {
	sum := sha256.Sum256([]byte(raw))
	return sum[:]
}
