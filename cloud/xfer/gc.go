package xfer

import (
	"context"
	"os"
	"path/filepath"
	"time"
)

// Sweep removes expired staging records/parts/blobs and enforces QuotaBytes
// by evicting the oldest completed transfers.
func (s *Server) Sweep(ctx context.Context) (int, error) {
	now := s.cfg.Clock.Now()
	expired, err := s.store.deleteExpired(ctx, now)
	if err != nil {
		return 0, err
	}
	removed := 0
	for _, dt := range expired {
		removed++
		_ = os.Remove(s.partPath(dt.id))
		if dt.sha256 != "" {
			s.removeBlobIfUnreferenced(ctx, dt.sha256)
		}
	}

	if s.cfg.QuotaBytes > 0 {
		for s.blobDirBytes() > s.cfg.QuotaBytes {
			victim, ok, oErr := s.store.oldestReady(ctx)
			if oErr != nil || !ok {
				break
			}
			removed++
			_ = os.Remove(s.partPath(victim.id))
			s.removeBlobIfUnreferenced(ctx, victim.sha256)
		}
	}
	return removed, nil
}

// RunGC periodically runs Sweep until ctx is cancelled.
func (s *Server) RunGC(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = 10 * time.Minute
	}
	tk := time.NewTicker(interval)
	defer tk.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tk.C:
			_, _ = s.Sweep(ctx)
		}
	}
}

func (s *Server) removeBlobIfUnreferenced(ctx context.Context, sha256Hex string) {
	if sha256Hex == "" {
		return
	}
	n, err := s.store.blobRefCount(ctx, sha256Hex)
	if err == nil && n == 0 {
		_ = os.Remove(s.blobPath(sha256Hex))
	}
}

func (s *Server) blobDirBytes() int64 {
	s.diskMu.Lock()
	defer s.diskMu.Unlock()
	dir := filepath.Join(s.cfg.RootDir, "blobs")
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0
	}
	var total int64
	for _, e := range entries {
		if info, iErr := e.Info(); iErr == nil && !info.IsDir() {
			total += info.Size()
		}
	}
	return total
}
