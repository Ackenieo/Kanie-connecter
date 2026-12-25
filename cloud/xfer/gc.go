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
		// Bound eviction steps so orphan files can never cause an unbounded loop.
		for steps := 0; steps < 1024 && s.stagedDiskBytes() > s.cfg.QuotaBytes; steps++ {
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
	if sha256Hex == "" || s.isBlobPinned(sha256Hex) {
		return
	}
	n, err := s.store.blobRefCount(ctx, sha256Hex)
	if err == nil && n == 0 && !s.isBlobPinned(sha256Hex) {
		_ = os.Remove(s.blobPath(sha256Hex))
	}
}

func (s *Server) stagedDiskBytes() int64 {
	var total int64
	for _, sub := range []string{"blobs", "parts"} {
		dir := filepath.Join(s.cfg.RootDir, sub)
		entries, err := os.ReadDir(dir)
		if err != nil {
			continue
		}
		for _, e := range entries {
			if info, iErr := e.Info(); iErr == nil && !info.IsDir() {
				total += info.Size()
			}
		}
	}
	return total
}
