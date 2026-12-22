// Package scheduler implements contracts.TaskService: persistent task state
// machine, fencing-epoch leases (SELECT ... FOR UPDATE SKIP LOCKED), crash
// recovery via OnLeaseExpiry, placement (ACL -> capabilities -> warm cache
// affinity -> FIFO), and per-user concurrency quotas.
//
// Owner: Scheduler Agent.
// Conformance gate: contracts/contracttest.RunTaskService.
package scheduler

import (
	"context"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/contracts/fakes"
)

// Config configures the scheduler and background lease reaper.
type Config struct {
	SweepInterval time.Duration
	UserQuota     int
}

// NewInMemory returns the reference TaskService for P0 dev wiring.
// Scheduler Agent adds NewPostgres(pool, dir, cfg) in P1.
func NewInMemory(clock c.Clock, dir c.Directory, quota int) c.TaskService {
	t := fakes.NewTasks(clock, dir)
	if quota < 0 {
		quota = 0
	}
	t.Quota = quota
	return t
}

// RunLeaseSweeper periodically expires stale leases until ctx is cancelled.
func RunLeaseSweeper(ctx context.Context, tasks c.TaskService, interval time.Duration) {
	if interval <= 0 {
		interval = 5 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_, _ = tasks.ExpireLeases(ctx)
		}
	}
}
