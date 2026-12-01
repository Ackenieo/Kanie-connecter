// Package fakes contains in-memory reference implementations of every
// contracts interface. They pass the same contracttest suites real
// implementations must pass, and are what each module uses in place of its
// not-yet-built dependencies.
package fakes

import (
	"sync"
	"time"
)

// Clock is a manual clock for tests.
type Clock struct {
	mu sync.Mutex
	t  time.Time
}

func NewClock() *Clock { return &Clock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)} }

func (c *Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *Clock) Advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}
