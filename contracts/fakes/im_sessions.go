package fakes

import (
	"context"
	"sort"
	"sync"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
)

// IMSessions is an in-memory reference implementation of contracts.IMSessionStore.
type IMSessions struct {
	mu       sync.Mutex
	sessions map[c.IMSessionID]c.IMSession
}

var _ c.IMSessionStore = (*IMSessions)(nil)

func NewIMSessions() *IMSessions {
	return &IMSessions{sessions: make(map[c.IMSessionID]c.IMSession)}
}

func (s *IMSessions) GetActiveIMSession(_ context.Context, userID c.UserID, machineID c.MachineID, client string) (c.IMSession, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, sess := range s.sessions {
		if sess.State == c.IMSessionActive && sess.UserID == userID && sess.MachineID == machineID && sess.Client == client {
			return sess, true, nil
		}
	}
	return c.IMSession{}, false, nil
}

func (s *IMSessions) GetIMSession(_ context.Context, id c.IMSessionID) (c.IMSession, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sess, ok := s.sessions[id]
	if !ok {
		return c.IMSession{}, c.Errorf(c.CodeNotFound, "im session %s not found", id)
	}
	return sess, nil
}

func (s *IMSessions) UpsertIMSession(_ context.Context, sess c.IMSession) error {
	if sess.ID == "" {
		return c.Errorf(c.CodeInvalidArgument, "im session id required")
	}
	if sess.State == "" {
		sess.State = c.IMSessionActive
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if sess.State == c.IMSessionActive {
		for id, cur := range s.sessions {
			if id != sess.ID && cur.State == c.IMSessionActive &&
				cur.UserID == sess.UserID && cur.MachineID == sess.MachineID && cur.Client == sess.Client {
				cur.State = c.IMSessionRotated
				cur.RotatedAt = sess.CreatedAt
				s.sessions[id] = cur
			}
		}
	}
	s.sessions[sess.ID] = sess
	return nil
}

func (s *IMSessions) RotateIMSession(_ context.Context, id c.IMSessionID, rotatedAt time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	sess, ok := s.sessions[id]
	if !ok {
		return c.Errorf(c.CodeNotFound, "im session %s not found", id)
	}
	sess.State = c.IMSessionRotated
	sess.RotatedAt = rotatedAt.UTC()
	s.sessions[id] = sess
	return nil
}

func (s *IMSessions) ListActiveIMSessions(_ context.Context, limit int) ([]c.IMSession, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	s.mu.Lock()
	var out []c.IMSession
	for _, sess := range s.sessions {
		if sess.State == c.IMSessionActive {
			out = append(out, sess)
		}
	}
	s.mu.Unlock()
	sort.Slice(out, func(i, j int) bool {
		return out[i].LastActiveAt.After(out[j].LastActiveAt)
	})
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}
