package fakes

import (
	"context"
	"encoding/json"
	"slices"
	"sync"
	"time"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

// Tasks is an in-memory contracts.TaskService. It is the executable
// specification of scheduler semantics; cloud/scheduler must match it.
type Tasks struct {
	mu     sync.Mutex
	clock  c.Clock
	dir    c.Directory
	Quota  int
	tasks  map[c.TaskID]*c.Task
	order  []c.TaskID
	epochs map[c.TaskID]int64
	events map[c.TaskID][]c.TaskEvent
	seen   map[evKey]bool
}

type evKey struct {
	task  c.TaskID
	epoch int64
	seq   int64
}

var _ c.TaskService = (*Tasks)(nil)

func NewTasks(clock c.Clock, dir c.Directory) *Tasks {
	return &Tasks{
		clock: clock, dir: dir, Quota: c.DefaultUserQuota,
		tasks:  map[c.TaskID]*c.Task{},
		epochs: map[c.TaskID]int64{},
		events: map[c.TaskID][]c.TaskEvent{},
		seen:   map[evKey]bool{},
	}
}

func clone(t *c.Task) c.Task {
	out := *t
	out.RequiredCaps = slices.Clone(t.RequiredCaps)
	if t.Lease != nil {
		l := *t.Lease
		out.Lease = &l
	}
	if t.Result != nil {
		r := *t.Result
		out.Result = &r
		out.Result.TelegramCard = cloneTelegramCard(r.TelegramCard)
	}
	return out
}

func cloneTelegramCard(card *c.TelegramCard) *c.TelegramCard {
	if card == nil {
		return nil
	}
	out := *card
	out.Fields = slices.Clone(card.Fields)
	out.Checklist = slices.Clone(card.Checklist)
	return &out
}

func (s *Tasks) Submit(ctx context.Context, req c.SubmitRequest) (c.Task, error) {
	if !c.ValidReplyFormat(req.ReplyFormat) || (req.ReplyFormat != "" && req.ParentID != "") {
		return c.Task{}, c.Errorf(c.CodeInvalidArgument, "unsupported reply format")
	}
	if req.Prompt == "" || len(req.Prompt) > c.MaxPromptBytes {
		return c.Task{}, c.Errorf(c.CodeInvalidArgument, "prompt must be 1..%d bytes", c.MaxPromptBytes)
	}
	if req.Project == "" {
		return c.Task{}, c.Errorf(c.CodeInvalidArgument, "project required")
	}
	user, err := s.dir.User(ctx, req.CreatedBy)
	if err != nil {
		return c.Task{}, err
	}
	var target *c.Machine
	if req.TargetMachine != "" {
		m, err := s.dir.Machine(ctx, req.TargetMachine)
		if err != nil {
			return c.Task{}, err
		}
		target = &m
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	depth := 0
	if req.ParentID != "" {
		parent, ok := s.tasks[req.ParentID]
		if !ok {
			return c.Task{}, c.Errorf(c.CodeNotFound, "parent %s", req.ParentID)
		}
		if parent.CreatedBy != req.CreatedBy {
			return c.Task{}, c.Errorf(c.CodeDenied, "child must inherit parent's creator")
		}
		if err := c.CheckDelegate(user, *parent, target); err != nil {
			return c.Task{}, err
		}
		depth = parent.Depth + 1
	} else {
		active := 0
		for _, t := range s.tasks {
			if t.CreatedBy == user.ID && t.Depth == 0 && !t.State.Terminal() {
				active++
			}
		}
		if err := c.CheckSubmit(user, target, active, s.Quota); err != nil {
			return c.Task{}, err
		}
	}
	now := s.clock.Now()
	t := &c.Task{
		ID: c.NewTaskID(), ParentID: req.ParentID, RetryOf: req.RetryOf, Depth: depth,
		CreatedBy: req.CreatedBy, Project: req.Project, Prompt: req.Prompt, ReplyFormat: req.ReplyFormat,
		TargetMachine: req.TargetMachine, RequiredCaps: slices.Clone(req.RequiredCaps),
		BaseChangeset: req.BaseChangeset, HeadChangeset: req.BaseChangeset,
		State: c.TaskQueued, CreatedAt: now, UpdatedAt: now,
	}
	s.tasks[t.ID] = t
	s.order = append(s.order, t.ID)
	return clone(t), nil
}

func (s *Tasks) Get(_ context.Context, id c.TaskID) (c.Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.tasks[id]
	if !ok {
		return c.Task{}, c.Errorf(c.CodeNotFound, "task %s", id)
	}
	return clone(t), nil
}

func (s *Tasks) ListByUser(_ context.Context, user c.UserID, includeTerminal bool) ([]c.Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []c.Task
	for _, id := range s.order {
		t := s.tasks[id]
		if t.CreatedBy == user && (includeTerminal || !t.State.Terminal()) {
			out = append(out, clone(t))
		}
	}
	return out, nil
}

// eligible: pinned target matches, capabilities satisfied, creator may use m.
func (s *Tasks) eligible(ctx context.Context, t *c.Task, m c.Machine) bool {
	if t.TargetMachine != "" && t.TargetMachine != m.ID {
		return false
	}
	for _, capName := range t.RequiredCaps {
		if !slices.Contains(m.Capabilities, capName) {
			return false
		}
	}
	u, err := s.dir.User(ctx, t.CreatedBy)
	return err == nil && c.CanDispatch(u, m)
}

func (s *Tasks) Offers(ctx context.Context, mid c.MachineID) ([]c.Task, error) {
	m, err := s.dir.Machine(ctx, mid)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var pinned, open []c.Task
	for _, id := range s.order {
		t := s.tasks[id]
		if t.State != c.TaskQueued || !s.eligible(ctx, t, m) {
			continue
		}
		if t.TargetMachine == mid {
			pinned = append(pinned, clone(t))
		} else {
			open = append(open, clone(t))
		}
	}
	return append(pinned, open...), nil
}

func (s *Tasks) Claim(ctx context.Context, mid c.MachineID, id c.TaskID) (c.Task, error) {
	m, err := s.dir.Machine(ctx, mid)
	if err != nil {
		return c.Task{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.tasks[id]
	if !ok {
		return c.Task{}, c.Errorf(c.CodeNotFound, "task %s", id)
	}
	if t.State != c.TaskQueued {
		return c.Task{}, c.Errorf(c.CodeConflict, "task %s is %s", id, t.State)
	}
	if !s.eligible(ctx, t, m) {
		return c.Task{}, c.Errorf(c.CodeDenied, "machine %s not eligible for %s", mid, id)
	}
	s.epochs[id]++
	now := s.clock.Now()
	t.Lease = &c.Lease{Holder: mid, Epoch: s.epochs[id], ExpiresAt: now.Add(c.LeaseDuration)}
	t.Assigned = mid
	t.State = c.TaskLeased
	t.UpdatedAt = now
	return clone(t), nil
}

func (s *Tasks) checkLease(t *c.Task, mid c.MachineID, epoch int64) error {
	if t.Lease == nil || t.Lease.Holder != mid || t.Lease.Epoch != epoch || s.clock.Now().After(t.Lease.ExpiresAt) {
		return c.Errorf(c.CodeLeaseLost, "machine %s epoch %d does not hold task %s", mid, epoch, t.ID)
	}
	return nil
}

func (s *Tasks) move(t *c.Task, to c.TaskState) error {
	if !c.CanTransition(t.State, to) {
		return c.Errorf(c.CodeConflict, "illegal transition %s -> %s", t.State, to)
	}
	t.State = to
	t.UpdatedAt = s.clock.Now()
	if to.Terminal() {
		t.Lease = nil
	}
	return nil
}

func (s *Tasks) lookup(id c.TaskID) (*c.Task, error) {
	t, ok := s.tasks[id]
	if !ok {
		return nil, c.Errorf(c.CodeNotFound, "task %s", id)
	}
	return t, nil
}

func (s *Tasks) Start(_ context.Context, mid c.MachineID, id c.TaskID, epoch int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, err := s.lookup(id)
	if err != nil {
		return err
	}
	if err := s.checkLease(t, mid, epoch); err != nil {
		return err
	}
	if t.State != c.TaskLeased {
		return c.Errorf(c.CodeConflict, "task %s is %s", id, t.State)
	}
	return s.move(t, c.TaskRunning)
}

func (s *Tasks) Renew(_ context.Context, mid c.MachineID, running []c.RunningTask) (c.HeartbeatAck, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ack := c.HeartbeatAck{Leases: map[c.TaskID]time.Time{}}
	now := s.clock.Now()
	for _, r := range running {
		t, ok := s.tasks[r.Task]
		if !ok || s.checkLease(t, mid, r.Epoch) != nil {
			ack.Abandon = append(ack.Abandon, r.Task)
			continue
		}
		t.Lease.ExpiresAt = now.Add(c.LeaseDuration)
		ack.Leases[r.Task] = t.Lease.ExpiresAt
	}
	return ack, nil
}

func (s *Tasks) Transition(_ context.Context, mid c.MachineID, id c.TaskID, epoch int64, to c.TaskState, result *c.TaskResult) error {
	switch to {
	case c.TaskQueued, c.TaskLeased, c.TaskOutcomeUnknown:
		return c.Errorf(c.CodeInvalidArgument, "machines may not move tasks to %s", to)
	}
	if result != nil && len(result.Summary) > c.MaxSummaryBytes {
		return c.Errorf(c.CodeInvalidArgument, "summary exceeds %d bytes", c.MaxSummaryBytes)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	t, err := s.lookup(id)
	if err != nil {
		return err
	}
	if err := s.checkLease(t, mid, epoch); err != nil {
		return err
	}
	if err := s.move(t, to); err != nil {
		return err
	}
	if result != nil {
		r := *result
		r.TelegramCard = nil
		r.Rich = nil
		if to == c.TaskSucceeded && t.ReplyFormat == c.ReplyTelegramCard && result.TelegramCard.Valid() {
			r.TelegramCard = cloneTelegramCard(result.TelegramCard)
		}
		if to == c.TaskSucceeded && t.ReplyFormat == c.ReplyRich && result.Rich.Valid() {
			msg := *result.Rich
			r.Rich = &msg
		}
		t.Result = &r
		if r.Changeset != "" {
			t.HeadChangeset = r.Changeset
		}
	}
	return nil
}

func (s *Tasks) RecordEvent(_ context.Context, mid c.MachineID, ev c.TaskEvent) error {
	if len(ev.Text) > c.MaxEventTextBytes {
		return c.Errorf(c.CodeInvalidArgument, "event text exceeds %d bytes", c.MaxEventTextBytes)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	t, err := s.lookup(ev.Task)
	if err != nil {
		return err
	}
	if err := s.checkLease(t, mid, ev.Epoch); err != nil {
		return err
	}
	k := evKey{ev.Task, ev.Epoch, ev.Seq}
	if s.seen[k] {
		return nil
	}
	if ev.Kind == c.EventSnapshot {
		var se c.SnapshotEvent
		if err := json.Unmarshal(ev.Data, &se); err != nil || !se.Changeset.Valid() {
			return c.Errorf(c.CodeInvalidArgument, "bad snapshot event")
		}
		t.HeadChangeset = se.Changeset
	}
	if ev.Kind == c.EventRich {
		var msg c.RichMessage
		if err := json.Unmarshal(ev.Data, &msg); err != nil || !msg.Valid() {
			return c.Errorf(c.CodeInvalidArgument, "bad rich event")
		}
	}
	s.seen[k] = true
	s.events[ev.Task] = append(s.events[ev.Task], ev)
	return nil
}

func (s *Tasks) Events(_ context.Context, id c.TaskID, cursor int) ([]c.TaskEvent, int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.lookup(id); err != nil {
		return nil, cursor, err
	}
	evs := s.events[id]
	if cursor < 0 || cursor > len(evs) {
		cursor = len(evs)
	}
	return slices.Clone(evs[cursor:]), len(evs), nil
}

func (s *Tasks) Cancel(ctx context.Context, id c.TaskID, by c.User) error {
	s.mu.Lock()
	t, err := s.lookup(id)
	if err != nil {
		s.mu.Unlock()
		return err
	}
	assignedID := t.Assigned
	s.mu.Unlock()

	var assigned *c.Machine
	if assignedID != "" {
		if m, err := s.dir.Machine(ctx, assignedID); err == nil {
			assigned = &m
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if !c.CanCancel(by, *t, assigned) {
		return c.Errorf(c.CodeDenied, "user %s may not cancel %s", by.ID, id)
	}
	if t.State.Terminal() {
		return c.Errorf(c.CodeConflict, "task %s already %s", id, t.State)
	}
	return s.move(t, c.TaskCancelled)
}

func (s *Tasks) ExpireLeases(context.Context) ([]c.TaskID, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.clock.Now()
	var out []c.TaskID
	for _, id := range s.order {
		t := s.tasks[id]
		if t.Lease == nil || !now.After(t.Lease.ExpiresAt) {
			continue
		}
		next, ok := c.OnLeaseExpiry(t.State)
		if !ok {
			continue
		}
		prev := t.State
		if err := s.move(t, next); err != nil {
			return out, err
		}
		t.Lease = nil
		if next == c.TaskQueued {
			t.Assigned = ""
		} else {
			t.Result = &c.TaskResult{Error: c.Errorf(c.CodeOutcomeUnknown, "machine lost lease while task was %s", prev)}
		}
		out = append(out, id)
	}
	return out, nil
}
