package broker

import (
	"context"
	"fmt"
	"strings"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
)

func (s *Server) handleTaskClaim(sess *session, env c.Envelope) {
	var req c.TaskClaim
	if err := env.Decode(&req); err != nil {
		s.sendReplyError(sess, env.ID, c.Errorf(c.CodeInvalidArgument, "invalid task.claim payload"))
		return
	}
	if s.deps.Tasks == nil {
		s.sendReplyError(sess, env.ID, c.Errorf(c.CodeInternal, "task service not configured"))
		return
	}
	task, err := s.deps.Tasks.Claim(sess.ctx, sess.machineID, req.Task)
	if err != nil {
		if c.IsCode(err, c.CodeConflict) {
			s.sendReply(sess, env.ID, c.MsgTaskClaimed, c.TaskClaimed{Granted: false})
			return
		}
		s.sendReplyError(sess, env.ID, toContractError(err))
		return
	}
	var briefPtr *c.Brief
	if s.deps.Mem != nil {
		if b, bErr := s.deps.Mem.Compile(sess.ctx, c.BriefRequest{Task: task, Machine: sess.machineID}); bErr == nil {
			briefPtr = &b
		}
	}
	s.sendReply(sess, env.ID, c.MsgTaskClaimed, c.TaskClaimed{
		Granted: true,
		Task:    &task,
		Lease:   task.Lease,
		Brief:   briefPtr,
	})
}

func (s *Server) handleTaskStart(sess *session, env c.Envelope) {
	var req c.TaskStart
	if err := env.Decode(&req); err != nil {
		s.sendReplyError(sess, env.ID, c.Errorf(c.CodeInvalidArgument, "invalid task.start payload"))
		return
	}
	if s.deps.Tasks == nil {
		return
	}
	if err := s.deps.Tasks.Start(sess.ctx, sess.machineID, req.Task, req.Epoch); err != nil {
		s.sendReplyError(sess, env.ID, toContractError(err))
		return
	}
	s.emitProgress(sess, req.Task, fmt.Sprintf("Task %s [running] machine=%s", req.Task, sess.machineID))
}

func (s *Server) handleTaskEvent(sess *session, env c.Envelope) {
	var ev c.TaskEvent
	if err := env.Decode(&ev); err != nil {
		s.sendReplyError(sess, env.ID, c.Errorf(c.CodeInvalidArgument, "invalid task.event payload"))
		return
	}
	if s.deps.Tasks == nil {
		return
	}
	if err := s.deps.Tasks.RecordEvent(sess.ctx, sess.machineID, ev); err != nil {
		s.sendReplyError(sess, env.ID, toContractError(err))
		return
	}
	if ev.Text != "" && (ev.Kind == c.EventProgress || ev.Kind == c.EventToolCall || ev.Kind == c.EventSnapshot) {
		s.emitProgress(sess, ev.Task, fmt.Sprintf("Task %s [running] %s: %s", ev.Task, ev.Kind, truncateString(ev.Text, 512)))
	}
}

func (s *Server) handleTaskResult(sess *session, env c.Envelope) {
	var msg c.TaskResultMsg
	if err := env.Decode(&msg); err != nil {
		s.sendReplyError(sess, env.ID, c.Errorf(c.CodeInvalidArgument, "invalid task.result payload"))
		return
	}
	if s.deps.Tasks == nil {
		return
	}
	if err := s.deps.Tasks.Transition(sess.ctx, sess.machineID, msg.Task, msg.Epoch, msg.State, &msg.Result); err != nil {
		s.sendReplyError(sess, env.ID, toContractError(err))
		return
	}
	s.core.notifyTaskUpdate(msg.Task)
	s.emitProgress(sess, msg.Task, formatTaskResultProgress(msg.Task, msg.State, sess.machineID, msg.Result))
	if s.deps.Audit != nil {
		_ = s.deps.Audit.Append(sess.ctx, c.AuditEvent{
			Kind:    c.AuditTaskTransition,
			Actor:   string(sess.machineID),
			Task:    msg.Task,
			Machine: sess.machineID,
			Allowed: true,
			Detail:  string(msg.State),
		})
	}
	if (s.deps.Workflows != nil || s.deps.OnTaskTerminal != nil) && msg.State.Terminal() {
		taskID := msg.Task
		s.spawnSessionWork(sess, func() {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			task, err := s.deps.Tasks.Get(ctx, taskID)
			if err != nil {
				return
			}
			if s.deps.OnTaskTerminal != nil {
				s.deps.OnTaskTerminal(ctx, task)
			}
			if s.deps.Workflows != nil && task.WorkflowRunID != "" {
				// Best-effort async workflow transition after terminal task result.
				_ = s.deps.Workflows.OnTaskTerminal(ctx, task)
			}
		})
	}
}

func (s *Server) emitProgress(sess *session, taskID c.TaskID, text string) {
	if s.deps.OnTaskProgress == nil {
		return
	}
	cb := s.deps.OnTaskProgress
	s.spawnSessionWork(sess, func() {
		pCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		cb(pCtx, taskID, text)
	})
}

func formatTaskResultProgress(id c.TaskID, state c.TaskState, m c.MachineID, res c.TaskResult) string {
	var parts []string
	parts = append(parts, fmt.Sprintf("Task %s [%s] machine=%s", id, state, m))
	if res.Changeset != "" {
		parts = append(parts, "changeset="+string(res.Changeset))
	}
	if res.Summary != "" {
		parts = append(parts, "summary="+truncateString(res.Summary, 1024))
	}
	if res.Error != nil {
		parts = append(parts, "error="+res.Error.Error())
	}
	return strings.Join(parts, "\n")
}
