package imgw

import (
	"context"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
)

type taskProgress struct {
	ref          c.IMMessageRef
	lastSentAt   time.Time
	lastSentText string
	pendingText  string
	dirty        bool
}

func (g *Gateway) trackTaskProgress(taskID c.TaskID, ref c.IMMessageRef, initialText string) {
	if taskID == "" || ref.MessageID == "" {
		return
	}
	g.mu.Lock()
	g.progress[taskID] = &taskProgress{
		ref:          ref,
		lastSentAt:   g.now(),
		lastSentText: initialText,
	}
	g.mu.Unlock()
}

// NotifyTaskProgress feeds a live task progress line into the per-task 5s
// debouncer, coalescing intermediate updates into at most one IM.Edit per
// ProgressDebounce window.
func (g *Gateway) NotifyTaskProgress(ctx context.Context, taskID c.TaskID, text string) error {
	if g.deps.IM == nil {
		return c.Errorf(c.CodeInvalidArgument, "IM adapter required")
	}
	if taskID == "" {
		return c.Errorf(c.CodeInvalidArgument, "task id required")
	}

	g.mu.Lock()
	p, ok := g.progress[taskID]
	if !ok {
		g.mu.Unlock()
		return g.initLazyProgress(ctx, taskID, text)
	}
	if text == p.lastSentText && !p.dirty {
		g.mu.Unlock()
		return nil
	}
	now := g.now()
	if !p.lastSentAt.IsZero() && now.Sub(p.lastSentAt) < ProgressDebounce {
		p.pendingText = text
		p.dirty = true
		g.mu.Unlock()
		return nil
	}
	ref := p.ref
	p.lastSentAt = now
	p.lastSentText = text
	p.pendingText = ""
	p.dirty = false
	g.mu.Unlock()

	if err := g.deps.IM.Edit(ctx, ref, text); err != nil {
		g.restorePendingIfClean(taskID, text)
		return err
	}
	return nil
}

func (g *Gateway) initLazyProgress(ctx context.Context, taskID c.TaskID, text string) error {
	if g.deps.Tasks == nil {
		return nil
	}
	task, err := g.deps.Tasks.Get(ctx, taskID)
	if err != nil {
		return err
	}
	chat, ok := g.lookupChat(task.CreatedBy)
	if !ok {
		return nil
	}
	ref, err := g.deps.IM.Send(ctx, chat, text)
	if err != nil {
		return err
	}
	g.mu.Lock()
	if _, exists := g.progress[taskID]; !exists {
		g.progress[taskID] = &taskProgress{
			ref:          ref,
			lastSentAt:   g.now(),
			lastSentText: text,
		}
	}
	g.mu.Unlock()
	return nil
}

// FlushProgress emits any buffered task progress edits whose ProgressDebounce
// window has elapsed according to deps.Clock.
func (g *Gateway) FlushProgress(ctx context.Context) error {
	if g.deps.IM == nil {
		return nil
	}
	type pendingEdit struct {
		taskID c.TaskID
		ref    c.IMMessageRef
		text   string
	}

	now := g.now()
	var due []pendingEdit
	g.mu.Lock()
	for taskID, p := range g.progress {
		if !p.dirty || (!p.lastSentAt.IsZero() && now.Sub(p.lastSentAt) < ProgressDebounce) {
			continue
		}
		due = append(due, pendingEdit{
			taskID: taskID,
			ref:    p.ref,
			text:   p.pendingText,
		})
		p.lastSentAt = now
		p.lastSentText = p.pendingText
		p.pendingText = ""
		p.dirty = false
	}
	g.mu.Unlock()

	var firstErr error
	for _, item := range due {
		if err := g.deps.IM.Edit(ctx, item.ref, item.text); err != nil {
			g.restorePendingIfClean(item.taskID, item.text)
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

func (g *Gateway) restorePendingIfClean(taskID c.TaskID, text string) {
	g.mu.Lock()
	if p, ok := g.progress[taskID]; ok && !p.dirty {
		p.pendingText = text
		p.dirty = true
	}
	g.mu.Unlock()
}
