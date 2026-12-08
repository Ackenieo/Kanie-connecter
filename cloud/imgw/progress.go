package imgw

import (
	"context"
	"log"
	"reflect"
	"time"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

type taskProgress struct {
	ref         c.IMMessageRef
	lastSentAt  time.Time
	lastMessage progressMessage
	pending     progressMessage
	dirty       bool
	submitted   bool
	terminal    bool
	// lastSticker is the alias already posted for this task so a repeating
	// progress line does not spam the same sticker every debounce window.
	lastSticker c.StickerAlias
}

type progressMessage struct {
	text string
	card *ResultCard
	// rich is a machine-authored message every adapter renders in its own
	// native form; text stays the plain fallback every platform can show.
	rich *c.RichMessage
	// sticker is a semantic alias sent once, before the text edit.
	sticker c.StickerAlias
}

func (m progressMessage) equal(other progressMessage) bool {
	return m.text == other.text && m.sticker == other.sticker &&
		reflect.DeepEqual(m.card, other.card) && reflect.DeepEqual(m.rich, other.rich)
}

func (g *Gateway) trackTaskProgress(taskID c.TaskID, ref c.IMMessageRef, initialText string) {
	if taskID == "" || ref.MessageID == "" {
		return
	}
	if err := g.saveRoute(taskID, ref); err != nil {
		log.Printf("imgw: save route %s: %v", taskID, err)
	}
	g.mu.Lock()
	g.progress[taskID] = &taskProgress{
		ref:         ref,
		lastSentAt:  g.now(),
		lastMessage: progressMessage{text: initialText},
		submitted:   true,
	}
	g.mu.Unlock()
}

func (g *Gateway) refreshSubmittedTasks(ctx context.Context) {
	if g.deps.Tasks == nil {
		return
	}
	g.mu.Lock()
	var ids []c.TaskID
	for id, p := range g.progress {
		if p.submitted {
			ids = append(ids, id)
		}
	}
	g.mu.Unlock()

	for _, id := range ids {
		if ctx.Err() != nil {
			return
		}
		task, err := g.deps.Tasks.Get(ctx, id)
		if err != nil {
			if c.IsCode(err, c.CodeNotFound) {
				g.mu.Lock()
				delete(g.progress, id)
				g.mu.Unlock()
				g.forgetRoute(id)
				continue
			}
			log.Printf("imgw: refresh task %s: %s", id, safeErrorText(err))
			continue
		}
		message := g.taskProgressMessage(task)
		terminal := task.State.Terminal()
		if err := g.notifyProgress(ctx, id, message, terminal); err != nil {
			log.Printf("imgw: update task %s: %s", id, safeErrorText(err))
			continue
		}
		if terminal {
			g.mu.Lock()
			p := g.progress[id]
			done := p != nil && !p.dirty && p.lastMessage.equal(message)
			if done {
				delete(g.progress, id)
			}
			g.mu.Unlock()
			if done {
				g.forgetRoute(id)
			}
		}
	}
}

// NotifyTaskProgress feeds a live task progress line into the per-task 5s
// debouncer, coalescing intermediate updates into at most one IM.Edit per
// ProgressDebounce window.
func (g *Gateway) NotifyTaskProgress(ctx context.Context, taskID c.TaskID, text string) error {
	return g.notifyProgress(ctx, taskID, progressMessage{text: text}, false)
}

func (g *Gateway) notifyProgress(ctx context.Context, taskID c.TaskID, message progressMessage, terminal bool) error {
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
		return g.initLazyProgress(ctx, taskID, message.text)
	}
	if p.terminal && !terminal {
		g.mu.Unlock()
		return nil
	}
	p.terminal = terminal
	if message.equal(p.lastMessage) && !p.dirty {
		g.mu.Unlock()
		return nil
	}
	now := g.now()
	if !p.lastSentAt.IsZero() && now.Sub(p.lastSentAt) < ProgressDebounce {
		p.pending = message
		p.dirty = true
		g.mu.Unlock()
		return nil
	}
	ref := p.ref
	p.lastSentAt = now
	p.lastMessage = message
	p.pending = progressMessage{}
	p.dirty = false
	g.mu.Unlock()

	if err := g.editProgress(ctx, taskID, ref, message); err != nil {
		g.restorePendingIfClean(taskID, message)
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
	chat, ok := g.taskChat(task)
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
			ref:         ref,
			lastSentAt:  g.now(),
			lastMessage: progressMessage{text: text},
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
		taskID  c.TaskID
		ref     c.IMMessageRef
		message progressMessage
	}

	now := g.now()
	var due []pendingEdit
	g.mu.Lock()
	for taskID, p := range g.progress {
		if !p.dirty || (!p.lastSentAt.IsZero() && now.Sub(p.lastSentAt) < ProgressDebounce) {
			continue
		}
		due = append(due, pendingEdit{
			taskID:  taskID,
			ref:     p.ref,
			message: p.pending,
		})
		p.lastSentAt = now
		p.lastMessage = p.pending
		p.pending = progressMessage{}
		p.dirty = false
	}
	g.mu.Unlock()

	var firstErr error
	for _, item := range due {
		if err := g.editProgress(ctx, item.taskID, item.ref, item.message); err != nil {
			g.restorePendingIfClean(item.taskID, item.message)
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

func (g *Gateway) restorePendingIfClean(taskID c.TaskID, message progressMessage) {
	g.mu.Lock()
	if p, ok := g.progress[taskID]; ok && !p.dirty && p.lastMessage.equal(message) {
		p.pending = message
		p.dirty = true
	}
	g.mu.Unlock()
}
