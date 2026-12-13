package fakes

import (
	"context"
	"fmt"
	"slices"
	"sync"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

// SentMessage records an outbound IM message, document, or confirmation card.
type SentMessage struct {
	Ref      c.IMMessageRef
	Text     string
	Filename string
	Data     []byte
	Confirm  c.ConfirmID
	Edits    int
}

// IM is an in-memory contracts.IM for unit and E2E tests.
type IM struct {
	mu      sync.Mutex
	nextID  int
	sent    map[string]*SentMessage
	order   []string
	handler func(context.Context, c.IMInbound)
}

var (
	_ c.IM               = (*IM)(nil)
	_ c.IMDocumentSender = (*IM)(nil)
)

func NewIM() *IM {
	return &IM{sent: map[string]*SentMessage{}}
}

func (im *IM) Run(ctx context.Context, handle func(context.Context, c.IMInbound)) error {
	im.mu.Lock()
	im.handler = handle
	im.mu.Unlock()
	<-ctx.Done()
	return nil
}

// Attach registers an inbound handler synchronously for single-goroutine tests.
func (im *IM) Attach(handle func(context.Context, c.IMInbound)) {
	im.mu.Lock()
	im.handler = handle
	im.mu.Unlock()
}

// SimulateInbound injects an inbound command or button click.
func (im *IM) SimulateInbound(ctx context.Context, in c.IMInbound) {
	im.mu.Lock()
	h := im.handler
	im.mu.Unlock()
	if h != nil {
		h(ctx, in)
	}
}

func (im *IM) Send(_ context.Context, chat c.IMChat, text string) (c.IMMessageRef, error) {
	im.mu.Lock()
	defer im.mu.Unlock()
	im.nextID++
	id := fmt.Sprintf("m_%d", im.nextID)
	ref := c.IMMessageRef{Chat: chat, MessageID: id}
	im.sent[id] = &SentMessage{Ref: ref, Text: text}
	im.order = append(im.order, id)
	return ref, nil
}

func (im *IM) Edit(_ context.Context, ref c.IMMessageRef, text string) error {
	im.mu.Lock()
	defer im.mu.Unlock()
	m, ok := im.sent[ref.MessageID]
	if !ok {
		return c.Errorf(c.CodeNotFound, "message %s", ref.MessageID)
	}
	m.Text = text
	m.Edits++
	return nil
}

func (im *IM) AskConfirm(_ context.Context, p c.ConfirmPrompt) (c.IMMessageRef, error) {
	im.mu.Lock()
	defer im.mu.Unlock()
	im.nextID++
	id := fmt.Sprintf("m_%d", im.nextID)
	ref := c.IMMessageRef{Chat: p.Chat, MessageID: id}
	im.sent[id] = &SentMessage{Ref: ref, Text: p.Text, Confirm: p.Confirm}
	im.order = append(im.order, id)
	return ref, nil
}

func (im *IM) SendDocument(_ context.Context, chat c.IMChat, filename string, data []byte, caption string) (c.IMMessageRef, error) {
	im.mu.Lock()
	defer im.mu.Unlock()
	im.nextID++
	id := fmt.Sprintf("m_%d", im.nextID)
	ref := c.IMMessageRef{Chat: chat, MessageID: id}
	im.sent[id] = &SentMessage{
		Ref:      ref,
		Text:     caption,
		Filename: filename,
		Data:     slices.Clone(data),
	}
	im.order = append(im.order, id)
	return ref, nil
}

func (im *IM) Messages() []SentMessage {
	im.mu.Lock()
	defer im.mu.Unlock()
	out := make([]SentMessage, 0, len(im.order))
	for _, id := range im.order {
		out = append(out, *im.sent[id])
	}
	return slices.Clone(out)
}
