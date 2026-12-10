package imgw

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

// WebhookPath mounts HTTP-push platforms (Feishu/Lark, OneBot v11) under
// POST WebhookPath<platform>, e.g. /im/webhook/feishu.
const WebhookPath = "/im/webhook/"

// maxWebhookBytes bounds an inbound webhook body so one platform cannot
// exhaust the 2C2G host's memory.
const maxWebhookBytes = 1 << 20

// Button is one platform-neutral interactive choice. Data is the callback
// payload the gateway already understands (confirm, task-picker).
type Button struct {
	Text string `json:"text"`
	Data string `json:"data"`
}

// buttonPicker renders inline choices and receives the presses. Platforms
// without native buttons simply do not implement it; the gateway then submits
// the task with automatic machine assignment instead of blocking on a choice.
type buttonPicker interface {
	sendTaskPicker(context.Context, c.IMChat, string, [][]Button) (c.IMMessageRef, error)
	editTaskPicker(context.Context, c.IMMessageRef, string, [][]Button) error
}

// PlatformAdapter is a contracts.IM that names its platform, so MultiIM can
// route outbound messages and run several adapters at once.
type PlatformAdapter interface {
	c.IM
	Platform() string
}

// errPickerUnsupported lets the gateway degrade to auto-assignment.
var errPickerUnsupported = errors.New("platform has no button picker")

// webhookAdapter is a PlatformAdapter fed by inbound HTTP POSTs instead of a
// polling loop: Run only publishes the handler, ServeWebhook dispatches.
type webhookAdapter interface {
	PlatformAdapter
	ServeWebhook(http.ResponseWriter, *http.Request)
}

// webhookInbox brokers between an HTTP handler and the gateway callback that
// only exists while Run is active.
type webhookInbox struct {
	mu     sync.Mutex
	handle func(context.Context, c.IMInbound)
}

// Run publishes handle for the lifetime of the gateway loop.
func (w *webhookInbox) Run(ctx context.Context, handle func(context.Context, c.IMInbound)) error {
	w.mu.Lock()
	w.handle = handle
	w.mu.Unlock()

	<-ctx.Done()

	w.mu.Lock()
	w.handle = nil
	w.mu.Unlock()
	return nil
}

// dispatch reports whether the gateway was running; false means the platform
// should retry, so the handler answers 503 instead of dropping the event.
func (w *webhookInbox) dispatch(ctx context.Context, inbound c.IMInbound) bool {
	w.mu.Lock()
	handle := w.handle
	w.mu.Unlock()
	if handle == nil {
		return false
	}
	handle(ctx, inbound)
	return true
}

// MultiIM runs several platform adapters at once and routes each outbound
// message or edit by chat.Platform. It is itself a contracts.IM, so the
// gateway stays platform-agnostic.
type MultiIM struct {
	mu       sync.Mutex
	adapters map[string]PlatformAdapter
	order    []string
	fallback PlatformAdapter
}

var (
	_ c.IM         = (*MultiIM)(nil)
	_ buttonPicker = (*MultiIM)(nil)
)

// NewMultiIM registers the given adapters; invalid or duplicate platforms are
// skipped so one bad token cannot take the whole gateway down.
func NewMultiIM(adapters ...PlatformAdapter) *MultiIM {
	m := &MultiIM{adapters: make(map[string]PlatformAdapter)}
	for _, adapter := range adapters {
		_ = m.Add(adapter)
	}
	return m
}

// Add registers one adapter under its platform name.
func (m *MultiIM) Add(adapter PlatformAdapter) error {
	if adapter == nil {
		return c.Errorf(c.CodeInvalidArgument, "IM adapter required")
	}
	platform := strings.ToLower(strings.TrimSpace(adapter.Platform()))
	if platform == "" {
		return c.Errorf(c.CodeInvalidArgument, "IM platform name required")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.adapters[platform]; exists {
		return c.Errorf(c.CodeConflict, "IM platform %s already registered", platform)
	}
	m.adapters[platform] = adapter
	m.order = append(m.order, platform)
	if m.fallback == nil {
		m.fallback = adapter
	}
	return nil
}

// Platforms reports the registered platform names in registration order.
func (m *MultiIM) Platforms() []string {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.order...)
}

// Len reports how many adapters are registered.
func (m *MultiIM) Len() int {
	if m == nil {
		return 0
	}
	return len(m.Platforms())
}

// HasWebhooks reports whether any adapter receives HTTP pushes.
func (m *MultiIM) HasWebhooks() bool {
	if m == nil {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, adapter := range m.adapters {
		if _, ok := adapter.(webhookAdapter); ok {
			return true
		}
	}
	return false
}

func (m *MultiIM) snapshot() []PlatformAdapter {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]PlatformAdapter, 0, len(m.order))
	for _, platform := range m.order {
		out = append(out, m.adapters[platform])
	}
	return out
}

func (m *MultiIM) adapterFor(platform string) (PlatformAdapter, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if strings.TrimSpace(platform) == "" {
		return m.fallback, m.fallback != nil
	}
	adapter, ok := m.adapters[strings.ToLower(strings.TrimSpace(platform))]
	return adapter, ok
}

func (m *MultiIM) require(platform string) (PlatformAdapter, error) {
	adapter, ok := m.adapterFor(platform)
	if !ok {
		return nil, c.Errorf(c.CodeInvalidArgument, "no IM adapter for platform %q", platform)
	}
	return adapter, nil
}

// Run starts every adapter's receive loop until ctx is cancelled.
func (m *MultiIM) Run(ctx context.Context, handle func(context.Context, c.IMInbound)) error {
	adapters := m.snapshot()
	if len(adapters) == 0 {
		return c.Errorf(c.CodeInvalidArgument, "IM adapter required")
	}

	var wg sync.WaitGroup
	errs := make(chan error, len(adapters))
	for _, adapter := range adapters {
		wg.Add(1)
		go func(adapter PlatformAdapter) {
			defer wg.Done()
			if err := adapter.Run(ctx, handle); err != nil && ctx.Err() == nil {
				select {
				case errs <- err:
				default:
				}
			}
		}(adapter)
	}
	wg.Wait()
	close(errs)

	for err := range errs {
		return err
	}
	return nil
}

func (m *MultiIM) Send(ctx context.Context, chat c.IMChat, text string) (c.IMMessageRef, error) {
	adapter, err := m.require(chat.Platform)
	if err != nil {
		return c.IMMessageRef{}, err
	}
	return adapter.Send(ctx, chat, text)
}

func (m *MultiIM) Edit(ctx context.Context, ref c.IMMessageRef, text string) error {
	adapter, err := m.require(ref.Chat.Platform)
	if err != nil {
		return err
	}
	return adapter.Edit(ctx, ref, text)
}

func (m *MultiIM) AskConfirm(ctx context.Context, p c.ConfirmPrompt) (c.IMMessageRef, error) {
	adapter, err := m.require(p.Chat.Platform)
	if err != nil {
		return c.IMMessageRef{}, err
	}
	return adapter.AskConfirm(ctx, p)
}

func (m *MultiIM) sendTaskPicker(ctx context.Context, chat c.IMChat, text string, buttons [][]Button) (c.IMMessageRef, error) {
	adapter, err := m.require(chat.Platform)
	if err != nil {
		return c.IMMessageRef{}, err
	}
	picker, ok := adapter.(buttonPicker)
	if !ok {
		return c.IMMessageRef{}, errPickerUnsupported
	}
	return picker.sendTaskPicker(ctx, chat, text, buttons)
}

func (m *MultiIM) editTaskPicker(ctx context.Context, ref c.IMMessageRef, text string, buttons [][]Button) error {
	adapter, err := m.require(ref.Chat.Platform)
	if err != nil {
		return err
	}
	picker, ok := adapter.(buttonPicker)
	if !ok {
		return errPickerUnsupported
	}
	return picker.editTaskPicker(ctx, ref, text, buttons)
}

// editText routes rich Telegram-card edits; the gateway falls back to plain
// Edit when the platform has no markup support.
func (m *MultiIM) editText(ctx context.Context, ref c.IMMessageRef, text string, entities []tgMessageEntity) error {
	adapter, err := m.require(ref.Chat.Platform)
	if err != nil {
		return err
	}
	editor, ok := adapter.(telegramCardEditor)
	if !ok {
		return c.Errorf(c.CodeInvalidArgument, "platform %q has no rich text editor", ref.Chat.Platform)
	}
	return editor.editText(ctx, ref, text, entities)
}

// WebhookHandler dispatches inbound HTTP pushes to the named adapter.
func (m *MultiIM) WebhookHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		platform := strings.Trim(strings.TrimPrefix(r.URL.Path, WebhookPath), "/")
		if platform == "" {
			http.NotFound(w, r)
			return
		}
		adapter, ok := m.adapterFor(platform)
		if !ok {
			http.NotFound(w, r)
			return
		}
		hook, ok := adapter.(webhookAdapter)
		if !ok {
			http.Error(w, "platform does not accept webhooks", http.StatusNotImplemented)
			return
		}
		hook.ServeWebhook(w, r)
	})
}

// plainConfirmText renders the text-only approval prompt used by platforms
// without inline buttons; the gateway maps "approve/deny <id>" back to a
// confirmation decision.
func plainConfirmText(p c.ConfirmPrompt) string {
	return p.Text + "\n\n回复 approve " + string(p.Confirm) + " 或 deny " + string(p.Confirm) + " 完成审批。"
}

// httpJSON performs one platform API call and returns status and body; it
// centralizes cancellation, byte limits and token-free error text.
func httpJSON(ctx context.Context, client *http.Client, method, rawURL string, header map[string]string, payload any) (int, []byte, error) {
	if client == nil {
		client = http.DefaultClient
	}
	var body io.Reader
	if payload != nil {
		raw, err := json.Marshal(payload)
		if err != nil {
			return 0, nil, c.Errorf(c.CodeInvalidArgument, "%s request body", method)
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, rawURL, body)
	if err != nil {
		return 0, nil, c.Errorf(c.CodeInvalidArgument, "%s request", method)
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for key, value := range header {
		if value != "" {
			req.Header.Set(key, value)
		}
	}
	resp, err := client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return 0, nil, c.Errorf(c.CodeCancelled, "%s cancelled", method)
		}
		return 0, nil, c.Errorf(c.CodeUnavailable, "%s request failed", method)
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxWebhookBytes))
	if err != nil {
		return resp.StatusCode, nil, c.Errorf(c.CodeUnavailable, "read %s response", method)
	}
	return resp.StatusCode, raw, nil
}

// sleepCtx waits for d unless ctx ends first; false means the caller must stop.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// readWebhookBody reads the raw request body once so signature checks and JSON
// decoding can both run on the same bytes.
func readWebhookBody(r *http.Request) ([]byte, error) {
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxWebhookBytes+1))
	if err != nil {
		return nil, c.Errorf(c.CodeInvalidArgument, "read webhook body")
	}
	if len(raw) > maxWebhookBytes {
		return nil, c.Errorf(c.CodeInvalidArgument, "webhook body too large")
	}
	return raw, nil
}
