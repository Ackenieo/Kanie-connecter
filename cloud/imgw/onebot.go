package imgw

import (
	"context"
	"crypto/hmac"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

// oneBotAPIBase defaults to a local OneBot v11 implementation (go-cqhttp,
// NapCat, Lagrange) exposing the HTTP API.
const oneBotAPIBase = "http://127.0.0.1:3000"

// oneBotIM bridges QQ through the OneBot v11 HTTP reporter (inbound webhook)
// and HTTP API (outbound). Chat IDs are tagged so group and private targets
// stay distinguishable: "group:123" and "private:456".
type oneBotIM struct {
	apiBase string
	token   string
	secret  string
	client  *http.Client
	inbox   webhookInbox
}

var (
	_ c.IM            = (*oneBotIM)(nil)
	_ PlatformAdapter = (*oneBotIM)(nil)
)

// NewOneBot constructs a OneBot v11 adapter. secret verifies the
// X-Signature of inbound reports; token authorizes outgoing API calls.
func NewOneBot(apiBase, token, secret string, client *http.Client) PlatformAdapter {
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	if strings.TrimSpace(apiBase) == "" {
		apiBase = oneBotAPIBase
	}
	return &oneBotIM{
		apiBase: strings.TrimRight(strings.TrimSpace(apiBase), "/"),
		token:   strings.TrimSpace(token),
		secret:  strings.TrimSpace(secret),
		client:  client,
	}
}

// Platform names the adapter for MultiIM routing.
func (o *oneBotIM) Platform() string { return "onebot" }

// Run publishes the inbound handler for HTTP pushes until ctx is cancelled.
func (o *oneBotIM) Run(ctx context.Context, handle func(context.Context, c.IMInbound)) error {
	return o.inbox.Run(ctx, handle)
}

type oneBotEvent struct {
	PostType    string          `json:"post_type"`
	MessageType string          `json:"message_type"`
	SubType     string          `json:"sub_type"`
	MessageID   json.RawMessage `json:"message_id"`
	GroupID     int64           `json:"group_id"`
	UserID      int64           `json:"user_id"`
	SelfID      int64           `json:"self_id"`
	RawMessage  string          `json:"raw_message"`
	Message     json.RawMessage `json:"message"`
	Time        int64           `json:"time"`
	Sender      *struct {
		UserID   int64  `json:"user_id"`
		Nickname string `json:"nickname"`
	} `json:"sender"`
}

type oneBotSegment struct {
	Type string `json:"type"`
	Data struct {
		Text   string `json:"text"`
		FileID string `json:"file_id"`
		File   string `json:"file"`
		Name   string `json:"name"`
		URL    string `json:"url"`
	} `json:"data"`
}

// ServeWebhook accepts one OneBot v11 HTTP event report.
func (o *oneBotIM) ServeWebhook(w http.ResponseWriter, r *http.Request) {
	raw, err := readWebhookBody(r)
	if err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	if err := o.verify(r, raw); err != nil {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	var event oneBotEvent
	if err := json.Unmarshal(raw, &event); err != nil {
		http.Error(w, "bad event", http.StatusBadRequest)
		return
	}
	inbound, ok := oneBotEventToMessage(event).Inbound()
	if !ok {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if !o.inbox.dispatch(context.WithoutCancel(r.Context()), inbound) {
		http.Error(w, "gateway not running", http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// verify checks the reporter secret (HMAC-SHA1 over the raw body) and, when
// configured, a bearer token header.
func (o *oneBotIM) verify(r *http.Request, raw []byte) error {
	if o.secret != "" {
		signature := strings.ToLower(strings.TrimSpace(r.Header.Get("X-Signature")))
		mac := hmac.New(sha1.New, []byte(o.secret))
		mac.Write(raw)
		want := "sha1=" + hex.EncodeToString(mac.Sum(nil))
		if !hmac.Equal([]byte(signature), []byte(want)) {
			return c.Errorf(c.CodeUnauthenticated, "onebot signature mismatch")
		}
	}
	if token := o.token; token != "" {
		if auth := strings.TrimSpace(r.Header.Get("Authorization")); auth != "" {
			if !strings.EqualFold(auth, "Bearer "+token) {
				return c.Errorf(c.CodeUnauthenticated, "onebot token mismatch")
			}
		}
	}
	return nil
}

// oneBotEventToMessage normalizes a OneBot message event; non-message reports
// (heartbeat, notice) produce an empty Message and are ignored by Inbound.
func oneBotEventToMessage(event oneBotEvent) Message {
	if event.PostType != "message" || event.UserID == 0 {
		return Message{}
	}
	var chatID string
	switch event.MessageType {
	case "group":
		if event.GroupID == 0 {
			return Message{}
		}
		chatID = "group:" + strconv.FormatInt(event.GroupID, 10)
	case "private":
		chatID = "private:" + strconv.FormatInt(event.UserID, 10)
	default:
		return Message{}
	}
	m := Message{
		ID:   c.MessageID(oneBotFlexID(event.MessageID)),
		From: c.IMIdentity{Platform: "onebot", UserID: strconv.FormatInt(event.UserID, 10)},
		Chat: c.IMChat{Platform: "onebot", ChatID: chatID},
		At:   unixTime(event.Time),
	}
	m.Text, m.Attachments = oneBotContent(event)
	m.Kind = MessageText
	if len(m.Attachments) > 0 {
		m.Kind = MessageMedia
	}
	return m
}

func oneBotContent(event oneBotEvent) (string, []Attachment) {
	var segments []oneBotSegment
	if len(event.Message) > 0 && json.Unmarshal(event.Message, &segments) != nil {
		// String-format message (CQ codes): keep the raw text as-is.
		var text string
		if json.Unmarshal(event.Message, &text) == nil {
			if text == "" {
				text = event.RawMessage
			}
			return text, nil
		}
	}
	if len(segments) == 0 {
		return event.RawMessage, nil
	}

	var text strings.Builder
	var attachments []Attachment
	for _, segment := range segments {
		switch segment.Type {
		case "text":
			if segment.Data.Text != "" {
				text.WriteString(segment.Data.Text)
			} else {
				text.WriteString(segment.Data.File)
			}
		case "at":
			text.WriteString(segment.Data.Name)
		case "image":
			attachments = append(attachments, Attachment{Kind: "photo", FileID: segment.Data.File, FileName: segment.Data.Name})
		case "record":
			attachments = append(attachments, Attachment{Kind: "voice", FileID: segment.Data.File})
		case "video":
			attachments = append(attachments, Attachment{Kind: "video", FileID: segment.Data.File, FileName: segment.Data.Name})
		case "file":
			id, name := segment.Data.FileID, segment.Data.Name
			if id == "" {
				id = segment.Data.File
			} else if name == "" {
				name = segment.Data.File
			}
			attachments = append(attachments, Attachment{Kind: "document", FileID: id, FileName: name})
		}
	}
	return strings.TrimSpace(text.String()), attachments
}

func oneBotFlexID(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var text string
	if json.Unmarshal(raw, &text) == nil {
		return text
	}
	var number int64
	if json.Unmarshal(raw, &number) == nil {
		return strconv.FormatInt(number, 10)
	}
	return ""
}

func (o *oneBotIM) Send(ctx context.Context, chat c.IMChat, text string) (c.IMMessageRef, error) {
	payload := map[string]any{"message": text, "auto_escape": true}
	messageType, target, err := oneBotTarget(chat.ChatID)
	if err != nil {
		return c.IMMessageRef{}, err
	}
	payload["message_type"] = messageType
	if messageType == "group" {
		payload["group_id"] = target
	} else {
		payload["user_id"] = target
	}

	status, body, err := httpJSON(ctx, o.client, http.MethodPost, o.apiBase+"/send_msg", o.headers(), payload)
	if err != nil {
		return c.IMMessageRef{}, err
	}
	if status >= 400 {
		return c.IMMessageRef{}, oneBotError("send_msg", status, body)
	}
	var resp struct {
		Status  string          `json:"status"`
		Retcode int             `json:"retcode"`
		Message string          `json:"message"`
		Wording string          `json:"wording"`
		Data    json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return c.IMMessageRef{}, c.Errorf(c.CodeInternal, "decode onebot send_msg response")
	}
	if (resp.Status != "ok" && resp.Status != "async") || (resp.Retcode != 0 && resp.Retcode != 1) {
		return c.IMMessageRef{}, oneBotError("send_msg", status, body)
	}
	var data struct {
		MessageID json.RawMessage `json:"message_id"`
	}
	_ = json.Unmarshal(resp.Data, &data)
	return c.IMMessageRef{Chat: chat, MessageID: oneBotFlexID(data.MessageID)}, nil
}

// Edit degrades to a follow-up message: OneBot v11 has no message editing, so
// the debounced progress text is appended to the chat instead.
func (o *oneBotIM) Edit(ctx context.Context, ref c.IMMessageRef, text string) error {
	_, err := o.Send(ctx, ref.Chat, text)
	return err
}

// AskConfirm degrades to text; the user answers /approve or /deny.
func (o *oneBotIM) AskConfirm(ctx context.Context, p c.ConfirmPrompt) (c.IMMessageRef, error) {
	return o.Send(ctx, p.Chat, plainConfirmText(p))
}

func (o *oneBotIM) headers() map[string]string {
	if o.token == "" {
		return nil
	}
	return map[string]string{"Authorization": "Bearer " + o.token}
}

func oneBotTarget(chatID string) (string, int64, error) {
	kind, id, ok := strings.Cut(strings.TrimSpace(chatID), ":")
	if !ok || id == "" {
		return "", 0, c.Errorf(c.CodeInvalidArgument, "onebot chat id must be group:<id> or private:<id>")
	}
	switch kind {
	case "group", "private":
	default:
		return "", 0, c.Errorf(c.CodeInvalidArgument, "onebot chat id must be group:<id> or private:<id>")
	}
	number, err := strconv.ParseInt(id, 10, 64)
	if err != nil || number <= 0 {
		return "", 0, c.Errorf(c.CodeInvalidArgument, "onebot chat id must end with a numeric id")
	}
	return kind, number, nil
}

func oneBotError(op string, status int, body []byte) *c.Error {
	var payload struct {
		Status  string `json:"status"`
		Retcode int    `json:"retcode"`
		Message string `json:"message"`
		Wording string `json:"wording"`
	}
	_ = json.Unmarshal(body, &payload)
	detail := strings.TrimSpace(payload.Wording)
	if detail == "" {
		detail = strings.TrimSpace(payload.Message)
	}
	if detail == "" {
		detail = fmt.Sprintf("status %d retcode %d", status, payload.Retcode)
	}
	switch {
	case status == http.StatusUnauthorized:
		return c.Errorf(c.CodeUnauthenticated, "onebot %s: %s", op, detail)
	case status == http.StatusForbidden:
		return c.Errorf(c.CodeDenied, "onebot %s: %s", op, detail)
	case status == http.StatusTooManyRequests || status >= 500:
		return c.Errorf(c.CodeUnavailable, "onebot %s: %s", op, detail)
	default:
		return c.Errorf(c.CodeInvalidArgument, "onebot %s: %s", op, detail)
	}
}
