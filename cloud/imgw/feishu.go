package imgw

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

const (
	defaultFeishuBaseURL = "https://open.feishu.cn"
	feishuTokenLeeway    = 2 * time.Minute
)

// feishuIM bridges Feishu/Lark through the event subscription webhook and the
// Open Platform message API. Interactive cards carry the confirmation and
// task-picker buttons; card.action.trigger events come back to the same
// webhook.
type feishuIM struct {
	appID             string
	appSecret         string
	verificationToken string
	encryptKey        string
	baseURL           string
	client            *http.Client
	inbox             webhookInbox

	mu      sync.Mutex
	token   string
	expires time.Time
	now     func() time.Time
}

var (
	_ c.IM            = (*feishuIM)(nil)
	_ PlatformAdapter = (*feishuIM)(nil)
	_ buttonPicker    = (*feishuIM)(nil)
)

// NewFeishu constructs a Feishu/Lark adapter. baseURL may be empty (Feishu
// production) or https://open.larksuite.com for Lark.
func NewFeishu(appID, appSecret, verificationToken, encryptKey, baseURL string, client *http.Client) PlatformAdapter {
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	if strings.TrimSpace(baseURL) == "" {
		baseURL = defaultFeishuBaseURL
	}
	return &feishuIM{
		appID:             strings.TrimSpace(appID),
		appSecret:         strings.TrimSpace(appSecret),
		verificationToken: strings.TrimSpace(verificationToken),
		encryptKey:        strings.TrimSpace(encryptKey),
		baseURL:           strings.TrimRight(strings.TrimSpace(baseURL), "/"),
		client:            client,
		now:               time.Now,
	}
}

// Platform names the adapter for MultiIM routing.
func (f *feishuIM) Platform() string { return "feishu" }

// Run publishes the inbound handler for HTTP pushes until ctx is cancelled.
func (f *feishuIM) Run(ctx context.Context, handle func(context.Context, c.IMInbound)) error {
	return f.inbox.Run(ctx, handle)
}

type feishuEnvelope struct {
	Schema    string `json:"schema"`
	Type      string `json:"type,omitempty"`
	Challenge string `json:"challenge,omitempty"`
	Token     string `json:"token,omitempty"`
	Encrypt   string `json:"encrypt,omitempty"`
	Header    struct {
		EventID    string `json:"event_id"`
		EventType  string `json:"event_type"`
		Token      string `json:"token"`
		AppID      string `json:"app_id"`
		CreateTime string `json:"create_time"`
	} `json:"header"`
	Event json.RawMessage `json:"event"`
}

type feishuMessageEvent struct {
	Sender struct {
		SenderID struct {
			OpenID  string `json:"open_id"`
			UserID  string `json:"user_id"`
			UnionID string `json:"union_id"`
		} `json:"sender_id"`
		SenderType string `json:"sender_type"`
	} `json:"sender"`
	Message struct {
		MessageID   string `json:"message_id"`
		ChatID      string `json:"chat_id"`
		ChatType    string `json:"chat_type"`
		MessageType string `json:"message_type"`
		Content     string `json:"content"`
		CreateTime  string `json:"create_time"`
	} `json:"message"`
}

type feishuCardEvent struct {
	Operator struct {
		OpenID string `json:"open_id"`
	} `json:"operator"`
	Action struct {
		Value map[string]string `json:"value"`
		Tag   string            `json:"tag"`
	} `json:"action"`
	Context struct {
		OpenMessageID string `json:"open_message_id"`
		OpenChatID    string `json:"open_chat_id"`
	} `json:"context"`
}

// ServeWebhook accepts one Feishu event callback (message or card action).
func (f *feishuIM) ServeWebhook(w http.ResponseWriter, r *http.Request) {
	raw, err := readWebhookBody(r)
	if err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	payload, err := f.decodeRequest(r, raw)
	if err != nil {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	var envelope feishuEnvelope
	if err := json.Unmarshal(payload, &envelope); err != nil {
		http.Error(w, "bad event", http.StatusBadRequest)
		return
	}

	// v1 URL verification handshake echoes the challenge.
	if envelope.Type == "url_verification" {
		if !f.validToken(envelope.Token) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"challenge": envelope.Challenge})
		return
	}
	if !f.validToken(envelope.Header.Token) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	if f.appID != "" && envelope.Header.AppID != "" && envelope.Header.AppID != f.appID {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	inbound, ok := feishuInbound(envelope)
	if !ok {
		writeJSON(w, http.StatusOK, map[string]int{"code": 0})
		return
	}
	ctx := context.WithoutCancel(r.Context())
	// Only the authenticated event proves this specific conversation is private.
	if inbound.Command == "key" && (f.verificationToken != "" || f.encryptKey != "") && envelope.Header.AppID == f.appID {
		var event feishuMessageEvent
		if json.Unmarshal(envelope.Event, &event) == nil && event.Message.ChatType == "p2p" {
			ctx = context.WithValue(ctx, privateFeishuChat{}, inbound.Chat)
		}
	}
	if !f.inbox.dispatch(ctx, inbound) {
		http.Error(w, "gateway not running", http.StatusServiceUnavailable)
		return
	}
	writeJSON(w, http.StatusOK, map[string]int{"code": 0})
}

func (f *feishuIM) validToken(token string) bool {
	return f.verificationToken == "" || hmac.Equal([]byte(token), []byte(f.verificationToken))
}

// decodeRequest verifies the Lark signature and decrypts the payload when an
// encrypt key is configured (Feishu encrypt mode is mandatory for card action
// callbacks).
func (f *feishuIM) decodeRequest(r *http.Request, raw []byte) ([]byte, error) {
	if f.encryptKey == "" {
		return raw, nil
	}
	timestamp := r.Header.Get("X-Lark-Request-Timestamp")
	nonce := r.Header.Get("X-Lark-Request-Nonce")
	signature := strings.ToLower(strings.TrimSpace(r.Header.Get("X-Lark-Signature")))
	sum := sha256.Sum256([]byte(timestamp + nonce + f.encryptKey + string(raw)))
	want := hex.EncodeToString(sum[:])
	if signature == "" || !hmac.Equal([]byte(signature), []byte(want)) {
		return nil, c.Errorf(c.CodeUnauthenticated, "feishu signature mismatch")
	}
	var outer struct {
		Encrypt string `json:"encrypt"`
	}
	if err := json.Unmarshal(raw, &outer); err != nil || outer.Encrypt == "" {
		return nil, c.Errorf(c.CodeInvalidArgument, "feishu encrypted payload")
	}
	return feishuDecrypt(f.encryptKey, outer.Encrypt)
}

// feishuDecrypt implements Feishu's AES-256-CBC envelope: key =
// SHA256(encrypt_key), IV = first 16 bytes, PKCS#7 padding.
func feishuDecrypt(encryptKey, encoded string) ([]byte, error) {
	raw, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil || len(raw) < aes.BlockSize+1 || len(raw)%aes.BlockSize != 0 {
		return nil, c.Errorf(c.CodeInvalidArgument, "feishu encrypted payload")
	}
	key := sha256.Sum256([]byte(encryptKey))
	block, err := aes.NewCipher(key[:])
	if err != nil {
		return nil, c.Errorf(c.CodeInternal, "feishu cipher")
	}
	plain := make([]byte, len(raw)-aes.BlockSize)
	cipher.NewCBCDecrypter(block, raw[:aes.BlockSize]).CryptBlocks(plain, raw[aes.BlockSize:])
	if len(plain) == 0 {
		return nil, c.Errorf(c.CodeInvalidArgument, "feishu encrypted payload")
	}
	padding := int(plain[len(plain)-1])
	if padding == 0 || padding > aes.BlockSize || padding > len(plain) {
		return nil, c.Errorf(c.CodeInvalidArgument, "feishu padding")
	}
	return plain[:len(plain)-padding], nil
}

func feishuInbound(envelope feishuEnvelope) (c.IMInbound, bool) {
	switch envelope.Header.EventType {
	case "im.message.receive_v1":
		return feishuMessageToInbound(envelope.Event)
	case "card.action.trigger":
		return feishuCardActionToInbound(envelope.Event)
	default:
		return c.IMInbound{}, false
	}
}

func feishuMessageToInbound(raw json.RawMessage) (c.IMInbound, bool) {
	var event feishuMessageEvent
	if err := json.Unmarshal(raw, &event); err != nil {
		return c.IMInbound{}, false
	}
	if event.Message.ChatID == "" {
		return c.IMInbound{}, false
	}
	userID := event.Sender.SenderID.OpenID
	if userID == "" {
		userID = event.Sender.SenderID.UserID
	}
	message := Message{
		ID:   c.MessageID(event.Message.MessageID),
		From: c.IMIdentity{Platform: "feishu", UserID: userID},
		Chat: c.IMChat{Platform: "feishu", ChatID: event.Message.ChatID},
		At:   feishuTime(event.Message.CreateTime),
	}
	switch event.Message.MessageType {
	case "text", "post":
		message.Text = feishuText(event.Message.MessageType, event.Message.Content)
		message.Kind = MessageText
	default:
		// Images/files/audio never reach the task pipeline; explain that the
		// pipeline is text-only instead of dropping the update silently.
		message.Kind = MessageMedia
		a := Attachment{Kind: feishuAttachmentKind(event.Message.MessageType)}
		var file struct {
			Key   string `json:"file_key"`
			Name  string `json:"file_name"`
			Image string `json:"image_key"`
		}
		if json.Unmarshal([]byte(event.Message.Content), &file) == nil {
			a.FileName = file.Name
			if file.Key == "" {
				file.Key = file.Image
			}
			if file.Key != "" && event.Message.MessageID != "" {
				a.FileID = event.Message.MessageID + "/" + file.Key
			}
		}
		message.Attachments = []Attachment{a}
	}
	return message.Inbound()
}

func feishuAttachmentKind(messageType string) string {
	switch messageType {
	case "image":
		return "photo"
	case "file":
		return "document"
	case "audio":
		return "audio"
	case "media":
		return "video"
	case "sticker":
		return "sticker"
	default:
		return "document"
	}
}

// feishuText extracts plain text from a Feishu text or post content payload.
func feishuText(messageType, content string) string {
	switch messageType {
	case "text":
		var payload struct {
			Text string `json:"text"`
		}
		if json.Unmarshal([]byte(content), &payload) == nil {
			return payload.Text
		}
	case "post":
		var payload struct {
			Title   string `json:"title"`
			Content [][]struct {
				Tag  string `json:"tag"`
				Text string `json:"text"`
			} `json:"content"`
		}
		if json.Unmarshal([]byte(content), &payload) == nil {
			var lines []string
			if payload.Title != "" {
				lines = append(lines, payload.Title)
			}
			for _, paragraph := range payload.Content {
				var line strings.Builder
				for _, element := range paragraph {
					if element.Tag == "text" || element.Tag == "a" {
						line.WriteString(element.Text)
					}
				}
				if text := strings.TrimSpace(line.String()); text != "" {
					lines = append(lines, text)
				}
			}
			return strings.Join(lines, "\n")
		}
	}
	return ""
}

func feishuCardActionToInbound(raw json.RawMessage) (c.IMInbound, bool) {
	var event feishuCardEvent
	if err := json.Unmarshal(raw, &event); err != nil {
		return c.IMInbound{}, false
	}
	data := strings.TrimSpace(event.Action.Value["data"])
	if data == "" || event.Operator.OpenID == "" || event.Context.OpenChatID == "" {
		return c.IMInbound{}, false
	}
	return Message{
		Kind:     MessageCallback,
		Callback: data,
		From:     c.IMIdentity{Platform: "feishu", UserID: event.Operator.OpenID},
		Chat:     c.IMChat{Platform: "feishu", ChatID: event.Context.OpenChatID},
	}.Inbound()
}

func feishuTime(value string) time.Time {
	millis, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
	if err != nil || millis <= 0 {
		return time.Time{}
	}
	return time.UnixMilli(millis).UTC()
}

func (f *feishuIM) Send(ctx context.Context, chat c.IMChat, text string) (c.IMMessageRef, error) {
	body := map[string]string{
		"receive_id": chat.ChatID,
		"msg_type":   "text",
		"content":    feishuJSON(map[string]string{"text": text}),
	}
	messageID, err := f.sendMessage(ctx, body)
	if err != nil {
		return c.IMMessageRef{}, err
	}
	return c.IMMessageRef{Chat: chat, MessageID: messageID}, nil
}

func (f *feishuIM) Edit(ctx context.Context, ref c.IMMessageRef, text string) error {
	token, err := f.tenantToken(ctx)
	if err != nil {
		return err
	}
	endpoint := f.baseURL + "/open-apis/im/v1/messages/" + ref.MessageID
	status, body, err := httpJSON(ctx, f.client, http.MethodPatch, endpoint, map[string]string{
		"Authorization": "Bearer " + token,
	}, map[string]string{"content": feishuJSON(map[string]string{"text": text})})
	if err != nil {
		return err
	}
	return feishuCheck("update_message", status, body)
}

// AskConfirm sends an interactive card with approve/deny buttons.
func (f *feishuIM) AskConfirm(ctx context.Context, p c.ConfirmPrompt) (c.IMMessageRef, error) {
	actions := []Button{
		{Text: "Approve", Data: "approve:" + string(p.Confirm)},
		{Text: "Deny", Data: "deny:" + string(p.Confirm)},
	}
	return f.sendCard(ctx, p.Chat, "确认操作", p.Text, [][]Button{actions})
}

func (f *feishuIM) sendTaskPicker(ctx context.Context, chat c.IMChat, text string, buttons [][]Button) (c.IMMessageRef, error) {
	return f.sendCard(ctx, chat, "选择执行机器", text, buttons)
}

// Keep the same interactive message through selection, progress and completion.
func (f *feishuIM) editTaskPicker(ctx context.Context, ref c.IMMessageRef, text string, buttons [][]Button) error {
	if len(buttons) == 0 {
		return f.editStatus(ctx, ref, text)
	}
	return f.editCard(ctx, ref, "选择执行机器", text, buttons)
}

func (f *feishuIM) sendCard(ctx context.Context, chat c.IMChat, title, text string, buttons [][]Button) (c.IMMessageRef, error) {
	card := feishuCard(title, text, buttons)
	body := map[string]string{
		"receive_id": chat.ChatID,
		"msg_type":   "interactive",
		"content":    feishuJSON(card),
	}
	messageID, err := f.sendMessage(ctx, body)
	if err != nil {
		return c.IMMessageRef{}, err
	}
	return c.IMMessageRef{Chat: chat, MessageID: messageID}, nil
}

func (f *feishuIM) editCard(ctx context.Context, ref c.IMMessageRef, title, text string, buttons [][]Button) error {
	token, err := f.tenantToken(ctx)
	if err != nil {
		return err
	}
	endpoint := f.baseURL + "/open-apis/im/v1/messages/" + ref.MessageID
	status, body, err := httpJSON(ctx, f.client, http.MethodPatch, endpoint, map[string]string{
		"Authorization": "Bearer " + token,
	}, map[string]string{"content": feishuJSON(feishuCard(title, text, buttons))})
	if err != nil {
		return err
	}
	return feishuCheck("update_card", status, body)
}

func (f *feishuIM) sendMessage(ctx context.Context, body map[string]string) (string, error) {
	token, err := f.tenantToken(ctx)
	if err != nil {
		return "", err
	}
	endpoint := f.baseURL + "/open-apis/im/v1/messages?receive_id_type=chat_id"
	status, raw, err := httpJSON(ctx, f.client, http.MethodPost, endpoint, map[string]string{
		"Authorization": "Bearer " + token,
	}, body)
	if err != nil {
		return "", err
	}
	if err := feishuCheck("send_message", status, raw); err != nil {
		return "", err
	}
	var resp struct {
		Data struct {
			MessageID string `json:"message_id"`
		} `json:"data"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil || resp.Data.MessageID == "" {
		return "", c.Errorf(c.CodeInternal, "decode feishu send response")
	}
	return resp.Data.MessageID, nil
}

// tenantToken caches the app access token until shortly before it expires.
func (f *feishuIM) tenantToken(ctx context.Context) (string, error) {
	f.mu.Lock()
	if f.token != "" && f.now().Before(f.expires.Add(-feishuTokenLeeway)) {
		token := f.token
		f.mu.Unlock()
		return token, nil
	}
	f.mu.Unlock()

	if f.appID == "" || f.appSecret == "" {
		return "", c.Errorf(c.CodeInvalidArgument, "feishu app id and secret required")
	}
	status, raw, err := httpJSON(ctx, f.client, http.MethodPost, f.baseURL+"/open-apis/auth/v3/tenant_access_token/internal", nil, map[string]string{
		"app_id": f.appID, "app_secret": f.appSecret,
	})
	if err != nil {
		return "", err
	}
	if err := feishuCheck("tenant_access_token", status, raw); err != nil {
		return "", err
	}
	var resp struct {
		Token  string `json:"tenant_access_token"`
		Expire int    `json:"expire"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil || resp.Token == "" {
		return "", c.Errorf(c.CodeInternal, "decode feishu token response")
	}
	f.mu.Lock()
	f.token = resp.Token
	f.expires = f.now().Add(time.Duration(resp.Expire) * time.Second)
	f.mu.Unlock()
	return resp.Token, nil
}

func feishuCheck(op string, status int, body []byte) error {
	var resp struct {
		Code int    `json:"code"`
		Msg  string `json:"msg"`
	}
	_ = json.Unmarshal(body, &resp)
	if status < 400 && resp.Code == 0 {
		return nil
	}
	detail := strings.TrimSpace(resp.Msg)
	if detail == "" {
		detail = fmt.Sprintf("status %d code %d", status, resp.Code)
	}
	switch {
	case status == http.StatusUnauthorized || resp.Code == 99991663 || resp.Code == 99991664:
		return c.Errorf(c.CodeUnauthenticated, "feishu %s: %s", op, detail)
	case status == http.StatusForbidden:
		return c.Errorf(c.CodeDenied, "feishu %s: %s", op, detail)
	case status == http.StatusNotFound:
		return c.Errorf(c.CodeNotFound, "feishu %s: %s", op, detail)
	case status == http.StatusTooManyRequests || status >= 500:
		return c.Errorf(c.CodeUnavailable, "feishu %s: %s", op, detail)
	default:
		return c.Errorf(c.CodeInvalidArgument, "feishu %s: %s", op, detail)
	}
}

func feishuCard(title, text string, buttons [][]Button) map[string]any {
	elements := []any{
		map[string]any{
			"tag":  "div",
			"text": map[string]any{"tag": "plain_text", "content": text},
		},
	}
	var actions []any
	for _, row := range buttons {
		for _, button := range row {
			actions = append(actions, map[string]any{
				"tag":   "button",
				"type":  "default",
				"text":  map[string]any{"tag": "plain_text", "content": button.Text},
				"value": map[string]string{"data": button.Data},
			})
		}
	}
	if len(actions) > 0 {
		elements = append(elements, map[string]any{"tag": "action", "actions": actions})
	}
	return map[string]any{
		"config":   map[string]any{"wide_screen_mode": true},
		"header":   map[string]any{"title": map[string]any{"tag": "plain_text", "content": title}},
		"elements": elements,
	}
}

func feishuJSON(value any) string {
	raw, err := json.Marshal(value)
	if err != nil {
		return "{}"
	}
	return string(raw)
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
