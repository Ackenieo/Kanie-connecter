package imgw

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"strconv"
	"strings"
	"time"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

const (
	defaultTelegramBaseURL = "https://api.telegram.org"
	telegramPollTimeoutSec = 30
	telegramRetryBackoff   = 500 * time.Millisecond
	telegramMaxRespBytes   = 4 << 20
)

type telegramIM struct {
	token   string
	baseURL string
	client  *http.Client
}

var (
	_ c.IM                   = (*telegramIM)(nil)
	_ c.IMDocumentSender     = (*telegramIM)(nil)
	_ c.IMDocumentDownloader = (*telegramIM)(nil)
	_ PlatformAdapter        = (*telegramIM)(nil)
)

// Platform names the adapter for MultiIM routing.
func (t *telegramIM) Platform() string { return "telegram" }

// NewTelegram constructs a stdlib net/http Telegram Bot API adapter.
func NewTelegram(token, baseURL string, client *http.Client) PlatformAdapter {
	if baseURL == "" {
		baseURL = defaultTelegramBaseURL
	}
	baseURL = strings.TrimRight(baseURL, "/")
	if client == nil {
		client = &http.Client{Timeout: 60 * time.Second}
	}
	return &telegramIM{
		token:   token,
		baseURL: baseURL,
		client:  client,
	}
}

type tgEnvelope struct {
	OK          bool            `json:"ok"`
	Result      json.RawMessage `json:"result"`
	Description string          `json:"description,omitempty"`
	ErrorCode   int             `json:"error_code,omitempty"`
}

type tgUpdate struct {
	UpdateID      int64            `json:"update_id"`
	Message       *tgMessage       `json:"message,omitempty"`
	EditedMessage *tgMessage       `json:"edited_message,omitempty"`
	CallbackQuery *tgCallbackQuery `json:"callback_query,omitempty"`
}

type tgMessage struct {
	MessageID       int64             `json:"message_id"`
	From            *tgUser           `json:"from,omitempty"`
	Chat            tgChat            `json:"chat"`
	Text            string            `json:"text,omitempty"`
	Caption         string            `json:"caption,omitempty"`
	Entities        []tgMessageEntity `json:"entities,omitempty"`
	CaptionEntities []tgMessageEntity `json:"caption_entities,omitempty"`
	Date            int64             `json:"date,omitempty"`
	MessageThreadID int64             `json:"message_thread_id,omitempty"`
	ReplyToMessage  *tgMessage        `json:"reply_to_message,omitempty"`

	Photo     []tgPhotoSize `json:"photo,omitempty"`
	Document  *tgFileMedia  `json:"document,omitempty"`
	Voice     *tgFileMedia  `json:"voice,omitempty"`
	Audio     *tgFileMedia  `json:"audio,omitempty"`
	Video     *tgFileMedia  `json:"video,omitempty"`
	VideoNote *tgFileMedia  `json:"video_note,omitempty"`
	Sticker   *tgFileMedia  `json:"sticker,omitempty"`
	Animation *tgFileMedia  `json:"animation,omitempty"`

	Location *tgLocation `json:"location,omitempty"`
	Venue    *tgVenue    `json:"venue,omitempty"`
	Contact  *tgContact  `json:"contact,omitempty"`
	Poll     *tgPoll     `json:"poll,omitempty"`
	Dice     *tgDice     `json:"dice,omitempty"`

	NewChatMembers        []tgUser   `json:"new_chat_members,omitempty"`
	LeftChatMember        *tgUser    `json:"left_chat_member,omitempty"`
	PinnedMessage         *tgMessage `json:"pinned_message,omitempty"`
	GroupChatCreated      bool       `json:"group_chat_created,omitempty"`
	SupergroupChatCreated bool       `json:"supergroup_chat_created,omitempty"`
	ChannelChatCreated    bool       `json:"channel_chat_created,omitempty"`
	MigrateToChatID       int64      `json:"migrate_to_chat_id,omitempty"`
}

// tgPhotoSize is one rendition of an uploaded photo.
type tgPhotoSize struct {
	FileID   string `json:"file_id"`
	FileSize int64  `json:"file_size,omitempty"`
	Width    int    `json:"width,omitempty"`
	Height   int    `json:"height,omitempty"`
}

// tgFileMedia is the shared shape of document/voice/audio/video/sticker/animation.
type tgFileMedia struct {
	FileID   string `json:"file_id"`
	FileName string `json:"file_name,omitempty"`
	MimeType string `json:"mime_type,omitempty"`
	FileSize int64  `json:"file_size,omitempty"`
	Duration int    `json:"duration,omitempty"`
	Width    int    `json:"width,omitempty"`
	Height   int    `json:"height,omitempty"`
	Emoji    string `json:"emoji,omitempty"`
}

type tgLocation struct {
	Longitude float64 `json:"longitude"`
	Latitude  float64 `json:"latitude"`
}

type tgVenue struct {
	Title   string `json:"title,omitempty"`
	Address string `json:"address,omitempty"`
}

type tgContact struct {
	PhoneNumber string `json:"phone_number,omitempty"`
	FirstName   string `json:"first_name,omitempty"`
	LastName    string `json:"last_name,omitempty"`
}

type tgPoll struct {
	Question string `json:"question,omitempty"`
}

type tgDice struct {
	Emoji string `json:"emoji,omitempty"`
	Value int    `json:"value,omitempty"`
}

type tgCallbackQuery struct {
	ID      string     `json:"id"`
	From    tgUser     `json:"from"`
	Message *tgMessage `json:"message,omitempty"`
	Data    string     `json:"data,omitempty"`
}

type tgUser struct {
	ID int64 `json:"id"`
}

type tgChat struct {
	ID int64 `json:"id"`
}

type tgInlineKeyboardMarkup struct {
	InlineKeyboard [][]tgInlineKeyboardButton `json:"inline_keyboard"`
}

type tgInlineKeyboardButton struct {
	Text         string `json:"text"`
	CallbackData string `json:"callback_data"`
}

func (t *telegramIM) Run(ctx context.Context, handle func(context.Context, c.IMInbound)) error {
	if t.token == "" {
		return c.Errorf(c.CodeInvalidArgument, "telegram bot token required")
	}
	var offset int64
	for {
		if ctx.Err() != nil {
			return nil
		}
		updates, err := t.getUpdates(ctx, offset, telegramPollTimeoutSec)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			timer := time.NewTimer(telegramRetryBackoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil
			case <-timer.C:
			}
			continue
		}
		for _, u := range updates {
			if u.UpdateID >= offset {
				offset = u.UpdateID + 1
			}
			t.dispatchUpdate(ctx, u, handle)
		}
	}
}

func (t *telegramIM) dispatchUpdate(ctx context.Context, u tgUpdate, handle func(context.Context, c.IMInbound)) {
	if u.CallbackQuery != nil {
		// Dismiss the Telegram client loading spinner best-effort.
		_ = t.answerCallbackQuery(ctx, u.CallbackQuery.ID)
		if inbound, ok := parseCallbackInbound(u.CallbackQuery); ok && handle != nil {
			handle(ctx, inbound)
		}
		return
	}
	if u.Message != nil && u.Message.From != nil {
		if inbound, ok := parseMessageInbound(u.Message); ok && handle != nil {
			handle(ctx, inbound)
		}
	}
	// edited_message is intentionally not re-dispatched: re-running a task
	// because its prompt was edited would execute work twice.
}

func parseMessageInbound(msg *tgMessage) (c.IMInbound, bool) {
	if msg == nil || msg.From == nil {
		return c.IMInbound{}, false
	}
	return tgMessageToMessage(msg).Inbound()
}

func parseSlashCommand(text string) (cmd, args string, ok bool) {
	trimmed := strings.TrimSpace(text)
	if !strings.HasPrefix(trimmed, "/") {
		return "", "", false
	}
	body := trimmed[1:]
	if body == "" {
		return "", "", false
	}
	first := body
	if idx := strings.IndexAny(body, " \t\r\n"); idx >= 0 {
		first = body[:idx]
		args = strings.TrimSpace(body[idx+1:])
	}
	if at := strings.IndexByte(first, '@'); at >= 0 {
		first = first[:at]
	}
	cmd = strings.ToLower(strings.TrimSpace(first))
	if cmd == "" {
		return "", "", false
	}
	return cmd, args, true
}

func parseCallbackInbound(cb *tgCallbackQuery) (c.IMInbound, bool) {
	return tgCallbackToMessage(cb).Inbound()
}

// tgCallbackToMessage normalizes a button press into the same Message shape as
// text so routing, storage and logging see one type of inbound event.
func tgCallbackToMessage(cb *tgCallbackQuery) Message {
	if cb == nil {
		return Message{}
	}
	chatID := cb.From.ID
	m := Message{Kind: MessageCallback, Callback: cb.Data}
	if cb.Message != nil {
		chatID = cb.Message.Chat.ID
		if cb.Message.MessageThreadID != 0 {
			m.Thread = strconv.FormatInt(cb.Message.MessageThreadID, 10)
		}
		m.ID = c.MessageID(strconv.FormatInt(cb.Message.MessageID, 10))
	}
	m.From = c.IMIdentity{Platform: "telegram", UserID: strconv.FormatInt(cb.From.ID, 10)}
	m.Chat = c.IMChat{Platform: "telegram", ChatID: strconv.FormatInt(chatID, 10)}
	return m
}

func tgTopic(address string) int64 { n, _ := strconv.ParseInt(topicID(address), 10, 64); return n }

func (t *telegramIM) Send(ctx context.Context, chat c.IMChat, text string) (c.IMMessageRef, error) {
	payload := struct {
		Thread int64  `json:"message_thread_id,omitempty"`
		ChatID string `json:"chat_id"`
		Text   string `json:"text"`
	}{
		ChatID: roomID(chat.ChatID), Thread: tgTopic(chat.ChatID),
		Text: text,
	}
	var msg tgMessage
	if err := t.call(ctx, "sendMessage", payload, &msg); err != nil {
		return c.IMMessageRef{}, err
	}
	return c.IMMessageRef{
		Chat:      chat,
		MessageID: strconv.FormatInt(msg.MessageID, 10),
	}, nil
}

func (t *telegramIM) DownloadDocument(ctx context.Context, fileID string) (io.ReadCloser, error) {
	if t.token == "" {
		return nil, c.Errorf(c.CodeInvalidArgument, "telegram bot token required")
	}
	var tgFile struct {
		FilePath string `json:"file_path"`
		FileSize int64  `json:"file_size"`
	}
	if err := t.call(ctx, "getFile", map[string]string{"file_id": fileID}, &tgFile); err != nil {
		return nil, err
	}
	if tgFile.FilePath == "" {
		return nil, c.Errorf(c.CodeNotFound, "telegram file path unavailable")
	}
	if tgFile.FileSize > c.MaxTelegramDocumentBytes {
		return nil, c.Errorf(c.CodeInvalidArgument, "telegram document exceeds %d bytes", c.MaxTelegramDocumentBytes)
	}
	dlURL := fmt.Sprintf("%s/file/bot%s/%s", t.baseURL, t.token, strings.TrimLeft(tgFile.FilePath, "/"))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, dlURL, nil)
	if err != nil {
		return nil, c.Errorf(c.CodeInvalidArgument, "build telegram file request")
	}
	resp, err := t.client.Do(req)
	if err != nil {
		return nil, c.Errorf(c.CodeUnavailable, "telegram file download failed")
	}
	if resp.StatusCode >= http.StatusBadRequest {
		resp.Body.Close()
		return nil, c.Errorf(c.CodeFromHTTP(resp.StatusCode), "telegram file HTTP %d", resp.StatusCode)
	}
	return resp.Body, nil
}

func (t *telegramIM) Edit(ctx context.Context, ref c.IMMessageRef, text string) error {
	return t.editText(ctx, ref, text, nil)
}

func (t *telegramIM) editText(ctx context.Context, ref c.IMMessageRef, text string, entities []tgMessageEntity) error {
	msgID, err := strconv.ParseInt(ref.MessageID, 10, 64)
	if err != nil {
		return c.Errorf(c.CodeInvalidArgument, "invalid telegram message id")
	}
	payload := struct {
		ChatID    string            `json:"chat_id"`
		MessageID int64             `json:"message_id"`
		Text      string            `json:"text"`
		Entities  []tgMessageEntity `json:"entities,omitempty"`
	}{
		ChatID:    roomID(ref.Chat.ChatID),
		MessageID: msgID,
		Text:      text,
		Entities:  entities,
	}
	err = t.call(ctx, "editMessageText", payload, nil)
	if err != nil && strings.Contains(strings.ToLower(err.Error()), "message is not modified") {
		return nil
	}
	return err
}

func (t *telegramIM) AskConfirm(ctx context.Context, p c.ConfirmPrompt) (c.IMMessageRef, error) {
	payload := struct {
		Thread      int64                  `json:"message_thread_id,omitempty"`
		ChatID      string                 `json:"chat_id"`
		Text        string                 `json:"text"`
		ReplyMarkup tgInlineKeyboardMarkup `json:"reply_markup"`
	}{
		ChatID: roomID(p.Chat.ChatID), Thread: tgTopic(p.Chat.ChatID),
		Text: p.Text,
		ReplyMarkup: tgInlineKeyboardMarkup{
			InlineKeyboard: [][]tgInlineKeyboardButton{{
				{Text: "Approve", CallbackData: "approve:" + string(p.Confirm)},
				{Text: "Deny", CallbackData: "deny:" + string(p.Confirm)},
			}},
		},
	}
	var msg tgMessage
	if err := t.call(ctx, "sendMessage", payload, &msg); err != nil {
		return c.IMMessageRef{}, err
	}
	return c.IMMessageRef{
		Chat:      p.Chat,
		MessageID: strconv.FormatInt(msg.MessageID, 10),
	}, nil
}

func (t *telegramIM) SendDocument(ctx context.Context, chat c.IMChat, filename string, data []byte, caption string) (c.IMMessageRef, error) {
	if t.token == "" {
		return c.IMMessageRef{}, c.Errorf(c.CodeInvalidArgument, "telegram bot token required")
	}
	if filename == "" {
		filename = "mesh.key"
	}
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	if err := mw.WriteField("chat_id", roomID(chat.ChatID)); err != nil {
		return c.IMMessageRef{}, c.Errorf(c.CodeInternal, "encode telegram chat_id")
	}
	if thread := topicID(chat.ChatID); thread != "" {
		if err := mw.WriteField("message_thread_id", thread); err != nil {
			return c.IMMessageRef{}, err
		}
	}
	if caption != "" {
		if err := mw.WriteField("caption", caption); err != nil {
			return c.IMMessageRef{}, c.Errorf(c.CodeInternal, "encode telegram caption")
		}
	}
	part, err := mw.CreateFormFile("document", filename)
	if err != nil {
		return c.IMMessageRef{}, c.Errorf(c.CodeInternal, "create telegram document part")
	}
	if _, err := part.Write(data); err != nil {
		return c.IMMessageRef{}, c.Errorf(c.CodeInternal, "write telegram document")
	}
	if err := mw.Close(); err != nil {
		return c.IMMessageRef{}, c.Errorf(c.CodeInternal, "close telegram multipart")
	}

	url := fmt.Sprintf("%s/bot%s/sendDocument", t.baseURL, t.token)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, &body)
	if err != nil {
		return c.IMMessageRef{}, c.Errorf(c.CodeInvalidArgument, "build telegram sendDocument request")
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())

	resp, err := t.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return c.IMMessageRef{}, c.Errorf(c.CodeCancelled, "telegram sendDocument cancelled")
		}
		return c.IMMessageRef{}, c.Errorf(c.CodeUnavailable, "telegram sendDocument request failed")
	}
	defer resp.Body.Close()

	rawResp, err := io.ReadAll(io.LimitReader(resp.Body, telegramMaxRespBytes))
	if err != nil {
		return c.IMMessageRef{}, c.Errorf(c.CodeUnavailable, "read telegram sendDocument response")
	}
	var env tgEnvelope
	if err := json.Unmarshal(rawResp, &env); err != nil {
		if resp.StatusCode >= 400 {
			return c.IMMessageRef{}, mapTelegramError("sendDocument", resp.StatusCode, 0, "")
		}
		return c.IMMessageRef{}, c.Errorf(c.CodeInternal, "decode telegram sendDocument response")
	}
	if !env.OK {
		return c.IMMessageRef{}, mapTelegramError("sendDocument", resp.StatusCode, env.ErrorCode, env.Description)
	}
	var msg tgMessage
	if len(env.Result) > 0 {
		if err := json.Unmarshal(env.Result, &msg); err != nil {
			return c.IMMessageRef{}, c.Errorf(c.CodeInternal, "decode telegram sendDocument result")
		}
	}
	return c.IMMessageRef{
		Chat:      chat,
		MessageID: strconv.FormatInt(msg.MessageID, 10),
	}, nil
}

// sendSticker posts one sticker by file_id. Telegram needs a real file_id
// (uploaded or from a pack); the gateway supplies those via config.
func (t *telegramIM) sendSticker(ctx context.Context, chat c.IMChat, fileID string) error {
	payload := struct {
		ChatID  string `json:"chat_id"`
		Sticker string `json:"sticker"`
	}{
		ChatID:  roomID(chat.ChatID),
		Sticker: fileID,
	}
	return t.call(ctx, "sendSticker", payload, nil)
}

func (t *telegramIM) getUpdates(ctx context.Context, offset int64, timeoutSec int) ([]tgUpdate, error) {
	payload := struct {
		Offset         int64    `json:"offset,omitempty"`
		Timeout        int      `json:"timeout"`
		AllowedUpdates []string `json:"allowed_updates"`
	}{
		Offset:         offset,
		Timeout:        timeoutSec,
		AllowedUpdates: []string{"message", "edited_message", "callback_query"},
	}
	var updates []tgUpdate
	if err := t.call(ctx, "getUpdates", payload, &updates); err != nil {
		return nil, err
	}
	return updates, nil
}

func (t *telegramIM) answerCallbackQuery(ctx context.Context, callbackID string) error {
	if callbackID == "" {
		return nil
	}
	payload := struct {
		CallbackQueryID string `json:"callback_query_id"`
	}{CallbackQueryID: callbackID}
	return t.call(ctx, "answerCallbackQuery", payload, nil)
}

func (t *telegramIM) call(ctx context.Context, method string, reqBody, out any) error {
	if t.token == "" {
		return c.Errorf(c.CodeInvalidArgument, "telegram bot token required")
	}
	rawBody, err := json.Marshal(reqBody)
	if err != nil {
		return c.Errorf(c.CodeInvalidArgument, "marshal telegram %s request: %v", method, err)
	}
	url := fmt.Sprintf("%s/bot%s/%s", t.baseURL, t.token, method)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(rawBody))
	if err != nil {
		return c.Errorf(c.CodeInvalidArgument, "build telegram %s request", method)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := t.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return c.Errorf(c.CodeCancelled, "telegram %s cancelled", method)
		}
		return c.Errorf(c.CodeUnavailable, "telegram %s request failed", method)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, telegramMaxRespBytes))
	if err != nil {
		return c.Errorf(c.CodeUnavailable, "read telegram %s response", method)
	}

	var env tgEnvelope
	if err := json.Unmarshal(body, &env); err != nil {
		if resp.StatusCode >= 400 {
			return mapTelegramError(method, resp.StatusCode, 0, "")
		}
		return c.Errorf(c.CodeInternal, "decode telegram %s response", method)
	}
	if !env.OK {
		return mapTelegramError(method, resp.StatusCode, env.ErrorCode, env.Description)
	}
	if out != nil && len(env.Result) > 0 {
		if err := json.Unmarshal(env.Result, out); err != nil {
			return c.Errorf(c.CodeInternal, "decode telegram %s result", method)
		}
	}
	return nil
}

func mapTelegramError(method string, httpStatus, tgCode int, desc string) *c.Error {
	status := tgCode
	if status == 0 {
		status = httpStatus
	}
	if desc == "" {
		desc = fmt.Sprintf("status %d", status)
	}
	switch {
	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		return c.Errorf(c.CodeUnauthenticated, "telegram %s: %s", method, desc)
	case status == http.StatusTooManyRequests || status >= 500:
		return c.Errorf(c.CodeUnavailable, "telegram %s: %s", method, desc)
	case status >= 400:
		return c.Errorf(c.CodeInvalidArgument, "telegram %s: %s", method, desc)
	default:
		return c.Errorf(c.CodeInternal, "telegram %s: %s", method, desc)
	}
}
