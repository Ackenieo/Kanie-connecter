package imgw

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

const (
	matrixSyncTimeoutMS = 30000
	matrixRetryBackoff  = time.Second
	matrixTimelineLimit = 30
)

// matrixIM is a stdlib Matrix Client-Server adapter using /sync long polling.
// Encrypted rooms (m.room.encrypted) are ignored: Olm/Megolm device crypto is
// deliberately out of scope for the 2C2G cloud process.
type matrixIM struct {
	homeserver string
	token      string
	userID     string
	client     *http.Client
}

var (
	_ c.IM            = (*matrixIM)(nil)
	_ PlatformAdapter = (*matrixIM)(nil)
)

// NewMatrix constructs a Matrix adapter; userID may be empty and is then
// resolved through /account/whoami before the sync loop starts.
func NewMatrix(homeserver, accessToken, userID string, client *http.Client) PlatformAdapter {
	if client == nil {
		client = &http.Client{Timeout: 60 * time.Second}
	}
	return &matrixIM{
		homeserver: strings.TrimRight(strings.TrimSpace(homeserver), "/"),
		token:      strings.TrimSpace(accessToken),
		userID:     strings.TrimSpace(userID),
		client:     client,
	}
}

// Platform names the adapter for MultiIM routing.
func (m *matrixIM) Platform() string { return "matrix" }

type matrixSyncResp struct {
	NextBatch string `json:"next_batch"`
	Rooms     struct {
		Join map[string]matrixJoinedRoom `json:"join"`
	} `json:"rooms"`
}

type matrixJoinedRoom struct {
	Timeline struct {
		Events []matrixEvent `json:"events"`
	} `json:"timeline"`
}

type matrixEvent struct {
	Type           string          `json:"type"`
	EventID        string          `json:"event_id"`
	Sender         string          `json:"sender"`
	OriginServerTS int64           `json:"origin_server_ts"`
	Content        json.RawMessage `json:"content"`
}

type matrixContent struct {
	URL      string `json:"url"`
	MsgType  string `json:"msgtype"`
	Body     string `json:"body"`
	FileName string `json:"filename,omitempty"`
	Info     *struct {
		MimeType string `json:"mimetype,omitempty"`
		Size     int64  `json:"size,omitempty"`
		Width    int    `json:"w,omitempty"`
		Height   int    `json:"h,omitempty"`
	} `json:"info,omitempty"`
	RelatesTo *struct {
		RelType string `json:"rel_type"`
		EventID string `json:"event_id"`
	} `json:"m.relates_to,omitempty"`
}

func (m *matrixIM) Run(ctx context.Context, handle func(context.Context, c.IMInbound)) error {
	if m.homeserver == "" {
		return c.Errorf(c.CodeInvalidArgument, "matrix homeserver required")
	}
	if m.token == "" {
		return c.Errorf(c.CodeInvalidArgument, "matrix access token required")
	}
	if m.userID == "" {
		userID, err := m.whoami(ctx)
		if err != nil {
			return err
		}
		m.userID = userID
	}

	// Skip history: the first sync only captures the resume token.
	initial, err := m.sync(ctx, "", 0)
	if err != nil {
		return err
	}
	since := initial.NextBatch

	for {
		if ctx.Err() != nil {
			return nil
		}
		resp, err := m.sync(ctx, since, matrixSyncTimeoutMS)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if !sleepCtx(ctx, matrixRetryBackoff) {
				return nil
			}
			continue
		}
		if resp.NextBatch != "" {
			since = resp.NextBatch
		}
		rooms := make([]string, 0, len(resp.Rooms.Join))
		for roomID := range resp.Rooms.Join {
			rooms = append(rooms, roomID)
		}
		sort.Strings(rooms)
		for _, roomID := range rooms {
			for _, event := range resp.Rooms.Join[roomID].Timeline.Events {
				if event.Sender == "" || event.Sender == m.userID {
					continue
				}
				inbound, ok := matrixEventToMessage(roomID, event).Inbound()
				if !ok || handle == nil {
					continue
				}
				handle(ctx, inbound)
			}
		}
	}
}

// matrixEventToMessage normalizes one timeline event. Edits are not replayed
// (that would run a task twice) and encrypted events are dropped.
func matrixEventToMessage(roomID string, event matrixEvent) Message {
	if event.Type != "m.room.message" {
		return Message{}
	}
	var content matrixContent
	if len(event.Content) > 0 && json.Unmarshal(event.Content, &content) != nil {
		return Message{}
	}
	if content.RelatesTo != nil && content.RelatesTo.RelType == "m.replace" {
		return Message{}
	}
	m := Message{
		ID:   c.MessageID(event.EventID),
		From: c.IMIdentity{Platform: "matrix", UserID: event.Sender},
		Chat: c.IMChat{Platform: "matrix", ChatID: roomID},
		At:   matrixTime(event.OriginServerTS),
	}
	if content.RelatesTo != nil && content.RelatesTo.RelType == "m.thread" {
		m.Thread = content.RelatesTo.EventID
	}
	switch content.MsgType {
	case "m.text":
		m.Text = content.Body
		m.Kind = MessageText
	case "m.notice":
		m.Kind = MessageSystem
	case "m.image", "m.file", "m.audio", "m.video":
		m.Kind = MessageMedia
		m.Attachments = []Attachment{matrixAttachment(content)}
	default:
		return Message{}
	}
	return m
}

func matrixAttachment(content matrixContent) Attachment {
	kind := strings.TrimPrefix(content.MsgType, "m.")
	switch kind {
	case "image":
		kind = "photo"
	case "file":
		kind = "document"
	}
	attachment := Attachment{
		Kind:     kind,
		FileName: content.Body, FileID: content.URL,
	}
	if content.FileName != "" {
		attachment.FileName = content.FileName
	}
	if content.Info != nil {
		attachment.MIME = content.Info.MimeType
		attachment.Size = content.Info.Size
		attachment.Width = content.Info.Width
		attachment.Height = content.Info.Height
	}
	return attachment
}

func matrixTime(ms int64) time.Time {
	if ms == 0 {
		return time.Time{}
	}
	return time.UnixMilli(ms).UTC()
}

func (m *matrixIM) Send(ctx context.Context, chat c.IMChat, text string) (c.IMMessageRef, error) {
	eventID, err := m.sendContent(ctx, chat.ChatID, map[string]any{"msgtype": "m.text", "body": text})
	if err != nil {
		return c.IMMessageRef{}, err
	}
	return c.IMMessageRef{Chat: chat, MessageID: eventID}, nil
}

func (m *matrixIM) Edit(ctx context.Context, ref c.IMMessageRef, text string) error {
	if strings.TrimSpace(ref.MessageID) == "" {
		return c.Errorf(c.CodeInvalidArgument, "matrix event id required")
	}
	_, err := m.sendContent(ctx, ref.Chat.ChatID, map[string]any{
		"msgtype":       "m.text",
		"body":          "* " + text,
		"m.new_content": map[string]any{"msgtype": "m.text", "body": text},
		"m.relates_to":  map[string]any{"rel_type": "m.replace", "event_id": ref.MessageID},
	})
	return err
}

// AskConfirm degrades to text: Matrix has no portable inline-button markup, so
// the user answers with /approve or /deny.
func (m *matrixIM) AskConfirm(ctx context.Context, p c.ConfirmPrompt) (c.IMMessageRef, error) {
	return m.Send(ctx, p.Chat, plainConfirmText(p))
}

func (m *matrixIM) sendContent(ctx context.Context, address string, content map[string]any) (string, error) {
	room := roomID(address)
	if thread := topicID(address); thread != "" && content["m.relates_to"] == nil {
		content["m.relates_to"] = map[string]any{"rel_type": "m.thread", "event_id": thread, "is_falling_back": true, "m.in_reply_to": map[string]string{"event_id": thread}}
	}
	if strings.TrimSpace(room) == "" {
		return "", c.Errorf(c.CodeInvalidArgument, "matrix room id required")
	}
	endpoint := fmt.Sprintf("%s/_matrix/client/v3/rooms/%s/send/m.room.message/%s",
		m.homeserver, url.PathEscape(room), matrixTxnID())
	status, body, err := httpJSON(ctx, m.client, http.MethodPut, endpoint, m.headers(), content)
	if err != nil {
		return "", err
	}
	if status >= 400 {
		return "", matrixError("send", status, body)
	}
	var out struct {
		EventID string `json:"event_id"`
	}
	if err := json.Unmarshal(body, &out); err != nil || out.EventID == "" {
		return "", c.Errorf(c.CodeInternal, "decode matrix send response")
	}
	return out.EventID, nil
}

func (m *matrixIM) sync(ctx context.Context, since string, timeoutMS int) (matrixSyncResp, error) {
	endpoint, err := url.Parse(m.homeserver + "/_matrix/client/v3/sync")
	if err != nil {
		return matrixSyncResp{}, c.Errorf(c.CodeInvalidArgument, "matrix sync url")
	}
	query := endpoint.Query()
	query.Set("timeout", strconv.Itoa(timeoutMS))
	query.Set("filter", fmt.Sprintf(`{"room":{"timeline":{"limit":%d}}}`, matrixTimelineLimit))
	if since != "" {
		query.Set("since", since)
	}
	endpoint.RawQuery = query.Encode()

	status, body, err := httpJSON(ctx, m.client, http.MethodGet, endpoint.String(), m.headers(), nil)
	if err != nil {
		return matrixSyncResp{}, err
	}
	if status >= 400 {
		return matrixSyncResp{}, matrixError("sync", status, body)
	}
	var out matrixSyncResp
	if err := json.Unmarshal(body, &out); err != nil {
		return matrixSyncResp{}, c.Errorf(c.CodeInternal, "decode matrix sync response")
	}
	return out, nil
}

func (m *matrixIM) whoami(ctx context.Context) (string, error) {
	endpoint := m.homeserver + "/_matrix/client/v3/account/whoami"
	status, body, err := httpJSON(ctx, m.client, http.MethodGet, endpoint, m.headers(), nil)
	if err != nil {
		return "", err
	}
	if status >= 400 {
		return "", matrixError("whoami", status, body)
	}
	var out struct {
		UserID string `json:"user_id"`
	}
	if err := json.Unmarshal(body, &out); err != nil || out.UserID == "" {
		return "", c.Errorf(c.CodeInternal, "decode matrix whoami response")
	}
	return out.UserID, nil
}

func (m *matrixIM) headers() map[string]string {
	return map[string]string{"Authorization": "Bearer " + m.token}
}

func matrixTxnID() string {
	return strconv.FormatInt(time.Now().UnixNano(), 36)
}

func matrixError(op string, status int, body []byte) *c.Error {
	var payload struct {
		ErrCode string `json:"errcode"`
		Error   string `json:"error"`
	}
	_ = json.Unmarshal(body, &payload)
	detail := payload.ErrCode
	if payload.Error != "" {
		detail = strings.TrimSpace(detail + ": " + payload.Error)
	}
	if detail == "" {
		detail = fmt.Sprintf("status %d", status)
	}
	switch {
	case status == http.StatusUnauthorized:
		return c.Errorf(c.CodeUnauthenticated, "matrix %s: %s", op, detail)
	case status == http.StatusForbidden:
		return c.Errorf(c.CodeDenied, "matrix %s: %s", op, detail)
	case status == http.StatusNotFound:
		return c.Errorf(c.CodeNotFound, "matrix %s: %s", op, detail)
	case status == http.StatusTooManyRequests || status >= 500:
		return c.Errorf(c.CodeUnavailable, "matrix %s: %s", op, detail)
	default:
		return c.Errorf(c.CodeInvalidArgument, "matrix %s: %s", op, detail)
	}
}
