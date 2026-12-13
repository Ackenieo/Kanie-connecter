package imgw

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

func adapterForChat(im c.IM, chat c.IMChat) c.IM {
	if m, ok := im.(*MultiIM); ok {
		a, _ := m.adapterFor(chat.Platform)
		return a
	}
	if a, ok := im.(PlatformAdapter); ok && a.Platform() != chat.Platform {
		return nil
	}
	return im
}

func (m *MultiIM) OpenDocument(ctx context.Context, chat c.IMChat, id string) (io.ReadCloser, error) {
	return openDocument(ctx, adapterForChat(m, chat), id)
}

func openDocument(ctx context.Context, im c.IM, id string) (io.ReadCloser, error) {
	d, ok := im.(c.IMDocumentDownloader)
	if !ok || id == "" {
		return nil, c.Errorf(c.CodeInvalidArgument, "document download unsupported")
	}
	return d.DownloadDocument(ctx, id)
}

func (m *MultiIM) SendDocument(ctx context.Context, chat c.IMChat, name string, data []byte, caption string) (c.IMMessageRef, error) {
	s, ok := adapterForChat(m, chat).(c.IMDocumentSender)
	if !ok {
		return c.IMMessageRef{}, c.Errorf(c.CodeInvalidArgument, "document upload unsupported")
	}
	if int64(len(data)) > c.MaxTelegramDocumentBytes {
		return c.IMMessageRef{}, c.Errorf(c.CodeInvalidArgument, "document too large")
	}
	return s.SendDocument(ctx, chat, name, data, caption)
}

// Fail on overflow instead of staging a truncated file if metadata understates size.
type documentReader struct {
	r    io.Reader
	left int64
}

func (d *documentReader) Read(p []byte) (int, error) {
	if int64(len(p)) > d.left+1 {
		p = p[:d.left+1]
	}
	n, err := d.r.Read(p)
	if int64(n) > d.left {
		return 0, c.Errorf(c.CodeInvalidArgument, "document too large")
	}
	d.left -= int64(n)
	return n, err
}

func mediaRequest(ctx context.Context, client *http.Client, method, endpoint, token, contentType string, body io.Reader) (io.ReadCloser, error) {
	req, err := http.NewRequestWithContext(ctx, method, endpoint, body)
	if err != nil {
		return nil, c.Errorf(c.CodeInvalidArgument, "invalid media request")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	cl := *client
	cl.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := cl.Do(req)
	if err != nil {
		return nil, c.Errorf(c.CodeUnavailable, "media request failed")
	}
	if resp.StatusCode/100 != 2 || resp.ContentLength > c.MaxTelegramDocumentBytes {
		resp.Body.Close()
		return nil, c.Errorf(c.CodeUnavailable, "media rejected (HTTP %d)", resp.StatusCode)
	}
	return resp.Body, nil
}

func mediaParts(id string) (string, string, error) {
	a, b, ok := strings.Cut(id, "/")
	if !ok || a == "" || b == "" || a == "." || b == "." || a == ".." || b == ".." || strings.ContainsAny(a+b, "/\\?#%") {
		return "", "", c.Errorf(c.CodeInvalidArgument, "invalid media identifier")
	}
	return url.PathEscape(a), url.PathEscape(b), nil
}

func (m *matrixIM) DownloadDocument(ctx context.Context, id string) (io.ReadCloser, error) {
	if !strings.HasPrefix(id, "mxc://") {
		return nil, c.Errorf(c.CodeInvalidArgument, "expected mxc URI")
	}
	server, media, err := mediaParts(strings.TrimPrefix(id, "mxc://"))
	if err != nil {
		return nil, err
	}
	return mediaRequest(ctx, m.client, "GET", m.homeserver+"/_matrix/client/v1/media/download/"+server+"/"+media, m.token, "", nil)
}

func (m *matrixIM) SendDocument(ctx context.Context, chat c.IMChat, name string, data []byte, caption string) (c.IMMessageRef, error) {
	var ref c.IMMessageRef
	r, err := mediaRequest(ctx, m.client, "POST", m.homeserver+"/_matrix/media/v3/upload?filename="+url.QueryEscape(name), m.token, "application/octet-stream", bytes.NewReader(data))
	if err != nil {
		return ref, err
	}
	defer r.Close()
	var res struct {
		URI string `json:"content_uri"`
	}
	if json.NewDecoder(io.LimitReader(r, 65536)).Decode(&res) != nil || !strings.HasPrefix(res.URI, "mxc://") {
		return ref, c.Errorf(c.CodeUnavailable, "matrix media upload failed")
	}
	if caption == "" {
		caption = name
	}
	id, err := m.sendContent(ctx, chat.ChatID, map[string]any{"msgtype": "m.file", "body": caption, "filename": name, "url": res.URI, "info": map[string]any{"size": len(data), "mimetype": "application/octet-stream"}})
	return c.IMMessageRef{Chat: chat, MessageID: id}, err
}

func (f *feishuIM) DownloadDocument(ctx context.Context, id string) (io.ReadCloser, error) {
	msg, key, err := mediaParts(id)
	if err != nil {
		return nil, err
	}
	token, err := f.tenantToken(ctx)
	if err != nil {
		return nil, err
	}
	return mediaRequest(ctx, f.client, "GET", f.baseURL+"/open-apis/im/v1/messages/"+msg+"/resources/"+key+"?type=file", token, "", nil)
}

func (f *feishuIM) SendDocument(ctx context.Context, chat c.IMChat, name string, data []byte, caption string) (c.IMMessageRef, error) {
	var ref c.IMMessageRef
	token, err := f.tenantToken(ctx)
	if err != nil {
		return ref, err
	}
	var buf bytes.Buffer
	w := multipart.NewWriter(&buf)
	if err = w.WriteField("file_type", "stream"); err != nil {
		return ref, err
	}
	if err = w.WriteField("file_name", name); err != nil {
		return ref, err
	}
	part, err := w.CreateFormFile("file", name)
	if err != nil {
		return ref, err
	}
	if _, err = part.Write(data); err != nil {
		return ref, err
	}
	if err = w.Close(); err != nil {
		return ref, err
	}
	r, err := mediaRequest(ctx, f.client, "POST", f.baseURL+"/open-apis/im/v1/files", token, w.FormDataContentType(), &buf)
	if err != nil {
		return ref, err
	}
	defer r.Close()
	var res struct {
		Code int
		Data struct {
			Key string `json:"file_key"`
		}
	}
	if json.NewDecoder(io.LimitReader(r, 65536)).Decode(&res) != nil || res.Code != 0 || res.Data.Key == "" {
		return ref, c.Errorf(c.CodeUnavailable, "feishu upload failed")
	}
	id, err := f.sendMessage(ctx, map[string]string{"receive_id": chat.ChatID, "msg_type": "file", "content": feishuJSON(map[string]string{"file_key": res.Data.Key})})
	return c.IMMessageRef{Chat: chat, MessageID: id}, err
}

// OneBot extensions differ. Never open paths or fetch arbitrary URLs returned by a bridge.
func (o *oneBotIM) DownloadDocument(ctx context.Context, id string) (io.ReadCloser, error) {
	status, raw, err := httpJSON(ctx, o.client, "POST", o.apiBase+"/get_file", o.headers(), map[string]string{"file_id": id, "file": id})
	if err != nil {
		return nil, err
	}
	var res struct {
		Status  string
		Retcode int
		Data    struct{ Base64 string }
	}
	if status/100 != 2 || json.Unmarshal(raw, &res) != nil || res.Status != "ok" || res.Retcode != 0 || res.Data.Base64 == "" {
		return nil, c.Errorf(c.CodeUnavailable, "OneBot bridge does not provide inline file data")
	}
	return io.NopCloser(base64.NewDecoder(base64.StdEncoding, strings.NewReader(res.Data.Base64))), nil
}

func (o *oneBotIM) SendDocument(ctx context.Context, chat c.IMChat, name string, data []byte, caption string) (c.IMMessageRef, error) {
	kind, id, err := oneBotTarget(chat.ChatID)
	if err != nil {
		return c.IMMessageRef{}, err
	}
	field := "user_id"
	if kind == "group" {
		field = "group_id"
	}
	status, raw, err := httpJSON(ctx, o.client, "POST", o.apiBase+"/upload_"+kind+"_file", o.headers(), map[string]any{field: id, "name": name, "file": "base64://" + base64.StdEncoding.EncodeToString(data)})
	if err != nil {
		return c.IMMessageRef{}, err
	}
	var res struct {
		Status  string
		Retcode int
	}
	if status/100 != 2 || json.Unmarshal(raw, &res) != nil || res.Status != "ok" || res.Retcode != 0 {
		return c.IMMessageRef{}, c.Errorf(c.CodeUnavailable, "OneBot bridge does not support file upload")
	}
	return c.IMMessageRef{Chat: chat}, nil
}

type privateFeishuChat struct{}

func privateKeyChat(ctx context.Context, im c.IM, chat c.IMChat) bool {
	switch chat.Platform {
	case "telegram":
		id, err := strconv.ParseInt(chat.ChatID, 10, 64)
		return err == nil && id > 0
	case "feishu":
		verified, ok := ctx.Value(privateFeishuChat{}).(c.IMChat)
		return ok && verified == chat
	case "onebot":
		o, ok := adapterForChat(im, chat).(*oneBotIM)
		kind, _, err := oneBotTarget(chat.ChatID)
		return ok && o.secret != "" && o.token != "" && err == nil && kind == "private"
	}
	return false
}
