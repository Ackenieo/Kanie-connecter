package imgw

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	c "github.com/Ackenieo/ssrconnecter/contracts"
	"github.com/Ackenieo/ssrconnecter/contracts/fakes"
)

func TestPlatformDocumentRefs(t *testing.T) {
	tg, _ := parseMessageInbound(&tgMessage{From: &tgUser{ID: 2}, Chat: tgChat{ID: 2}, Document: &tgFileMedia{FileID: "abc", FileName: "note"}})
	mx, _ := matrixEventToMessage("r", matrixEvent{Sender: "u", Type: "m.room.message", Content: json.RawMessage(`{"msgtype":"m.file","url":"mxc://example.org/xyz","body":"note"}`)}).Inbound()
	fs, _ := feishuMessageToInbound(json.RawMessage(`{"sender":{"sender_id":{"open_id":"u"}},"message":{"message_id":"msg","chat_id":"chat","message_type":"file","content":"{\"file_key\":\"abc\",\"file_name\":\"note\"}"}}`))
	qq, _ := oneBotEventToMessage(oneBotEvent{PostType: "message", MessageType: "private", UserID: 2, Message: json.RawMessage(`[{"type":"file","data":{"file_id":"a","file":"note"}}]`)}).Inbound()
	for _, in := range []c.IMInbound{tg, mx, fs, qq} {
		if in.Document == nil || in.Document.FileID == "" || in.Document.FileName != "note" {
			t.Errorf("missing document: %+v", in)
		}
	}
	text, _ := oneBotContent(oneBotEvent{Message: json.RawMessage(`[{"type":"text","data":{"text":"/chat hi"}}]`)})
	if text != "/chat hi" {
		t.Fatal(text)
	}
}

func TestDocumentRouting(t *testing.T) {
	ctx := context.Background()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/_matrix/client/v1/media/download/example.org/xyz", "/open-apis/im/v1/messages/msg/resources/abc":
			io.WriteString(w, "data")
		case "/open-apis/auth/v3/tenant_access_token/internal":
			io.WriteString(w, `{"code":0,"tenant_access_token":"test","expire":3600}`)
		case "/open-apis/im/v1/files":
			io.WriteString(w, `{"code":0,"data":{"file_key":"k"}}`)
		case "/open-apis/im/v1/messages":
			io.WriteString(w, `{"code":0,"data":{"message_id":"m"}}`)
		case "/_matrix/media/v3/upload":
			io.WriteString(w, `{"content_uri":"mxc://example.org/xyz"}`)
		case "/get_file":
			io.WriteString(w, `{"status":"ok","retcode":0,"data":{"base64":"ZGF0YQ=="}}`)
		case "/upload_private_file":
			io.WriteString(w, `{"status":"ok","retcode":0}`)
		default:
			if strings.HasPrefix(r.URL.Path, "/_matrix/client/v3/rooms/") {
				io.WriteString(w, `{"event_id":"e"}`)
				return
			}
			t.Error(r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer srv.Close()
	m := NewMultiIM(NewMatrix(srv.URL, "tok", "id", srv.Client()), NewFeishu("id", "s", "", "", srv.URL, srv.Client()), NewOneBot(srv.URL, "", "", srv.Client()))
	for p, id := range map[string]string{"matrix": "mxc://example.org/xyz", "feishu": "msg/abc", "onebot": "file"} {
		chat := c.IMChat{Platform: p, ChatID: "private:2"}
		rc, err := m.OpenDocument(ctx, chat, id)
		if err != nil {
			t.Fatal(p, err)
		}
		data, err := io.ReadAll(rc)
		rc.Close()
		if string(data) != "data" || err != nil {
			t.Fatal(p, err)
		}
		if _, err = m.SendDocument(ctx, chat, "a.txt", data, ""); err != nil {
			t.Fatal(p, err)
		}
	}
	if _, err := m.OpenDocument(ctx, c.IMChat{Platform: "matrix"}, "https://example.org/private"); err == nil {
		t.Fatal("not mxc")
	}
}

func TestTaskOriginRestart(t *testing.T) {
	dir := t.TempDir()
	cfg := Config{RouteDir: dir}
	g := NewGateway(cfg, Deps{IM: fakes.NewIM()})
	uid := c.NewUserID()
	a, b := c.NewTaskID(), c.NewTaskID()
	for id, p := range map[c.TaskID]string{a: "matrix", b: "onebot"} {
		ref := c.IMMessageRef{Chat: c.IMChat{Platform: p, ChatID: "same"}, MessageID: "42"}
		g.trackTaskProgress(id, ref, "hello")
	}
	restored := NewGateway(cfg, Deps{IM: fakes.NewIM()})
	restored.rememberChat(uid, c.IMChat{Platform: "telegram", ChatID: "other"})
	for id, p := range map[c.TaskID]string{a: "matrix", b: "onebot"} {
		chat, ok := restored.taskChat(c.Task{ID: id, CreatedBy: uid})
		if !ok || chat.Platform != p {
			t.Fatal(id, chat)
		}
	}
}

func TestNoBootKeyToGroup(t *testing.T) {
	im := fakes.NewIM()
	g := NewGateway(Config{}, Deps{IM: im})
	for _, chat := range []c.IMChat{{Platform: "telegram", ChatID: "-200"}, {Platform: "onebot", ChatID: "group:3"}, {Platform: "matrix", ChatID: "!abc"}, {Platform: "feishu", ChatID: "oc_unverified"}} {
		if err := g.sendBootKeyToChat(context.Background(), chat, "k", "secret"); err == nil {
			t.Error(chat)
		}
	}
	if len(im.Messages()) != 0 {
		t.Fatal("key sent")
	}
}

func TestResultAdapters(t *testing.T) {
	ctx := context.Background()
	edited := make(chan string, 4)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "tenant_access_token") {
			io.WriteString(w, `{"code":0,"tenant_access_token":"test","expire":3600}`)
			return
		}
		raw, _ := io.ReadAll(r.Body)
		edited <- string(raw)
		io.WriteString(w, `{"code":0,"event_id":"evt"}`)
	}))
	defer srv.Close()
	m := NewMultiIM(NewMatrix(srv.URL, "t", "u", srv.Client()), NewFeishu("id", "s", "", "", srv.URL, srv.Client()), NewOneBot(srv.URL, "", "", srv.Client()))
	g := NewGateway(Config{}, Deps{IM: m})
	msg := g.taskProgressMessage(c.Task{State: c.TaskSucceeded, ReplyFormat: c.ReplyTelegramCard, Result: &c.TaskResult{Summary: "summary", TelegramCard: &c.TelegramCard{Title: "Title", Details: "details"}}})
	for _, p := range []string{"feishu", "matrix"} {
		chat := c.IMChat{Platform: p, ChatID: "room"}
		if !m.Capabilities(p).Cards {
			t.Error("missing card capability", p)
		}
		if err := g.editProgress(ctx, c.NewTaskID(), c.IMMessageRef{Chat: chat, MessageID: "m"}, msg); err != nil {
			t.Fatal(err)
		}
		body := <-edited
		if !strings.Contains(body, "Title") || !strings.Contains(body, "details") {
			t.Fatal(body)
		}
	}
	if m.Capabilities("onebot").EditMessage || m.Capabilities("unknown").FileDownload {
		t.Fatal("incorrect capabilities")
	}
}

func TestRichRendersOnAllPlatforms(t *testing.T) {
	ctx := context.Background()
	edited := make(chan string, 4)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "tenant_access_token") {
			io.WriteString(w, `{"code":0,"tenant_access_token":"test","expire":3600}`)
			return
		}
		raw, _ := io.ReadAll(r.Body)
		edited <- string(raw)
		io.WriteString(w, `{"code":0,"event_id":"evt"}`)
	}))
	defer srv.Close()
	m := NewMultiIM(NewMatrix(srv.URL, "t", "u", srv.Client()), NewFeishu("id", "s", "", "", srv.URL, srv.Client()))
	g := NewGateway(Config{}, Deps{IM: m})
	msg := g.taskProgressMessage(c.Task{
		State: c.TaskSucceeded, ReplyFormat: c.ReplyRich,
		Result: &c.TaskResult{Summary: "summary", Rich: &c.RichMessage{
			Title:  "构建完成",
			Tone:   c.ToneSuccess,
			Blocks: []c.RichBlock{{Kind: c.RichBlockFields, Items: []c.RichListItem{{Label: "状态", Value: "通过"}}}},
		}},
	})
	if msg.rich == nil {
		t.Fatal("rich message missing from progress payload")
	}
	for _, platform := range []string{"feishu", "matrix"} {
		chat := c.IMChat{Platform: platform, ChatID: "room"}
		if !m.Capabilities(platform).Rich {
			t.Error("missing rich capability", platform)
		}
		if err := g.editProgress(ctx, c.NewTaskID(), c.IMMessageRef{Chat: chat, MessageID: "m"}, msg); err != nil {
			t.Fatal(err)
		}
		body := <-edited
		if !strings.Contains(body, "构建完成") || !strings.Contains(body, "状态: 通过") {
			t.Fatalf("%s rich body = %s", platform, body)
		}
	}
}

func TestMultiSessionIsolation(t *testing.T) {
	ctx := context.Background()
	dir := fakes.NewDirectory()
	user, err := dir.CreateUser(ctx, "a", c.RoleMember)
	if err != nil {
		t.Fatal(err)
	}
	who := c.IMIdentity{Platform: "matrix", UserID: "a"}
	code, _ := dir.CreateBindCode(ctx, user.ID)
	if _, err = dir.BindIM(ctx, code, who); err != nil {
		t.Fatal(err)
	}
	chat := c.IMChat{Platform: "matrix", ChatID: "1"}
	calls := 0
	g := NewGateway(Config{}, Deps{IM: fakes.NewIM(), Dir: dir, OnXferDeliver: func(context.Context, c.User, c.TransferID, string, string, string) error { calls++; return nil }})
	g.stagedXfer[stageKey{user.ID, chat, who}] = stagedXferEntry{xferID: c.NewTransferID()}
	in := c.IMInbound{From: who, Chat: c.IMChat{Platform: "matrix", ChatID: "2"}, Command: "push", Args: "host a"}
	g.handleInbound(ctx, in)
	if calls != 0 {
		t.Fatal("delivered another room's file")
	}
	in.Chat = chat
	g.handleInbound(ctx, in)
	g.handleInbound(ctx, in)
	if calls != 1 {
		t.Fatal(calls)
	}
	id := c.NewConfirmID()
	pc := &pendingConfirm{chat: chat, ch: make(chan confirmEvent, 1)}
	g.confirms[id] = pc
	g.handleConfirmDecision(ctx, c.IMInbound{From: who, Chat: c.IMChat{Platform: "matrix", ChatID: "2"}, Confirm: id, Approved: true})
	if len(pc.ch) != 0 {
		t.Fatal("cross-room approval")
	}
}

type sessionIM struct {
	*fakes.IM
	name string
}

func (s *sessionIM) Platform() string { return s.name }

func TestConcurrentPlatformRoutes(t *testing.T) {
	ctx := context.Background()
	dir := fakes.NewDirectory()
	clock := fakes.NewClock()
	tasks := fakes.NewTasks(clock, dir)
	tasks.Quota = 4 // One simultaneous task per platform.
	user, err := dir.CreateUser(ctx, "one", c.RoleMember)
	if err != nil {
		t.Fatal(err)
	}
	m := NewMultiIM()
	adapters := map[string]*sessionIM{}
	cfg := Config{RouteDir: t.TempDir()}
	deps := Deps{Dir: dir, IM: m, Tasks: tasks, Clock: clock}
	g := NewGateway(cfg, deps)
	var wg sync.WaitGroup
	for _, platform := range []string{"telegram", "matrix", "feishu", "onebot"} {
		a := &sessionIM{fakes.NewIM(), platform}
		adapters[platform] = a
		if err := m.Add(a); err != nil {
			t.Fatal(err)
		}
		who := c.IMIdentity{Platform: platform, UserID: "7"}
		code, _ := dir.CreateBindCode(ctx, user.ID)
		if _, err = dir.BindIM(ctx, code, who); err != nil {
			t.Fatal(err)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			g.handleInbound(ctx, c.IMInbound{From: who, Chat: c.IMChat{Platform: platform, ChatID: "7"}, Command: "chat", Args: platform})
		}()
	}
	wg.Wait()
	list, err := tasks.ListByUser(ctx, user.ID, true)
	if err != nil || len(list) != 4 {
		t.Fatal(err, len(list))
	}
	restored := NewGateway(cfg, deps)
	for _, task := range list {
		if err := restored.NotifyTaskProgress(ctx, task.ID, "progress "+task.Prompt); err != nil {
			t.Fatal(err)
		}
		if err := tasks.Cancel(ctx, task.ID, user); err != nil {
			t.Fatal(err)
		}
	}
	for name, a := range adapters {
		msgs := a.Messages()
		if len(msgs) != 1 || msgs[0].Text != "progress "+name {
			t.Fatal(name, msgs)
		}
	}
	clock.Advance(ProgressDebounce)
	restored.refreshSubmittedTasks(ctx)
	if n := len(NewGateway(cfg, deps).progress); n != 0 {
		t.Fatalf("%d stale routes", n)
	}
}

func TestPushSingleUse(t *testing.T) {
	ctx := context.Background()
	dir := fakes.NewDirectory()
	user, _ := dir.CreateUser(ctx, "u", c.RoleMember)
	who := c.IMIdentity{Platform: "matrix", UserID: "x"}
	code, _ := dir.CreateBindCode(ctx, user.ID)
	if _, err := dir.BindIM(ctx, code, who); err != nil {
		t.Fatal(err)
	}
	chat := c.IMChat{Platform: "matrix", ChatID: "r"}
	in := c.IMInbound{From: who, Chat: chat, Command: "push", Args: "host path"}
	var g *Gateway
	calls := 0
	g = NewGateway(Config{}, Deps{IM: fakes.NewIM(), Dir: dir, OnXferDeliver: func(context.Context, c.User, c.TransferID, string, string, string) error {
		calls++
		if calls == 1 {
			g.handleInbound(ctx, in)
		}
		return c.Errorf(c.CodeOutcomeUnknown, "unknown")
	}})
	g.stagedXfer[stageKey{user.ID, chat, who}] = stagedXferEntry{xferID: c.NewTransferID()}
	g.handleInbound(ctx, in)
	g.handleInbound(ctx, in)
	if calls != 1 {
		t.Fatalf("replayed delivery %d times", calls)
	}
}

func TestFeishuPrivateKeyScope(t *testing.T) {
	f := NewFeishu("app", "s", "vt", "", "", nil).(*feishuIM)
	chat := c.IMChat{Platform: "feishu", ChatID: "oc_1"}
	var checked int
	f.inbox.handle = func(ctx context.Context, in c.IMInbound) {
		checked++
		if privateKeyChat(ctx, f, in.Chat) != (checked == 1) {
			t.Errorf("unexpected scope %d", checked)
		}
		if privateKeyChat(ctx, f, c.IMChat{Platform: "feishu", ChatID: "oc_other"}) {
			t.Fatal("other chat")
		}
	}
	for _, kind := range []string{"p2p", "group"} {
		raw := `{"header":{"event_type":"im.message.receive_v1","token":"vt","app_id":"app"},"event":{"sender":{"sender_id":{"open_id":"ou_1"}},"message":{"chat_id":"oc_1","chat_type":"` + kind + `","message_type":"text","content":"{\"text\":\"/key\"}"}}}`
		f.ServeWebhook(httptest.NewRecorder(), httptest.NewRequest("POST", "/", strings.NewReader(raw)))
	}
	if checked != 2 || privateKeyChat(context.Background(), f, chat) {
		t.Fatal("private proof must be scoped to a verified event")
	}
}
func TestReplyToOriginTopic(t *testing.T) {
	tg, _ := parseMessageInbound(&tgMessage{From: &tgUser{ID: 1}, Chat: tgChat{ID: -99}, Text: "/chat hi", MessageThreadID: 77})
	cb, ok := parseCallbackInbound(&tgCallbackQuery{Data: "approve:" + string(c.NewConfirmID()), From: tgUser{ID: 1}, Message: &tgMessage{Chat: tgChat{ID: -99}, MessageThreadID: 77}})
	if !ok || tg.Chat.ChatID == "-99" || cb.Chat != tg.Chat {
		t.Error("telegram topic lost", tg.Chat, cb.Chat)
	}
	mx, _ := matrixEventToMessage("!r:server", matrixEvent{Sender: "u", Type: "m.room.message", Content: json.RawMessage(`{"msgtype":"m.text","body":"hi","m.relates_to":{"rel_type":"m.thread","event_id":"$root"}}`)}).Inbound()
	if mx.Chat.ChatID == "!r:server" {
		t.Error("matrix topic lost")
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		if r.Method == "PUT" {
			rel, _ := body["m.relates_to"].(map[string]any)
			if !strings.Contains(r.URL.Path, "!r:server/") || rel["event_id"] != "$root" || rel["rel_type"] != "m.thread" {
				t.Error(r.URL.Path, body)
			}
			io.WriteString(w, `{"event_id":"e"}`)
			return
		}
		if body["chat_id"] != "-99" || body["message_thread_id"] != float64(77) {
			t.Error(body)
		}
		io.WriteString(w, `{"ok":true,"result":{"message_id":11}}`)
	}))
	defer srv.Close()
	m := NewMultiIM(NewMatrix(srv.URL, "t", "u", srv.Client()), NewTelegram("x", srv.URL, srv.Client()))
	for _, chat := range []c.IMChat{tg.Chat, mx.Chat} {
		if _, err := m.Send(context.Background(), chat, "answer"); err != nil {
			t.Fatal(err)
		}
		if _, err := m.AskConfirm(context.Background(), c.ConfirmPrompt{Chat: chat, Text: "ok?"}); err != nil {
			t.Fatal(err)
		}
	}
}
