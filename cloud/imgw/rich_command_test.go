package imgw

import (
	"context"
	"strings"
	"testing"

	c "github.com/Ackenieo/ssrconnecter/contracts"
	"github.com/Ackenieo/ssrconnecter/contracts/fakes"
)

// richStubIM is a fakes.IM that also implements richEditor, which is what opts
// a platform into native rich rendering.
type richStubIM struct {
	*fakes.IM
	last *c.RichMessage
}

func (r richStubIM) editRich(_ context.Context, _ c.IMMessageRef, msg *c.RichMessage) error {
	copied := *msg
	r.last = &copied
	return nil
}

func (richStubIM) EditResult(context.Context, c.IMMessageRef, *ResultCard, string) error {
	return nil
}

// setupRichCommand returns a gateway whose directory has one bound user and one
// dispatchable machine, plus the fakes the assertions read back.
func setupRichCommand(t *testing.T) (*Gateway, c.IMIdentity, c.IMChat, c.User, *fakes.Tasks, c.MachineID) {
	t.Helper()
	ctx := context.Background()
	who := c.IMIdentity{Platform: "telegram", UserID: "1"}
	chat := c.IMChat{Platform: "telegram", ChatID: "2"}
	dir := fakes.NewDirectory()
	clock := fakes.NewClock()
	tasks := fakes.NewTasks(clock, dir)
	user, err := dir.CreateUser(ctx, "owner", c.RoleMember)
	if err != nil {
		t.Fatal(err)
	}
	code, err := dir.CreateBindCode(ctx, user.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := dir.BindIM(ctx, code, who); err != nil {
		t.Fatal(err)
	}
	machine, _, err := dir.RegisterMachine(ctx, "host", user.ID)
	if err != nil {
		t.Fatal(err)
	}
	g := NewGateway(Config{DefaultProject: c.NewProjectID()}, Deps{
		Dir: dir, Tasks: tasks, Clock: clock, IM: richStubIM{IM: fakes.NewIM()},
	})
	return g, who, chat, user, tasks, machine.ID
}

// submitThroughPicker drives one command through the machine picker so the
// reply format has to survive the draft round trip.
func submitThroughPicker(t *testing.T, g *Gateway, who c.IMIdentity, chat c.IMChat, command string) c.Task {
	t.Helper()
	ctx := context.Background()
	g.handleInbound(ctx, c.IMInbound{From: who, Chat: chat, Command: command, Args: "do it"})
	for id := range g.taskDrafts {
		g.handleInbound(ctx, c.IMInbound{From: who, Chat: chat, Command: taskPickerCommand, Args: id + ":auto"})
	}
	task, ok := lastTask(t, g, who)
	if !ok {
		t.Fatalf("%s did not create a task", command)
	}
	return task
}

func lastTask(t *testing.T, g *Gateway, who c.IMIdentity) (c.Task, bool) {
	t.Helper()
	user, err := g.deps.Dir.ResolveIM(context.Background(), who)
	if err != nil {
		t.Fatal(err)
	}
	list, err := g.deps.Tasks.ListByUser(context.Background(), user.ID, true)
	if err != nil || len(list) == 0 {
		t.Fatalf("list tasks: %v", err)
	}
	return list[len(list)-1], true
}

func TestRichCommandSelectsRichReplyFormat(t *testing.T) {
	g, who, chat, _, _, _ := setupRichCommand(t)
	task := submitThroughPicker(t, g, who, chat, "rich")
	if task.ReplyFormat != c.ReplyRich {
		t.Fatalf("reply format = %q, want %q", task.ReplyFormat, c.ReplyRich)
	}
}

func TestChatCommandStillSelectsCardFormat(t *testing.T) {
	g, who, chat, _, _, _ := setupRichCommand(t)
	task := submitThroughPicker(t, g, who, chat, "chat")
	if task.ReplyFormat != c.ReplyTelegramCard {
		t.Fatalf("reply format = %q, want %q", task.ReplyFormat, c.ReplyTelegramCard)
	}
}

func TestTaskCommandStaysPlainText(t *testing.T) {
	g, who, chat, _, _, _ := setupRichCommand(t)
	task := submitThroughPicker(t, g, who, chat, "task")
	if task.ReplyFormat != "" {
		t.Fatalf("plain task picked up reply format %q", task.ReplyFormat)
	}
}

// A rich task that finished before the gateway ever tracked it (reconnect) must
// still render the stored RichMessage on refresh.
func TestTaskProgressMessageRendersStoredRichResult(t *testing.T) {
	g, _, _, _, _, _ := setupRichCommand(t)
	task := c.Task{
		ReplyFormat: c.ReplyRich, State: c.TaskSucceeded,
		Result: &c.TaskResult{
			Summary: "summary text",
			Rich: &c.RichMessage{
				Title:  "构建完成",
				Tone:   c.ToneSuccess,
				Blocks: []c.RichBlock{{Kind: c.RichBlockFields, Items: []c.RichListItem{{Label: "状态", Value: "通过"}}}},
			},
		},
	}
	message := g.taskProgressMessage(task)
	if message.rich == nil {
		t.Fatal("rich result was not carried on the progress message")
	}
	if !containsAll(message.text, "构建完成", "状态: 通过") {
		t.Fatalf("rendered rich text = %q", message.text)
	}
}

func TestTaskProgressMessageFallsBackWithoutRichResult(t *testing.T) {
	g, _, _, _, _, _ := setupRichCommand(t)
	task := c.Task{
		ReplyFormat: c.ReplyRich, State: c.TaskFailed,
		Result: &c.TaskResult{Summary: "boom"},
	}
	message := g.taskProgressMessage(task)
	if message.rich != nil || message.text == "" {
		t.Fatalf("rich task without a RichMessage must fall back to summary: %+v", message)
	}
}

// Every adapter that can render natively must advertise it, so /rich never
// depends on the platform name; append-only platforms keep the text fallback.
func TestAllPlatformsAdvertiseRichRendering(t *testing.T) {
	m := NewMultiIM(
		NewTelegram("tok", "http://127.0.0.1", nil),
		NewMatrix("http://127.0.0.1", "tok", "user", nil),
		NewFeishu("id", "secret", "", "", "http://127.0.0.1", nil),
		NewOneBot("http://127.0.0.1", "", "", nil),
	)
	for _, platform := range []string{"telegram", "matrix", "feishu"} {
		if !m.Capabilities(platform).Rich {
			t.Errorf("%s does not advertise rich rendering", platform)
		}
	}
	if m.Capabilities("onebot").Rich {
		t.Error("onebot is append-only and must use the plain fallback")
	}
}

func TestClaimStickerSendsOncePerAlias(t *testing.T) {
	g, _, _, _, _, _ := setupRichCommand(t)
	g.deps.StickerFileIDs = map[c.StickerAlias]string{
		c.StickerWorking: "FILEID_WORKING",
		c.StickerSuccess: "FILEID_SUCCESS",
	}
	task := c.NewTaskID()
	g.trackTaskProgress(task, c.IMMessageRef{MessageID: "42"}, "start")

	if !g.claimSticker(task, c.StickerWorking) {
		t.Fatal("first working sticker was suppressed")
	}
	if g.claimSticker(task, c.StickerWorking) {
		t.Fatal("repeated working sticker was sent twice")
	}
	if !g.claimSticker(task, c.StickerSuccess) {
		t.Fatal("alias change must be allowed")
	}
	if g.claimSticker(task, c.StickerSuccess) {
		t.Fatal("repeated success sticker was sent twice")
	}
	if g.claimSticker(task, c.StickerRocket) {
		t.Fatal("unconfigured alias must not be sent")
	}
	if g.claimSticker(task, "") {
		t.Fatal("empty alias must not be sent")
	}
}

func TestParseStickerFileIDs(t *testing.T) {
	got := ParseStickerFileIDs(" success=FILEID_A , rocket=FILEID_B, bad=F, =, working=")
	if len(got) != 2 {
		t.Fatalf("parsed = %+v, want only success and rocket", got)
	}
	if got[c.StickerSuccess] != "FILEID_A" || got[c.StickerRocket] != "FILEID_B" {
		t.Fatalf("parsed values = %+v", got)
	}
	if empty := ParseStickerFileIDs(""); len(empty) != 0 {
		t.Fatalf("empty config produced %+v", empty)
	}
}

func containsAll(haystack string, needles ...string) bool {
	for _, needle := range needles {
		if !strings.Contains(haystack, needle) {
			return false
		}
	}
	return true
}
