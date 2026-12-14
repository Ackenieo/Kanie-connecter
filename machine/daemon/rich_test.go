package daemon

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	c "github.com/Ackenieo/ssrconnecter/contracts"
	"github.com/Ackenieo/ssrconnecter/contracts/fakes"
	"github.com/Ackenieo/ssrconnecter/machine/provider"
)

// richRecorder captures the rich messages a task emitted so the test can prove
// the daemon turns agent output into presentation intent (not just text).
func readRichEvents(t *testing.T, ch <-chan c.Envelope) []c.RichMessage {
	t.Helper()
	var out []c.RichMessage
	for env := range ch {
		if env.Type != c.MsgTaskEvent {
			continue
		}
		var ev c.TaskEvent
		if err := env.Decode(&ev); err != nil {
			t.Fatal(err)
		}
		if ev.Kind != c.EventRich {
			continue
		}
		var msg c.RichMessage
		if err := json.Unmarshal(ev.Data, &msg); err != nil {
			t.Fatal(err)
		}
		out = append(out, msg)
	}
	return out
}

func TestRichBriefOnlyForRichTasks(t *testing.T) {
	d := &Daemon{prov: provider.NewScript()}
	brief := d.buildTaskBrief(c.Task{ReplyFormat: c.ReplyRich}, &c.Brief{Text: "project context"})
	if !strings.Contains(brief, c.ReplyRich) || !strings.Contains(brief, "project context") {
		t.Fatalf("rich brief = %q", brief)
	}
	plain := d.buildTaskBrief(c.Task{}, &c.Brief{Text: "project context"})
	if !strings.Contains(plain, "project context") || strings.Contains(plain, c.ReplyRich) {
		t.Fatalf("ordinary brief = %q", plain)
	}
}

func TestRichTaskResultCarriesCard(t *testing.T) {
	const payload = `{"title":"构建完成","text":"构建完成","tone":"success","sticker":"success",` +
		`"blocks":[{"kind":"checklist","items":[{"text":"编译","done":true}]}],"details":"日志"}`
	script, err := json.Marshal(map[string]any{
		"steps":   []map[string]string{{"type": "text", "text": "working"}},
		"summary": payload,
	})
	if err != nil {
		t.Fatal(err)
	}
	clock := fakes.NewClock()
	d := New(Config{ProviderImpl: provider.NewScript(), Clock: clock}, fakes.NewWorkspace(clock))
	session := newWSSession(nil)
	d.setConn(session)
	task := c.Task{
		ID: c.NewTaskID(), Project: c.NewProjectID(), CreatedBy: c.NewUserID(),
		Prompt: string(script), ReplyFormat: c.ReplyRich,
	}
	at := &activeTask{task: task, epoch: 7, holder: c.NewMachineID()}
	d.executeTask(context.Background(), at, nil)
	close(session.writeCh)

	rich := readRichEvents(t, session.writeCh)
	if len(rich) == 0 {
		t.Fatal("rich task emitted no rich events")
	}
	last := rich[len(rich)-1]
	if last.Sticker != c.StickerSuccess || last.Tone != c.ToneSuccess {
		t.Fatalf("final rich message = %+v", last)
	}
	if len(last.Blocks) != 1 || last.Blocks[0].Kind != c.RichBlockChecklist {
		t.Fatalf("final rich blocks = %+v", last.Blocks)
	}
}

func TestProgressTextBecomesRichWhenTaskIsRich(t *testing.T) {
	clock := fakes.NewClock()
	d := New(Config{ProviderImpl: provider.NewScript(), Clock: clock}, fakes.NewWorkspace(clock))
	session := newWSSession(nil)
	d.setConn(session)
	task := c.Task{
		ID: c.NewTaskID(), Project: c.NewProjectID(), CreatedBy: c.NewUserID(),
		Prompt: "just some progress", ReplyFormat: c.ReplyRich,
	}
	at := &activeTask{task: task, epoch: 3, holder: c.NewMachineID()}
	d.executeTask(context.Background(), at, nil)
	close(session.writeCh)

	for _, msg := range readRichEvents(t, session.writeCh) {
		if !msg.Valid() {
			t.Fatalf("daemon emitted an invalid rich message: %+v", msg)
		}
		if msg.Title == "" && msg.Text == "" {
			t.Fatalf("empty rich message emitted: %+v", msg)
		}
	}
}
