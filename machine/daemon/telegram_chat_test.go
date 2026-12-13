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

func TestTaskBriefAddsTelegramSkillOnlyForTelegramCard(t *testing.T) {
	d := &Daemon{prov: provider.NewScript()}
	brief := &c.Brief{Text: "project context"}
	if got := d.buildTaskBrief(c.Task{}, brief); got != d.buildAuthorityBrief(brief) || !strings.Contains(got, brief.Text) || strings.Contains(got, c.ReplyTelegramCard) {
		t.Fatalf("ordinary task brief = %q", got)
	}
	task := c.Task{ReplyFormat: c.ReplyTelegramCard}
	got := d.buildTaskBrief(task, brief)
	if !strings.Contains(got, brief.Text) || !strings.Contains(got, "telegram_card_v1") {
		t.Fatalf("Telegram task brief = %q", got)
	}
}

func TestTelegramChatSummary(t *testing.T) {
	task := c.Task{ReplyFormat: c.ReplyTelegramCard}
	fenced := "```json\n" + `{"title":"构建结果","fields":[{"label":"编译","value":"通过"}],"checklist":[{"text":"测试","done":true}],"details":"日志"}` + "\n```"
	summary, card := telegramChatSummary(task, fenced)
	if card == nil || card.Title != "构建结果" || !strings.Contains(summary, "编译") || !strings.Contains(summary, "日志") {
		t.Fatalf("card = %+v, summary = %q", card, summary)
	}
	for _, text := range []string{
		"plain reply",
		`{"title":"bad","unknown":true}`,
		`{"title":"bad"} {"title":"extra"}`,
		`{"title":""}`,
	} {
		if summary, card := telegramChatSummary(task, text); card != nil || summary != text {
			t.Errorf("fallback for %q = (%q, %+v)", text, summary, card)
		}
	}
	if summary, card := telegramChatSummary(c.Task{}, fenced); card != nil || summary != fenced {
		t.Errorf("ordinary task summary = (%q, %+v)", summary, card)
	}
}

type chatRecordingProvider struct {
	provider.Provider
	brief string
}

func (p *chatRecordingProvider) Spawn(ctx context.Context, spec provider.SpawnSpec) (provider.Session, error) {
	p.brief = spec.Brief
	return p.Provider.Spawn(ctx, spec)
}

func TestTelegramChatCardOnTaskResult(t *testing.T) {
	for _, format := range []string{"", c.ReplyTelegramCard} {
		t.Run("format="+format, func(t *testing.T) {
			const cardJSON = `{"title":"测试通过","details":"完整日志"}`
			payload, err := json.Marshal(map[string]any{
				"steps":   []map[string]string{{"type": "text", "text": "working"}},
				"summary": cardJSON,
			})
			if err != nil {
				t.Fatal(err)
			}
			p := &chatRecordingProvider{Provider: provider.NewScript()}
			clock := fakes.NewClock()
			d := New(Config{ProviderImpl: p, Clock: clock}, fakes.NewWorkspace(clock))
			session := newWSSession(nil)
			d.setConn(session)
			task := c.Task{
				ID: c.NewTaskID(), Project: c.NewProjectID(), CreatedBy: c.NewUserID(),
				Prompt: string(payload), ReplyFormat: format,
			}
			at := &activeTask{task: task, epoch: 12, holder: c.NewMachineID()}
			d.executeTask(t.Context(), at, nil)
			close(session.writeCh)

			wantCard := format == c.ReplyTelegramCard
			if got := strings.Contains(p.brief, c.ReplyTelegramCard); got != wantCard {
				t.Fatalf("provider got skill = %v, want %v", got, wantCard)
			}
			var result c.TaskResultMsg
			for envelope := range session.writeCh {
				if envelope.Type == c.MsgTaskResult {
					if err := envelope.Decode(&result); err != nil {
						t.Fatal(err)
					}
				}
			}
			if result.State != c.TaskSucceeded || result.Task != task.ID || result.Epoch != at.epoch {
				t.Fatalf("task result = %+v", result)
			}
			if wantCard {
				if result.Result.TelegramCard == nil || result.Result.TelegramCard.Title != "测试通过" || result.Result.Summary != "测试通过\n\n完整日志" {
					t.Fatalf("rich result = %+v", result.Result)
				}
			} else if result.Result.TelegramCard != nil || result.Result.Summary != cardJSON {
				t.Fatalf("ordinary result = %+v", result.Result)
			}
		})
	}
}

func TestTaskAttachmentsFromPrompt(t *testing.T) {
	prompt := "看图说话\n\n[附件] 图片 1280×720 2KB；文件 report.pdf (application/pdf) 1KB\n（云端可见，机器端暂不可读取文件内容）"
	items := taskAttachments(prompt)
	if len(items) != 2 || items[0] != "图片 1280×720 2KB" || items[1] != "文件 report.pdf (application/pdf) 1KB" {
		t.Fatalf("attachments = %#v", items)
	}
	for _, plain := range []string{"", "普通文本", "[附件] \n"} {
		if got := taskAttachments(plain); len(got) != 0 {
			t.Errorf("taskAttachments(%q) = %#v, want none", plain, got)
		}
	}
}

func TestTaskBriefExplainsCloudOnlyAttachments(t *testing.T) {
	d := &Daemon{prov: provider.NewScript()}
	brief := &c.Brief{Text: "project context"}
	prompt := "看图\n\n[附件] 图片 1280×720 2KB\n（云端可见，机器端暂不可读取文件内容）"

	got := d.buildTaskBrief(c.Task{Prompt: prompt}, brief)
	for _, want := range []string{"project context", "Mesh Attachments", "图片 1280×720 2KB", "no access"} {
		if !strings.Contains(got, want) {
			t.Fatalf("brief %q missing %q", got, want)
		}
	}

	plain := d.buildTaskBrief(c.Task{Prompt: "普通任务"}, brief)
	if strings.Contains(plain, "Mesh Attachments") {
		t.Fatalf("ordinary task brief must not mention attachments: %q", plain)
	}

	card := d.buildTaskBrief(c.Task{Prompt: prompt, ReplyFormat: c.ReplyTelegramCard}, brief)
	if !strings.Contains(card, "Mesh Attachments") || !strings.Contains(card, c.ReplyTelegramCard) {
		t.Fatalf("card brief must keep attachments and the reply skill: %q", card)
	}
}
