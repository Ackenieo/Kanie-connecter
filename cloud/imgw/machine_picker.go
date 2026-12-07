package imgw

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

const (
	taskPickerPrefix   = "tm:"
	taskPickerCommand  = "task machine callback" // Whitespace distinguishes this from a slash command.
	taskPickerTTL      = 5 * time.Minute
	taskPickerPageSize = 10
	maxTaskDrafts      = 128
)

type taskPicker interface {
	sendTaskPicker(context.Context, c.IMChat, string, [][]tgInlineKeyboardButton) (c.IMMessageRef, error)
	editTaskPicker(context.Context, c.IMMessageRef, string, [][]tgInlineKeyboardButton) error
}

type taskDraft struct {
	from    c.IMIdentity
	chat    c.IMChat
	user    c.UserID
	prompt  string
	expires time.Time
	ref     c.IMMessageRef
}

func (g *Gateway) showTaskPicker(ctx context.Context, picker taskPicker, in c.IMInbound, user c.User, prompt string) {
	if err := c.CheckSubmit(user, nil, 0, 0); err != nil {
		g.reply(ctx, in.Chat, safeErrorText(err))
		return
	}
	if len(prompt) > c.MaxPromptBytes {
		g.reply(ctx, in.Chat, "任务内容过长，请缩短后重新发送 /task。")
		return
	}
	machines, err := g.taskPickerMachines(ctx, user)
	if err != nil {
		g.reply(ctx, in.Chat, "无法加载机器列表，请重新发送 /task。")
		return
	}
	// Keep only the ULID part so the draft ID and full machine ID fit into 64 callback bytes.
	id := strings.TrimPrefix(string(c.NewMessageID()), c.PrefixMessage)
	now := g.now()
	draft := &taskDraft{from: in.From, chat: in.Chat, user: user.ID, prompt: prompt, expires: now.Add(taskPickerTTL)}
	if !g.storeTaskDraft(id, draft, now) {
		g.reply(ctx, in.Chat, "待选机任务过多，请稍后重新发送 /task。")
		return
	}
	text, buttons := taskPickerPage(id, machines, 0)
	ref, err := picker.sendTaskPicker(ctx, in.Chat, text, buttons)
	g.mu.Lock()
	if err != nil {
		delete(g.taskDrafts, id)
	} else {
		draft.ref = ref
	}
	g.mu.Unlock()
	if err != nil {
		g.reply(ctx, in.Chat, "无法发送机器选择按钮，请重新发送 /task。")
	}
}

func (g *Gateway) storeTaskDraft(id string, draft *taskDraft, now time.Time) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	for key, existing := range g.taskDrafts {
		if !existing.expires.After(now) {
			delete(g.taskDrafts, key)
		}
	}
	if len(g.taskDrafts) >= maxTaskDrafts {
		return false
	}
	g.taskDrafts[id] = draft
	return true
}

func (g *Gateway) taskPickerMachines(ctx context.Context, user c.User) ([]c.Machine, error) {
	all, err := g.deps.Dir.Machines(ctx)
	if err != nil {
		return nil, err
	}
	var allowed []c.Machine
	for _, machine := range all {
		if c.CanDispatch(user, machine) {
			allowed = append(allowed, machine)
		}
	}
	slices.SortFunc(allowed, func(a, b c.Machine) int {
		if order := strings.Compare(a.Name, b.Name); order != 0 {
			return order
		}
		return strings.Compare(string(a.ID), string(b.ID))
	})
	return allowed, nil
}

func taskPickerPage(id string, machines []c.Machine, page int) (string, [][]tgInlineKeyboardButton) {
	total := (len(machines) + taskPickerPageSize - 1) / taskPickerPageSize
	page = min(page, max(0, total-1))
	start := page * taskPickerPageSize
	end := min(start+taskPickerPageSize, len(machines))
	data := taskPickerPrefix + id + ":"
	rows := make([][]tgInlineKeyboardButton, 0, end-start+2)
	for i, machine := range machines[start:end] {
		label := machine.Name
		index := start + i
		if (index > 0 && machines[index-1].Name == label) || (index+1 < len(machines) && machines[index+1].Name == label) {
			mid := string(machine.ID)
			label = fmt.Sprintf("%s · %s", label, mid[max(0, len(mid)-6):])
		}
		rows = append(rows, []tgInlineKeyboardButton{{Text: label, CallbackData: data + string(machine.ID)}})
	}
	rows = append(rows, []tgInlineKeyboardButton{{Text: "自动分配", CallbackData: data + "auto"}})
	var navigation []tgInlineKeyboardButton
	if page > 0 {
		navigation = append(navigation, tgInlineKeyboardButton{Text: "上一页", CallbackData: data + "p" + strconv.Itoa(page-1)})
	}
	if page+1 < total {
		navigation = append(navigation, tgInlineKeyboardButton{Text: "下一页", CallbackData: data + "p" + strconv.Itoa(page+1)})
	}
	if len(navigation) != 0 {
		rows = append(rows, navigation)
	}
	return taskPickerText(page, total), rows
}

func (g *Gateway) handleTaskPicker(ctx context.Context, in c.IMInbound) {
	id, choice, ok := strings.Cut(in.Args, ":")
	if !ok {
		return
	}
	g.mu.Lock()
	draft := g.taskDrafts[id]
	if draft == nil || draft.from != in.From || draft.chat != in.Chat || draft.ref.MessageID == "" {
		g.mu.Unlock()
		return
	}
	ref := draft.ref
	g.mu.Unlock()
	if !draft.expires.After(g.now()) {
		if g.takeTaskDraft(id, draft) {
			g.finishTaskPicker(ctx, in.Chat, ref, "选机已过期，请重新发送 /task。")
		}
		return
	}
	user, err := g.deps.Dir.ResolveIM(ctx, in.From)
	if err != nil || user.ID != draft.user || c.CheckSubmit(user, nil, 0, 0) != nil {
		if g.takeTaskDraft(id, draft) {
			g.finishTaskPicker(ctx, in.Chat, ref, "当前账号无权提交任务。")
		}
		return
	}
	if pageText, pageChoice := strings.CutPrefix(choice, "p"); pageChoice {
		if page, err := strconv.Atoi(pageText); err == nil && page >= 0 {
			g.updateTaskPickerPage(ctx, id, page, user, ref)
		}
		return
	}
	target := c.MachineID(choice)
	if choice == "auto" {
		target = ""
	} else if !target.Valid() {
		return
	}
	if !g.takeTaskDraft(id, draft) {
		return
	}
	if target != "" {
		machine, err := g.deps.Dir.Machine(ctx, target)
		if err != nil || !c.CanDispatch(user, machine) {
			g.finishTaskPicker(ctx, in.Chat, ref, "目标机器已不可派单，请重新发送 /task。")
			return
		}
	}
	g.submitTask(ctx, in.Chat, draft.user, draft.prompt, target, ref)
}

func (g *Gateway) takeTaskDraft(id string, draft *taskDraft) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.taskDrafts[id] != draft {
		return false
	}
	delete(g.taskDrafts, id)
	return true
}

func (g *Gateway) updateTaskPickerPage(ctx context.Context, id string, page int, user c.User, ref c.IMMessageRef) {
	picker, ok := g.deps.IM.(taskPicker)
	if !ok {
		return
	}
	machines, err := g.taskPickerMachines(ctx, user)
	if err == nil {
		text, buttons := taskPickerPage(id, machines, page)
		err = picker.editTaskPicker(ctx, ref, text, buttons)
	}
	if err != nil {
		g.reply(ctx, ref.Chat, "无法更新机器列表，请稍后重试。")
	}
}

func (g *Gateway) finishTaskPicker(ctx context.Context, chat c.IMChat, ref c.IMMessageRef, text string) c.IMMessageRef {
	if picker, ok := g.deps.IM.(taskPicker); ok && ref.MessageID != "" {
		if err := picker.editTaskPicker(ctx, ref, text, nil); err == nil {
			return ref
		}
	}
	// Best-effort delivery when the picker message cannot be edited.
	sent, _ := g.deps.IM.Send(ctx, chat, text)
	return sent
}
