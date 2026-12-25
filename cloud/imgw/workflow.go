package imgw

import (
	"context"
	"fmt"
	"regexp"
	"strings"

	c "github.com/machine-mesh/mesh/contracts"
)

var flowNameRe = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)

func splitFirstArg(raw string) (head, rest string) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", ""
	}
	idx := strings.IndexAny(s, " \t\r\n")
	if idx < 0 {
		return s, ""
	}
	return s[:idx], strings.TrimSpace(s[idx:])
}

func (g *Gateway) handleFlowCreate(ctx context.Context, in c.IMInbound) {
	if g.deps.Dir == nil || g.deps.Tasks == nil {
		g.reply(ctx, in.Chat, "task service unavailable")
		return
	}
	user, err := g.deps.Dir.ResolveIM(ctx, in.From)
	if err != nil {
		g.reply(ctx, in.Chat, fmt.Sprintf("auth required: %s", safeErrorText(err)))
		return
	}
	if user.Disabled {
		g.reply(ctx, in.Chat, "user is disabled")
		return
	}
	g.recordBoundChat(ctx, user.ID, in.From, in.Chat)

	name, arrangement := splitFirstArg(in.Args)
	if name == "" || arrangement == "" {
		g.reply(ctx, in.Chat, "用法: /flowcreate <名称> <偏好流安排>\n示例: /flowcreate full-dev 用agyide的claude5.5编排任务书，Gemini hydrogen实现，Gemini 4 Neon审查")
		return
	}
	if !flowNameRe.MatchString(name) {
		g.reply(ctx, in.Chat, fmt.Sprintf("无效工作流名称 %q（仅允许字母/数字/._-，1..64 位）", name))
		return
	}

	proj := g.cfg.DefaultProject
	if proj == "" {
		proj = c.NewProjectID()
	}
	routing, _ := g.loadUserRouting(ctx, user)
	prompt := fmt.Sprintf(
		"Compile and save a cloud Hook workflow named %q for the user.\n"+
			"Steps you MUST execute:\n"+
			"1. Call mesh_machine_list to inspect online/visible machines, machine IDs, client_catalog (available clients, models, efforts).\n"+
			"2. Map the user's arrangement below into a structured WorkflowSpec (steps with id, role in [plan,orchestrate,implement,review,custom], machine, client, model, effort, pass_changeset, on_success, on_revise, on_failure).\n"+
			"3. Call mesh_workflow_save with name=%q and the compiled spec.\n"+
			"4. Reply concisely with the saved workflow name and compiled step topology.\n\n"+
			"User Arrangement:\n%s",
		name, name, arrangement,
	)
	task, err := g.deps.Tasks.Submit(ctx, c.SubmitRequest{
		CreatedBy:     user.ID,
		Project:       proj,
		Prompt:        prompt,
		Source:        c.SourceUser,
		TargetMachine: routing.MachineID,
		Client:        routing.Client,
		Model:         routing.Model,
		Effort:        routing.Effort,
	})
	if err != nil {
		g.reply(ctx, in.Chat, fmt.Sprintf("flowcreate rejected: %s", safeErrorText(err)))
		return
	}
	if g.deps.OnTaskSubmitted != nil {
		g.deps.OnTaskSubmitted(ctx, task)
	}

	initialText := fmt.Sprintf("正在编排工作流 %q -> %s", name, formatTaskSummary(task))
	if g.deps.IM != nil {
		if ref, err := g.deps.IM.Send(ctx, in.Chat, initialText); err == nil {
			g.trackTaskProgress(task.ID, ref, initialText)
		}
	}
}

func (g *Gateway) handleFlowList(ctx context.Context, in c.IMInbound) {
	if g.deps.Dir == nil || g.deps.Workflows == nil {
		g.reply(ctx, in.Chat, "workflow service unavailable")
		return
	}
	user, err := g.deps.Dir.ResolveIM(ctx, in.From)
	if err != nil {
		g.reply(ctx, in.Chat, fmt.Sprintf("auth required: %s", safeErrorText(err)))
		return
	}
	if user.Disabled {
		g.reply(ctx, in.Chat, "denied: user account is disabled")
		return
	}
	g.recordBoundChat(ctx, user.ID, in.From, in.Chat)

	arg := strings.TrimSpace(in.Args)
	routing, _ := g.loadUserRouting(ctx, user)
	if arg != "" {
		rec, err := g.deps.Workflows.Get(ctx, user.ID, arg)
		if err == nil {
			var b strings.Builder
			b.WriteString(c.FormatWorkflowTopology(rec))
			if routing.DefaultWorkflow == rec.Name {
				b.WriteString("\n(default: on)")
			}
			g.reply(ctx, in.Chat, b.String())
			return
		}
		items, listErr := g.deps.Workflows.List(ctx, user.ID)
		if listErr != nil || len(items) == 0 {
			g.reply(ctx, in.Chat, fmt.Sprintf("未找到工作流 %q，当前无已保存工作流。", arg))
			return
		}
		g.reply(ctx, in.Chat, formatWorkflowList(fmt.Sprintf("未找到工作流 %q，可用工作流：", arg), routing.DefaultWorkflow, items))
		return
	}

	items, err := g.deps.Workflows.List(ctx, user.ID)
	if err != nil {
		g.reply(ctx, in.Chat, fmt.Sprintf("list workflows failed: %s", safeErrorText(err)))
		return
	}
	if len(items) == 0 {
		g.reply(ctx, in.Chat, "当前没有已保存的工作流，可使用 /flowcreate <名称> <安排> 创建。")
		return
	}
	g.reply(ctx, in.Chat, formatWorkflowList("已保存的工作流列表:", routing.DefaultWorkflow, items))
}

func (g *Gateway) handleFlowDel(ctx context.Context, in c.IMInbound) {
	if g.deps.Dir == nil || g.deps.Workflows == nil {
		g.reply(ctx, in.Chat, "workflow service unavailable")
		return
	}
	user, err := g.deps.Dir.ResolveIM(ctx, in.From)
	if err != nil {
		g.reply(ctx, in.Chat, fmt.Sprintf("auth required: %s", safeErrorText(err)))
		return
	}
	if user.Disabled {
		g.reply(ctx, in.Chat, "denied: user account is disabled")
		return
	}
	g.recordBoundChat(ctx, user.ID, in.From, in.Chat)

	name := strings.TrimSpace(in.Args)
	if name == "" {
		g.reply(ctx, in.Chat, "用法: /flowdel <名称>")
		return
	}
	if err := g.deps.Workflows.Delete(ctx, user.ID, name); err != nil {
		items, _ := g.deps.Workflows.List(ctx, user.ID)
		routing, _ := g.loadUserRouting(ctx, user)
		if len(items) > 0 && c.IsCode(err, c.CodeNotFound) {
			g.reply(ctx, in.Chat, formatWorkflowList(fmt.Sprintf("未找到工作流 %q，可用列表：", name), routing.DefaultWorkflow, items))
			return
		}
		g.reply(ctx, in.Chat, fmt.Sprintf("delete workflow failed: %s", safeErrorText(err)))
		return
	}
	routing, rs := g.loadUserRouting(ctx, user)
	if routing.DefaultWorkflow == name && rs != nil {
		routing.DefaultWorkflow = ""
		routing.UpdatedAt = g.now()
		// Best-effort clear stale default workflow pointer.
		_ = rs.SetUserRouting(ctx, routing)
	}
	g.reply(ctx, in.Chat, fmt.Sprintf("已删除工作流 %q", name))
}

func (g *Gateway) handleFlow(ctx context.Context, in c.IMInbound) {
	if g.deps.Dir == nil || g.deps.Workflows == nil {
		g.reply(ctx, in.Chat, "workflow service unavailable")
		return
	}
	user, err := g.deps.Dir.ResolveIM(ctx, in.From)
	if err != nil {
		g.reply(ctx, in.Chat, fmt.Sprintf("auth required: %s", safeErrorText(err)))
		return
	}
	if user.Disabled {
		g.reply(ctx, in.Chat, "denied: user account is disabled")
		return
	}
	g.recordBoundChat(ctx, user.ID, in.From, in.Chat)

	sub, rest := splitFirstArg(in.Args)
	if sub == "" {
		g.reply(ctx, in.Chat, "用法:\n- /flow <名称> <任务描述>\n- /flow default <名称|off>")
		return
	}
	if strings.EqualFold(sub, "default") {
		g.handleFlowDefault(ctx, in, user, rest)
		return
	}
	if rest == "" {
		g.reply(ctx, in.Chat, "用法: /flow <名称> <任务描述>")
		return
	}
	g.startWorkflowFromIM(ctx, in, user, sub, rest)
}

func (g *Gateway) handleFlowDefault(ctx context.Context, in c.IMInbound, user c.User, target string) {
	routing, rs := g.loadUserRouting(ctx, user)
	if rs == nil {
		g.reply(ctx, in.Chat, "routing store unavailable")
		return
	}
	target = strings.TrimSpace(target)
	if target == "" {
		g.reply(ctx, in.Chat, fmt.Sprintf("当前默认工作流: %s\n用法: /flow default <名称|off>", displayOrDefault(routing.DefaultWorkflow, "off")))
		return
	}
	if strings.EqualFold(target, "off") || strings.EqualFold(target, "clear") || strings.EqualFold(target, "none") {
		routing.DefaultWorkflow = ""
		routing.UpdatedAt = g.now()
		if err := rs.SetUserRouting(ctx, routing); err != nil {
			g.reply(ctx, in.Chat, fmt.Sprintf("save routing failed: %s", safeErrorText(err)))
			return
		}
		g.reply(ctx, in.Chat, "已关闭默认工作流，普通消息与 /task 恢复为单步权威任务模式。")
		return
	}
	if _, err := g.deps.Workflows.Get(ctx, user.ID, target); err != nil {
		items, _ := g.deps.Workflows.List(ctx, user.ID)
		if len(items) > 0 && c.IsCode(err, c.CodeNotFound) {
			g.reply(ctx, in.Chat, formatWorkflowList(fmt.Sprintf("未找到工作流 %q，可用列表：", target), routing.DefaultWorkflow, items))
			return
		}
		g.reply(ctx, in.Chat, fmt.Sprintf("set default workflow failed: %s", safeErrorText(err)))
		return
	}
	routing.DefaultWorkflow = target
	routing.UpdatedAt = g.now()
	if err := rs.SetUserRouting(ctx, routing); err != nil {
		g.reply(ctx, in.Chat, fmt.Sprintf("save routing failed: %s", safeErrorText(err)))
		return
	}
	g.reply(ctx, in.Chat, fmt.Sprintf("已将默认工作流设置为 %q（普通消息与 /task 将自动按该流程编排执行）。", target))
}

func (g *Gateway) startWorkflowFromIM(ctx context.Context, in c.IMInbound, user c.User, name, prompt string) {
	proj := g.cfg.DefaultProject
	if proj == "" {
		proj = c.NewProjectID()
	}
	run, err := g.deps.Workflows.StartRun(ctx, user.ID, name, proj, prompt)
	if err != nil {
		if c.IsCode(err, c.CodeNotFound) {
			if items, listErr := g.deps.Workflows.List(ctx, user.ID); listErr == nil && len(items) > 0 {
				routing, _ := g.loadUserRouting(ctx, user)
				g.reply(ctx, in.Chat, formatWorkflowList(fmt.Sprintf("未找到工作流 %q，可用列表：", name), routing.DefaultWorkflow, items))
				return
			}
		}
		g.reply(ctx, in.Chat, fmt.Sprintf("workflow start failed: %s", safeErrorText(err)))
		return
	}
	if g.deps.IM != nil && !g.hasProgress(c.TaskID(run.ID)) {
		initialText := formatWorkflowRunSummary(run)
		if ref, err := g.deps.IM.Send(ctx, in.Chat, initialText); err == nil {
			g.trackTaskProgress(c.TaskID(run.ID), ref, initialText)
		}
	}
}

func (g *Gateway) hasProgress(key c.TaskID) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	_, ok := g.progress[key]
	return ok
}

// NotifyWorkflowProgress emits a 5s-debounced IM progress edit for an active workflow run.
func (g *Gateway) NotifyWorkflowProgress(ctx context.Context, runID c.WorkflowRunID, text string) error {
	if g.deps.IM == nil || runID == "" {
		return nil
	}
	key := c.TaskID(runID)
	if g.hasProgress(key) {
		return g.NotifyTaskProgress(ctx, key, text)
	}
	if g.deps.Workflows == nil {
		return nil
	}
	run, err := g.deps.Workflows.GetRun(ctx, c.User{Role: c.RoleAdmin}, runID)
	if err != nil {
		return err
	}
	chat, ok := g.lookupChat(run.UserID)
	if !ok {
		return nil
	}
	ref, err := g.deps.IM.Send(ctx, chat, text)
	if err != nil {
		return err
	}
	g.trackTaskProgress(key, ref, text)
	return nil
}

func formatWorkflowList(header, defaultName string, items []c.WorkflowRecord) string {
	var b strings.Builder
	b.WriteString(header)
	for _, item := range items {
		badge := ""
		if item.Name == defaultName {
			badge = " [default]"
		}
		fmt.Fprintf(&b, "\n- %s%s (steps=%d, entry=%s)", item.Name, badge, len(item.Spec.Steps), item.Spec.EntryStep)
		if item.Description != "" {
			fmt.Fprintf(&b, " — %s", item.Description)
		}
	}
	return b.String()
}

func formatWorkflowRunSummary(run c.WorkflowRun) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Workflow %s (%s) [%s] step=%s (%d/%d loops=%d)",
		run.WorkflowName, run.ID, run.State, displayOrDefault(run.CurrentStep, "-"),
		run.StepCount, run.LoopCount, len(run.StepRuns))
	if run.CurrentTaskID != "" {
		fmt.Fprintf(&b, "\ncurrent_task=%s", run.CurrentTaskID)
	}
	if run.HeadChangeset != "" {
		fmt.Fprintf(&b, " head=%s", run.HeadChangeset)
	}
	if run.Error != "" {
		fmt.Fprintf(&b, "\nerror=%s", run.Error)
	}
	if run.FinalSummary != "" {
		fmt.Fprintf(&b, "\nsummary=%s", run.FinalSummary)
	}
	return b.String()
}
