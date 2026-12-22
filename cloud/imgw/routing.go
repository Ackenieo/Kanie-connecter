package imgw

import (
	"context"
	"fmt"
	"strings"

	c "github.com/machine-mesh/mesh/contracts"
)

func (g *Gateway) requireRoutingUser(ctx context.Context, in c.IMInbound) (c.User, c.RoutingStore, bool) {
	if g.deps.Dir == nil {
		g.reply(ctx, in.Chat, "directory unavailable")
		return c.User{}, nil, false
	}
	user, err := g.deps.Dir.ResolveIM(ctx, in.From)
	if err != nil {
		g.reply(ctx, in.Chat, fmt.Sprintf("auth required: %s", safeErrorText(err)))
		return c.User{}, nil, false
	}
	if user.Disabled {
		g.reply(ctx, in.Chat, "user is disabled")
		return c.User{}, nil, false
	}
	g.recordBoundChat(ctx, user.ID, in.From, in.Chat)

	rs := g.deps.Routing
	if rs == nil {
		rs, _ = g.deps.Dir.(c.RoutingStore)
	}
	if rs == nil {
		g.reply(ctx, in.Chat, "routing store unavailable")
		return c.User{}, nil, false
	}
	return user, rs, true
}

func (g *Gateway) userVisibleAliases(ctx context.Context, user c.User) ([]c.MachineAlias, error) {
	machines, err := g.deps.Dir.Machines(ctx)
	if err != nil {
		return nil, err
	}
	var allowed []c.Machine
	for _, m := range machines {
		if !m.Revoked && c.CanDispatch(user, m) {
			allowed = append(allowed, m)
		}
	}
	return c.AssignMachineAliases(allowed), nil
}

func (g *Gateway) loadUserRouting(ctx context.Context, user c.User) (c.UserRouting, c.RoutingStore) {
	rs := g.deps.Routing
	if rs == nil {
		rs, _ = g.deps.Dir.(c.RoutingStore)
	}
	if rs == nil {
		return c.UserRouting{UserID: user.ID}, nil
	}
	r, err := rs.GetUserRouting(ctx, user.ID)
	if err != nil {
		return c.UserRouting{UserID: user.ID}, rs
	}
	return r, rs
}

func (g *Gateway) handleMesh(ctx context.Context, in c.IMInbound) {
	user, rs, ok := g.requireRoutingUser(ctx, in)
	if !ok {
		return
	}
	aliases, err := g.userVisibleAliases(ctx, user)
	if err != nil {
		g.reply(ctx, in.Chat, fmt.Sprintf("list machines failed: %s", safeErrorText(err)))
		return
	}
	r, _ := g.loadUserRouting(ctx, user)
	arg := strings.TrimSpace(in.Args)

	if strings.EqualFold(arg, "auto") || strings.EqualFold(arg, "clear") {
		r.MachineID, r.Client, r.Model, r.Effort = "", "", "", ""
		r.UpdatedAt = g.now()
		if err := rs.SetUserRouting(ctx, r); err != nil {
			g.reply(ctx, in.Chat, fmt.Sprintf("save routing failed: %s", safeErrorText(err)))
			return
		}
		g.reply(ctx, in.Chat, "已切换为自动调度模式 (auto)；已清空固定机器/客户端/模型/等级。")
		return
	}
	if arg == "" {
		g.reply(ctx, in.Chat, g.formatMachineList("当前机器列表 (用法: /mesh <简称> 或 /mesh auto):", r, aliases))
		return
	}
	matched, found := c.ResolveMachineAlias(aliases, arg)
	if !found {
		g.reply(ctx, in.Chat, g.formatMachineList(fmt.Sprintf("未找到机器 %q，可用机器如下：", arg), r, aliases))
		return
	}

	var notes []string
	m := matched.Machine
	catalog := machineClientCatalog(m)
	r.MachineID = m.ID
	if r.Client != "" {
		capEntry, capOK := findClientCapability(catalog, r.Client)
		if !capOK || !capEntry.Available {
			oldClient := r.Client
			r.Client = defaultAvailableClient(catalog)
			r.Model = ""
			r.Effort = ""
			notes = append(notes, fmt.Sprintf("旧客户端 %s 在新机器不可用，已重置为 %s", oldClient, displayOrDefault(r.Client, "auto")))
		} else {
			if r.Model != "" && len(capEntry.Models) > 0 && !containsFold(capEntry.Models, r.Model) {
				notes = append(notes, fmt.Sprintf("旧模型 %s 已重置为 default", r.Model))
				r.Model = ""
			}
			if r.Effort != "" && (len(capEntry.Efforts) == 0 || !containsFold(capEntry.Efforts, r.Effort)) {
				notes = append(notes, fmt.Sprintf("旧等级 %s 已重置为 default", r.Effort))
				r.Effort = ""
			}
		}
	}
	r.UpdatedAt = g.now()
	if err := rs.SetUserRouting(ctx, r); err != nil {
		g.reply(ctx, in.Chat, fmt.Sprintf("save routing failed: %s", safeErrorText(err)))
		return
	}
	msg := fmt.Sprintf("已切换默认机器: [%s] %s (%s)\n当前配置: client=%s model=%s effort=%s",
		matched.Alias, m.Name, g.onlineTag(m.ID),
		displayOrDefault(r.Client, "auto"), displayOrDefault(r.Model, "default"), displayOrDefault(r.Effort, "default"))
	if len(notes) > 0 {
		msg += "\n提示: " + strings.Join(notes, "；")
	}
	g.reply(ctx, in.Chat, msg)
}

func (g *Gateway) handleClient(ctx context.Context, in c.IMInbound) {
	user, rs, ok := g.requireRoutingUser(ctx, in)
	if !ok {
		return
	}
	aliases, err := g.userVisibleAliases(ctx, user)
	if err != nil {
		g.reply(ctx, in.Chat, fmt.Sprintf("list machines failed: %s", safeErrorText(err)))
		return
	}
	r, _ := g.loadUserRouting(ctx, user)
	aliasEntry, hasMachine := g.resolveEffectiveRoutingMachine(r, aliases)
	if !hasMachine {
		g.reply(ctx, in.Chat, g.formatMachineList("请先使用 /mesh <简称> 选择机器：", r, aliases))
		return
	}

	catalog := machineClientCatalog(aliasEntry.Machine)
	arg := strings.TrimSpace(in.Args)
	if arg == "" {
		g.reply(ctx, in.Chat, formatClientList(fmt.Sprintf("机器 [%s] %s 可用客户端 (用法: /clt <客户端>): ", aliasEntry.Alias, aliasEntry.Machine.Name), r.Client, catalog))
		return
	}
	if strings.EqualFold(arg, "auto") || strings.EqualFold(arg, "default") {
		r.MachineID = aliasEntry.Machine.ID
		r.Client, r.Model, r.Effort = "", "", ""
		r.UpdatedAt = g.now()
		_ = rs.SetUserRouting(ctx, r)
		g.reply(ctx, in.Chat, fmt.Sprintf("机器 [%s] %s 已重置为默认自动客户端 (auto)。", aliasEntry.Alias, aliasEntry.Machine.Name))
		return
	}

	capEntry, found := findClientCapability(catalog, arg)
	if !found {
		g.reply(ctx, in.Chat, formatClientList(fmt.Sprintf("未找到客户端 %q，机器 [%s] %s 可用客户端如下：", arg, aliasEntry.Alias, aliasEntry.Machine.Name), r.Client, catalog))
		return
	}
	if !capEntry.Available {
		hint := fmt.Sprintf("客户端 %s 当前不可调度", capEntry.Client)
		if capEntry.Kind == "ide" && capEntry.Backend != "" {
			hint = fmt.Sprintf("桌面端 %s 需要本机安装 %s CLI 才可后台调度", capEntry.Client, capEntry.Backend)
		}
		g.reply(ctx, in.Chat, formatClientList(hint+"；可用客户端如下：", r.Client, catalog))
		return
	}

	var notes []string
	r.MachineID = aliasEntry.Machine.ID
	r.Client = capEntry.Client
	if r.Model != "" && len(capEntry.Models) > 0 && !containsFold(capEntry.Models, r.Model) {
		notes = append(notes, fmt.Sprintf("旧模型 %s 已重置为 default", r.Model))
		r.Model = ""
	}
	if r.Effort != "" && (len(capEntry.Efforts) == 0 || !containsFold(capEntry.Efforts, r.Effort)) {
		notes = append(notes, fmt.Sprintf("旧等级 %s 已重置为 default", r.Effort))
		r.Effort = ""
	}
	r.UpdatedAt = g.now()
	if err := rs.SetUserRouting(ctx, r); err != nil {
		g.reply(ctx, in.Chat, fmt.Sprintf("save routing failed: %s", safeErrorText(err)))
		return
	}
	msg := fmt.Sprintf("已切换客户端: [%s] %s -> %s (defaultModel=%s)",
		aliasEntry.Alias, aliasEntry.Machine.Name, capEntry.Client, displayOrDefault(capEntry.DefaultModel, "default"))
	if len(notes) > 0 {
		msg += "\n提示: " + strings.Join(notes, "；")
	}
	g.reply(ctx, in.Chat, msg)
}

func (g *Gateway) handleModel(ctx context.Context, in c.IMInbound) {
	user, rs, ok := g.requireRoutingUser(ctx, in)
	if !ok {
		return
	}
	aliases, err := g.userVisibleAliases(ctx, user)
	if err != nil {
		g.reply(ctx, in.Chat, fmt.Sprintf("list machines failed: %s", safeErrorText(err)))
		return
	}
	r, _ := g.loadUserRouting(ctx, user)
	aliasEntry, capEntry, errMsg := g.resolveMachineAndClient(r, aliases)
	if errMsg != "" {
		g.reply(ctx, in.Chat, errMsg)
		return
	}

	arg := strings.TrimSpace(in.Args)
	if arg == "" {
		g.reply(ctx, in.Chat, formatModelList(fmt.Sprintf("客户端 %s (%s) 可用模型 (用法: /md <模型名> 或 /md default):", capEntry.Client, aliasEntry.Alias), r.Model, capEntry))
		return
	}
	if strings.EqualFold(arg, "default") || strings.EqualFold(arg, "clear") {
		r.MachineID = aliasEntry.Machine.ID
		r.Client = capEntry.Client
		r.Model = ""
		r.UpdatedAt = g.now()
		_ = rs.SetUserRouting(ctx, r)
		g.reply(ctx, in.Chat, fmt.Sprintf("已重置 [%s/%s] 模型为 default。", aliasEntry.Alias, capEntry.Client))
		return
	}

	matchedModel, found := matchFoldExact(capEntry.Models, arg)
	if !found {
		header := fmt.Sprintf("未找到模型 %q（客户端 %s）", arg, capEntry.Client)
		if sugg := suggestModels(capEntry.Models, arg, 3); len(sugg) > 0 {
			header += fmt.Sprintf("，你是不是想选：%s", strings.Join(sugg, ", "))
		}
		g.reply(ctx, in.Chat, formatModelList(header+"。\n可用模型如下：", r.Model, capEntry))
		return
	}

	r.MachineID = aliasEntry.Machine.ID
	r.Client = capEntry.Client
	r.Model = matchedModel
	r.UpdatedAt = g.now()
	if err := rs.SetUserRouting(ctx, r); err != nil {
		g.reply(ctx, in.Chat, fmt.Sprintf("save routing failed: %s", safeErrorText(err)))
		return
	}
	g.reply(ctx, in.Chat, fmt.Sprintf("已切换模型: [%s/%s] model=%s (effort=%s)",
		aliasEntry.Alias, capEntry.Client, r.Model, displayOrDefault(r.Effort, "default")))
}

func (g *Gateway) handleEffort(ctx context.Context, in c.IMInbound) {
	user, rs, ok := g.requireRoutingUser(ctx, in)
	if !ok {
		return
	}
	aliases, err := g.userVisibleAliases(ctx, user)
	if err != nil {
		g.reply(ctx, in.Chat, fmt.Sprintf("list machines failed: %s", safeErrorText(err)))
		return
	}
	r, _ := g.loadUserRouting(ctx, user)
	aliasEntry, capEntry, errMsg := g.resolveMachineAndClient(r, aliases)
	if errMsg != "" {
		g.reply(ctx, in.Chat, errMsg)
		return
	}

	if len(capEntry.Efforts) == 0 {
		g.reply(ctx, in.Chat, fmt.Sprintf("客户端 %s 不支持推理等级 (--effort) 参数。", capEntry.Client))
		return
	}
	arg := strings.TrimSpace(in.Args)
	if arg == "" {
		g.reply(ctx, in.Chat, fmt.Sprintf("当前 [%s/%s] effort=%s\n可用等级: %s (或 /eft default)",
			aliasEntry.Alias, capEntry.Client, displayOrDefault(r.Effort, "default"), strings.Join(capEntry.Efforts, ", ")))
		return
	}
	if strings.EqualFold(arg, "default") || strings.EqualFold(arg, "clear") {
		r.MachineID = aliasEntry.Machine.ID
		r.Client = capEntry.Client
		r.Effort = ""
		r.UpdatedAt = g.now()
		_ = rs.SetUserRouting(ctx, r)
		g.reply(ctx, in.Chat, fmt.Sprintf("已重置 [%s/%s] 推理等级为 default。", aliasEntry.Alias, capEntry.Client))
		return
	}

	norm, valid := c.NormalizeEffort(arg)
	if !valid || !containsFold(capEntry.Efforts, norm) {
		g.reply(ctx, in.Chat, fmt.Sprintf("无效等级 %q（客户端 %s）。可用等级: %s", arg, capEntry.Client, strings.Join(capEntry.Efforts, ", ")))
		return
	}
	r.MachineID = aliasEntry.Machine.ID
	r.Client = capEntry.Client
	r.Effort = norm
	r.UpdatedAt = g.now()
	if err := rs.SetUserRouting(ctx, r); err != nil {
		g.reply(ctx, in.Chat, fmt.Sprintf("save routing failed: %s", safeErrorText(err)))
		return
	}
	g.reply(ctx, in.Chat, fmt.Sprintf("已切换等级: [%s/%s] model=%s effort=%s",
		aliasEntry.Alias, capEntry.Client, displayOrDefault(r.Model, "default"), r.Effort))
}

func (g *Gateway) handleCtx(ctx context.Context, in c.IMInbound) {
	user, _, ok := g.requireRoutingUser(ctx, in)
	if !ok {
		return
	}
	aliases, err := g.userVisibleAliases(ctx, user)
	if err != nil {
		g.reply(ctx, in.Chat, fmt.Sprintf("list machines failed: %s", safeErrorText(err)))
		return
	}
	r, _ := g.loadUserRouting(ctx, user)
	machineDesc := "auto (自动调度)"
	if entry, found := findAliasByMachineID(aliases, r.MachineID); found {
		machineDesc = fmt.Sprintf("[%s] %s (%s)", entry.Alias, entry.Machine.Name, g.onlineTag(entry.Machine.ID))
	} else if r.MachineID != "" {
		machineDesc = string(r.MachineID) + " (unavailable)"
	}
	msg := fmt.Sprintf("当前 IM 路由配置:\n- machine: %s\n- client: %s\n- model: %s\n- effort: %s\n- default_workflow: %s",
		machineDesc,
		displayOrDefault(r.Client, "auto"),
		displayOrDefault(r.Model, "default"),
		displayOrDefault(r.Effort, "default"),
		displayOrDefault(r.DefaultWorkflow, "off"))
	if g.deps.IMSessions != nil {
		if sess, ok, err := g.deps.IMSessions.GetActiveIMSession(ctx, user.ID, r.MachineID, r.Client); err == nil && ok {
			left := g.sessionIdleTTL() - g.now().Sub(sess.LastActiveAt)
			if left < 0 {
				left = 0
			}
			msg += fmt.Sprintf("\n当前活跃会话:\n- session: %s\n- provider_session: %s\n- project: %s\n- turns: %d / %d\n- context_bytes: %d / %d\n- idle_left: %s",
				sess.ID,
				displayOrDefault(sess.ProviderSessionID, "(new)"),
				sess.ProjectID,
				sess.TurnCount, g.sessionMaxTurns(),
				sess.ContextBytes, g.sessionMaxBytes(),
				left.Round(1e9))
		} else {
			msg += "\n当前活跃会话: (none, next message starts fresh; /new resets)"
		}
	}
	g.reply(ctx, in.Chat, msg)
}

func (g *Gateway) resolveEffectiveRoutingMachine(r c.UserRouting, aliases []c.MachineAlias) (c.MachineAlias, bool) {
	if r.MachineID != "" {
		if a, ok := findAliasByMachineID(aliases, r.MachineID); ok {
			return a, true
		}
	}
	if len(aliases) == 1 {
		return aliases[0], true
	}
	return c.MachineAlias{}, false
}

func (g *Gateway) resolveMachineAndClient(r c.UserRouting, aliases []c.MachineAlias) (c.MachineAlias, c.ClientCapability, string) {
	aliasEntry, ok := g.resolveEffectiveRoutingMachine(r, aliases)
	if !ok {
		return c.MachineAlias{}, c.ClientCapability{}, g.formatMachineList("请先使用 /mesh <简称> 选择机器：", r, aliases)
	}
	catalog := machineClientCatalog(aliasEntry.Machine)
	clientName := r.Client
	if clientName == "" {
		clientName = defaultAvailableClient(catalog)
	}
	if clientName == "" {
		return aliasEntry, c.ClientCapability{}, formatClientList(fmt.Sprintf("机器 [%s] %s 暂无可用客户端，请用 /clt 选择：", aliasEntry.Alias, aliasEntry.Machine.Name), "", catalog)
	}
	capEntry, found := findClientCapability(catalog, clientName)
	if !found || !capEntry.Available {
		return aliasEntry, c.ClientCapability{}, formatClientList(fmt.Sprintf("客户端 %s 在机器 [%s] 不可用，请用 /clt 切换：", clientName, aliasEntry.Alias), r.Client, catalog)
	}
	return aliasEntry, capEntry, ""
}
