package cli

const companionSkillMarkdown = `---
name: machine-mesh
description: Orchestrate remote machines and coding agents via Machine Mesh MCP tools (list online nodes/CLIs, dispatch coding tasks, poll progress/changesets, cancel runs, and tag/promote milestones).
---

# Machine Mesh IDE Companion Skill

Use the ` + "`mesh`" + ` MCP server to delegate work from your IDE to any online machine in your Machine Mesh cluster.

## Workflow
1. **Discover nodes**: Call ` + "`mesh_machine_list(online_only=true)`" + ` first to see available machines and their ` + "`capabilities`" + ` (e.g. ` + "`os:windows`" + `, ` + "`cli:opencode`" + `, ` + "`cli:codex`" + `, ` + "`cli:agy`" + `, ` + "`cli:claude`" + `).
2. **Dispatch work**: Call ` + "`mesh_task_submit`" + ` with a clear ` + "`prompt`" + ` and either ` + "`machine`" + ` or ` + "`required_caps`" + `. Reuse ` + "`project`" + ` + ` + "`base_changeset`" + ` when chaining follow-up tasks on the same repository.
3. **Track progress**: Call ` + "`mesh_task_status(task, cursor, wait_s=30)`" + ` until ` + "`task.state`" + ` reaches a terminal state (` + "`succeeded`" + `, ` + "`failed`" + `, ` + "`cancelled`" + `, ` + "`outcome_unknown`" + `).
4. **Promote safely**: Review ` + "`head_changeset`" + `, create an immutable milestone with ` + "`mesh_milestone_tag`" + `, and only call ` + "`mesh_milestone_promote`" + ` after verifying the changeset.

## Safety Rules
- Never blindly re-submit a task or side-effecting call that ended in ` + "`outcome_unknown`" + `; inspect remote state first.
- Never embed ` + "`MESH_ADMIN_TOKEN`" + ` or machine tokens into repository files or prompts.
`
