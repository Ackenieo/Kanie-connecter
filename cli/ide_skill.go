package cli

const companionSkillMarkdown = `---
name: machine-mesh
description: Orchestrate remote machines and coding agents via Machine Mesh MCP tools (local session direct calls, delegate tasks, poll progress, and cancel runs).
---

# Machine Mesh IDE Companion Skill

Use the ` + "`mesh`" + ` MCP server to inspect and orchestrate online machines in your Machine Mesh cluster from your IDE.

## Modes
- **Local session (default, ` + "`--mode local`" + `)**: Connects to this machine's ` + "`meshagent mcp-stdio -local`" + ` via loopback secret. Exposes ` + "`mesh_machine_list`" + `, ` + "`mesh_machine_call`" + ` (e.g. ` + "`console_exec`" + ` with optional ` + "`stdin`" + `), ` + "`mesh_delegate`" + `, ` + "`mesh_task_status`" + `, and local ` + "`console_exec`" + ` / ` + "`agent_*`" + `.
- **Remote user session (` + "`--mode remote`" + `)**: Connects via ` + "`meshctl mcp-serve`" + ` using a scoped ` + "`MESH_USER_TOKEN`" + ` (` + "`ut_...`" + `) for machines without a local ` + "`meshagent`" + ` daemon. Exposes ` + "`mesh_machine_list`" + `, ` + "`mesh_task_submit`" + `, ` + "`mesh_task_status`" + `, and ` + "`mesh_task_cancel`" + `.

## Workflow
1. **Discover nodes**: Call ` + "`mesh_machine_list(online_only=true)`" + ` first to see available machines, their capabilities (` + "`os:windows`" + `, ` + "`cli:opencode`" + `, ` + "`cli:codex`" + `, ` + "`cli:agy`" + `, ` + "`cli:claude`" + `), and callable ` + "`tools`" + `.
2. **Direct command vs delegated task**:
   - In local mode, use ` + "`mesh_machine_call(machine, tool=\"console_exec\", arguments={command, cwd, stdin})`" + ` for direct commands on your own (or peer-authorized) machines, or ` + "`mesh_delegate`" + ` / ` + "`mesh_task_status`" + ` for full coding tasks.
   - In remote mode, call ` + "`mesh_task_submit`" + ` with ` + "`prompt`" + ` and ` + "`machine`" + ` or ` + "`required_caps`" + `, then poll ` + "`mesh_task_status(task, cursor, wait_s=30)`" + `.

## Safety Rules
- Never blindly re-submit a task or side-effecting call that ended in ` + "`outcome_unknown`" + `; inspect remote state first.
- Never embed ` + "`MESH_ADMIN_TOKEN`" + `, user tokens (` + "`ut_...`" + `), or machine tokens into repository files or prompts.
`
