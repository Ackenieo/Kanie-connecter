---
name: machine-mesh
description: Guide for registered machines to onboard, run auto-start daemons, connect IDEs safely, and orchestrate remote consoles, file transfers, and coding tasks via Machine Mesh.
---

# Machine Mesh Registered Machine Guide

Machine Mesh connects your registered workstations (`meshagent`) to the cloud coordinator (`meshd`) so IDEs, coding CLIs, and Telegram users can run commands, interactive terminals, file transfers, and delegated coding tasks across your authorized machines.

## 1. Machine Onboarding & Auto-Start Service

1. **First-time registration** (requires the current server startup key file obtained out-of-band):
   ```bash
   meshagent service install \
     -cloud <CLOUD_WS_URL> \
     -workdir <WORKDIR> \
     -key <KEY_FILE> \
     -trigger logon
   ```
   - On Windows without admin rights, `-trigger logon` registers `HKCU\...\Run` and starts `meshagent` hidden in the background; `-trigger boot` (admin shell) creates a pre-login boot task.
   - On Linux/macOS, this installs a `systemd` unit or `LaunchAgent` plist with automatic restart on boot/network availability.
   - Always use a TLS endpoint (`wss://<HOST>:<TLS_PORT>/v1/machine/connect`) behind a reverse proxy so control frames, Git traffic, and P2P signaling are encrypted; if the server uses a self-signed CA (no domain), import `<CA_CRT>` first (Windows: `certutil -user -addstore -f ROOT <CA_CRT>`) instead of disabling certificate verification.
2. **Lifecycle commands**:
   - `meshagent service status` / `start` / `stop` / `uninstall`
   - Runtime settings live in `<WORKDIR>/agent.json` (no secrets); credentials live strictly in `<WORKDIR>/machine.json` and `<WORKDIR>/mesh.key`.
3. **Automatic recovery**:
   - **Offline at boot**: `meshagent` retries registration/reconnection with exponential backoff until network access is ready.
   - **Server restart key rotation**: Previously connected machines automatically receive the refreshed `MsgBootKey` on reconnect, update `<WORKDIR>/mesh.key`, and re-authenticate without manual key copying.
   - **CLI & IDE capabilities**: `meshagent` probes `PATH` for headless CLIs (`cli:*`), probes installed desktop IDEs (`ide:*`), falls back if a requested primary CLI is absent, and can fall back at spawn time to other installed CLIs.

## 2. Connect Your IDE (`mcp-stdio`)

- **Local daemon mode (default, `--mode local`)** — recommended whenever `meshagent` runs on this machine:
  ```bash
  meshctl ide install --target agyide --workdir <WORKDIR>
  ```
  Connects via `meshagent mcp-stdio -local` using the rotating loopback endpoint/secret (`<WORKDIR>/local.endpoint` and `local.secret`). No long-lived tokens are written into IDE config files, and zero queued tasks are required for cross-machine calls.
- **Remote user mode (`--mode remote`)** — for laptops without a local daemon:
  Runs `meshctl mcp-serve` authenticated with a scoped `MESH_USER_TOKEN` (`ut_...`).

## 3. Agent MCP Workflows

1. **Discover online machines & capabilities**:
   - Call `mesh_machine_list(online_only=true)` first to inspect `id`, `name`, `owner`, `capabilities` (`os:*`, `provider:*`, `cli:*`, `ide:*`), and `tools`.
2. **One-shot remote command (`console_exec`)**:
   - Use `mesh_machine_call(machine="<MACHINE_ID>", tool="console_exec", arguments={"command": "...", "cwd": "...", "stdin": "..."})` for fast non-interactive commands without waiting in the task queue.
3. **Interactive terminal session (`console_open` / `write` / `read` / `close`)**:
   - Open: `mesh_machine_call(machine="<MACHINE_ID>", tool="console_open", arguments={"cols": 120, "rows": 40})` -> returns `session` (`cns_...`).
   - Write: `mesh_machine_call(..., tool="console_write", arguments={"session": "<SESSION_ID>", "data": "...\n"})`.
   - Read: `mesh_machine_call(..., tool="console_read", arguments={"session": "<SESSION_ID>", "wait_ms": 500})`.
   - Always close when finished: `mesh_machine_call(..., tool="console_close", arguments={"session": "<SESSION_ID>"})`.
   - From a terminal CLI, use `meshctl console attach --machine <MACHINE_ID>` (pass `--server <CLOUD_HTTP_URL>` before `console`).
4. **Cloud-staged file transfer (`/v1/xfer`)**:
   - Push local -> remote: `mesh_file_push(target="<MACHINE_ID>", src="<LOCAL_REL_PATH>", dst="<REMOTE_REL_PATH>")`.
   - Pull remote -> local: `mesh_file_pull(target="<MACHINE_ID>", src="<REMOTE_REL_PATH>", dst="<LOCAL_REL_PATH>")`.
   - Transfers stream in chunks, verify SHA-256 end-to-end, support `Range` resume, and enforce the path sandbox (`-workdir` / `-fs-roots`, rejecting `..` escapes).
   - From CLI: `meshctl file put|get|ls` (pass `--server <CLOUD_HTTP_URL>` before `file`; defaults to `MESH_USER_TOKEN` when `--token` is omitted).
5. **Delegated coding tasks**:
   - In local/task context, use `mesh_delegate` / `mesh_task_status(task="<TASK_ID>", cursor=0, wait_s=30)` or `agent_spawn(provider, prompt)` for multi-step repository work tracked by changeset snapshots.
   - In remote IDE mode, use `mesh_task_submit`, `mesh_task_status`, and `mesh_task_cancel`.

## 4. Telegram Bot Quick Reference

- `/bind <code>` — bind your Telegram account to your Mesh user.
- `/task <prompt>` (or plain text after binding) — submit a coding task with live progress updates.
- `/status <task_id>` / `/cancel <task_id>` — inspect or abort a task (cancels its full OS process tree).
- `/key` — request the current startup key file if you are an authorized key recipient.
- Send a file attachment, then `/push <machine> <dst_path>` — stage via cloud transfer and deliver directly to a target machine.

## 5. Authorization & Safety Rules

- **Edge-sovereign signed peer policy**: Machines under the same owner can reach each other with full permissions by default (`allow_same_owner=true`), while cross-owner access is denied by default. Only the target machine itself may grant, restrict, or deny inbound access by signing `peer_policy.json` with its local Ed25519 key (`p2p_identity.pem`); admins cannot mutate peer rules centrally.
  - Manage locally on the target machine (not via AI Agent MCP tools):
    - `meshagent peer grant -from <MACHINE_ID> -tools console_exec,file_transfer [-expires 24h]`
    - `meshagent peer revoke -from <MACHINE_ID> [-deny]` (`-deny` explicitly blocks even a same-owner peer)
    - `meshagent peer set-default -same-owner=<true|false>`
    - `meshagent peer list` / `peers` / `verify`
  - Read-only cloud inspection: `meshctl machine peer-rules`.
- **No blind retries on unknown outcome**: Never automatically re-submit a command or write that returned `outcome_unknown`; inspect target state first.
- **Keep secrets out of configs, logs, and prompts**: Never paste Bearer tokens, `ut_...` user tokens, `machine.json`, `mesh.key`, private keys, or personal endpoints into repositories, skills, or task prompts.

## Short-Term Snippet Memory & Session History Injection (Team-Lead Only)

When a team-lead agent analyzes project architecture, task specs, or shared design notes that multiple workers or follow-up sessions will reuse, save the fragment once instead of making subagents re-read files and waste tokens:

- **Cloud short-term snippets** (`mesh_snippet_put`, `mesh_snippet_list`, `mesh_snippet_get`, `mesh_snippet_delete`):
  - Strictly isolated per user (`user_id`), governed by LRU eviction (at most 64 items / 512 KiB per user), and enforced with a hard `ttl_minutes` ceiling between `1` and `20` minutes (default `20`, absolute expiration without read extension).
  - Pass `snippet_labels` on `agent_spawn` or `mesh_delegate` to prepend labeled snippets automatically into child prompts.
- **Session history inspection & safe injection** (`session_history_list`, `session_history_read`, `session_history_inject`):
  - Reads local client histories (`claude`, `codex`, `gptide`, `gemini`, `opencode`, `agy`/`agyide` read-only transcripts) and defaults `session_history_inject` to non-destructive `fork` mode (for `agyide`, uses workspace `brief_mount` or cross-client `fork` via `target_client`).
  - Pass `snippet_labels` directly to `session_history_inject` to materialize shared snippets into a newly forked worker session.
- **Role boundary**: Only team-lead sessions (a local primary session or top-level user task) may invoke `mesh_snippet_*`, `session_history_*`, or `snippet_labels`. Spawned subagents, delegated children (`mesh_delegate`), and automated workflow hook workers are denied.
