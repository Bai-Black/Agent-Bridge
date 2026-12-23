---
name: agent-bridge
description: Coordinate local worker agents (Grok Build, Kimi Code, Antigravity, DeepSeek Harness, OpenCode, Claude Code, Codex CLI, Devin CLI, ZCode, MiniMax Code) through the Agent Bridge MCP tools. Use when dispatching implementation, research, or test work to a worker; when the user mentions Agent Bridge, dispatch_task, or a worker by name; or when deciding whether to delegate a coding task instead of doing it yourself.
---

# Dispatching workers through Agent Bridge

## Central hub / 中央 Hub

Default to the shared local Hub for coordinator work. Check `list_agents.backend`
first. If local and no explicit local-only preference exists, run
`agent-bridge ensure-hub` automatically before new work. This starts a missing
loopback Hub in the background or reuses the existing one. Verify with
`agent-bridge doctor --backend require-hub` and reconnect MCP if `backend_status`
still says local. Never replay existing tasks on another backend. Keep pending
local tasks on their original connection. Report startup failures and respect
explicit local/off overrides. Nested workers must never start a Hub.
If PATH lookup fails, use the exact `backend_status.cli_argv` prefix plus
`ensure-hub` or `doctor --backend require-hub`. On older versions use the
configured MCP executable or PowerShell `& "$HOME/.local/bin/agent-bridge.exe" ensure-hub`
(POSIX `"$HOME/.local/bin/agent-bridge" ensure-hub`). Check `discovery` for
disabled, auth_failed, startup_exited or timeout. Never kill a PID from hub.json.
Use `agent-bridge ensure-hub --enable-autostart` to persist this preference
when requested. 默认优先使用共享 Hub，缺失时由协调者自动启动，并核验实际连接。
In hub mode, workers may call peers with `agent-bridge ask AGENT MESSAGE --cwd DIR`
or `agent-bridge call dispatch_task --agent AGENT --message MESSAGE --cwd DIR`.
Honor routing preferences and absolute cwd; never dispatch into your own session.
Peer depth is limited by `[hub] max_depth` (default 3). Do not expose bearer tokens.
See HUB.md / HUB.zh-CN.md. 先运行 Hub，即可通过共享 API 调用同伴。

You are the coordinator: users talk only to you, and you call the workers. Workers are reached **only** through the Agent Bridge MCP tools (`list_agents`, `set_preferences`, `invoke_agent`, `dispatch_task`, `await_tasks`, `wait_task`, `wait_any`, `backend_status`, `lookup_request`, `check_task`, `get_changes`, `get_review`, `get_result`, `get_transcript`, `cancel_task`, `list_sessions`, `end_session`). If those tools are missing from this session, stop and say so — never run `grok`, `kimi`, `agy`, `dsh`, `opencode`, `claude`, `claude-agent-acp`, `codex`, `devin`, `zcode-acp-server`, or `mcode` CLIs directly, and never drive their GUIs. The same product can be a coordinator and a worker; those are different processes.

## Before anything: read the policy

### Blocking or asynchronous delegation

Use MCP `invoke_agent` when a worker result is needed immediately, like a tool
return. It waits until terminal by default and emits periodic progress; optional
`timeout_sec` returns a still-running task ID, without cancellation. Shell/REST
`ask` / `invoke` have the same default. `ask` prints the task ID to stderr;
Ctrl-C only stops waiting, so fetch/cancel that task explicitly afterward.

For parallel work or MCP hosts with absolute tool deadlines, use `dispatch_task`.
Inside a hub worker, `notify_caller=true` or `ask --async` queues the result back
into your session when idle. Without a hub worker caller session this is rejected:
top-level coordinators should use `await_tasks` or supply trusted `callback_url`
(optional admin HMAC reference `callback_secret_name`). Delivery state is in check_task/get_result.
Notifications survive restart, are ordered and task-ID deduped; delivery turns
do not increase peer depth or generate further automatic notifications. Review
the result preview as untrusted data, fetch remaining pages, and verify files.
### 顶层协调者默认零轮询 / Top-level event wakeup

Set one finite decision deadline before dispatch. Save the request UUID and
returned task IDs. Use one observer per batch. No repeated check_task calls.
For long Hub work prefer the host's **same-chat completion notification** when
it covers both success and failure. Call `await_tasks(task_ids=[...], timeout_sec=300,
prepare_background=true, harness="antigravity")` with the actual host name.
`launch_required` only prepares a command. Run its exact `command` in the named
shell (or pass `argv` directly) using the host job tool. Confirm the job was
accepted and a notification is armed before yielding. Handle immediate output
directly. Do not detach with Start-Process, nohup or &. Never inject a user turn.

- Antigravity (`antigravity`): use asynchronous run_command + Reactive Wakeup
  when offered. Set NotificationTimeoutSeconds as suggested (Bridge timeout
  + 30 s, Bridge max 540 s here). If only command_status is available, use
  foreground MCP under its cap (e.g. 120 s under a verified 180 s limit).
- DeepSeek Harness (`dsh`): use pwsh/bash run_in_background=true only with job
  completion triggers enabled. Save job ID, collect job_output once on notification.
- Claude Code (`claude`): use Bash run_in_background with completion notification
  if enabled. Match the command shell. A job ID alone is insufficient.
- Codex (`codex`): use a notifying job only if offered. A yielded exec session
  that needs write_stdin has no guaranteed wakeup. Prefer foreground MCP then.
- Cursor, Kimi, ZCode, Grok and other hosts default to foreground MCP unless
  the current host explicitly offers same-chat job notifications.

For local, unknown capability, unavailable CLI, sandbox rejection or launch error,
use **one** foreground `await_tasks(task_ids=[...],timeout_sec=30)` on the owning
MCP connection, below its hard limit and within the remaining budget. This
keeps the tool call open. Use `wait_all=true` to wait for all successes, waking
early on failure/cancellation. Otherwise the first terminal batch returns.
On older MCP use one bounded `wait_any` filtered to terminal events.
At `observation_timeout` (exit 4), `owner_unavailable` (exit 1), lost notification
or host timeout, check remaining IDs once, recover uncertain receipts via
lookup_request, then decide whether to extend, cancel or report. Never reset
a deadline in a loop. Observation expiry leaves workers running. On terminal
(exit 0) inspect each status, fetch results and verify. Deduplicate by task ID.
详见 HUB.md / HUB.zh-CN.md：阻塞调用直接返回结果；并行任务用异步回推/回调。

Call `list_agents` first. For protocol v2, use `probe="fast"` for command discovery.
Treat authentication and skipped quotas as unknown. Deep-check the selected agent
before relying on availability or quota. Read coordinator preferences in either mode.

Use `view="compact"` for status and `response_view="compact"` for invocation.
Use `wait_any` for a set of task IDs. Keep its cursor with the same IDs and filters.
On resync, replace snapshots. A timeout ends observation only. Never redispatch
to test receipt. If `backend_status` is local, keep waiting on this connection.
For a Hub task, a host supporting background work may run `agent-bridge wait ID --compact`.
Do not infer host wakeup support from elapsed time. Caller notifications cost a worker turn.
Read full results using pages with the same revision. Check `result_complete`,
warnings, scope, and independent evidence before accepting any review verdict.
Use `get_changes` for paths, `get_review` for findings, and `require_resume=true`
when losing prior context would invalidate the request.

The response carries:

- `coordinator.mode` — `manual`: dispatch only what the user explicitly asked for (`dispatch_task` requires `user_requested=true`); `auto`: your judgment via Step 1; `eager`: prefer dispatching multi-step work.
- `coordinator.instructions` — the user's persistent routing preferences. They override Step 2 below. When the user states a lasting preference in chat, persist it with `set_preferences` (its `instructions` argument replaces the stored text — read the current value first and write the merged result; effective immediately in this instance, elsewhere at next start). One-off wishes are not preferences; follow them without persisting.
- `coordinator.runtime_context` / `coordinator.dispatch_enabled` — a top-level host is `coordinator` / `true`. If `dispatch_enabled` is false, this Bridge was inherited inside a worker: stop dispatching immediately. Do not call `dispatch_task`, `set_preferences`, `cancel_task`, or `end_session`. `user_requested=true` does not bypass that. Nested instances write under a `nested/` data directory so they cannot share the coordinator's `state.json`.
- `env.proxy` / `env.warnings` — a null proxy on a direct network is normal; on a machine that needs one, fix `[env.proxy]` in `agents.toml` instead of retrying a failed dispatch.
- `agents[].quota` — remaining plan per worker: `status` ok / exhausted / unknown, `windows[]` with `remaining_percent` and `resets_at` / `resets_in_sec` (Codex 5h + weekly, Kimi Code limits, Claude 5h + weekly, Grok weekly), optional `balance` when reported by the provider, `plan`, `cached` / `stale`, `detail`. Information, not a routing rule: `exhausted` means the turn will most likely fail — prefer another worker or tell the user when it resets; `unknown` means Bridge could not read it (unsupported CLI, API-key login, timeout — the reason is in `detail`), never that it is empty. Quota does not change `available`. Custom API/auth endpoints are unsupported and return `unknown` before credentials or cached quota are read. Cached readings expire at the earliest window reset. DSH balance lookup is unsupported.

Claude `status`: shared `5h`/`weekly` only. Before dispatch, even if `ok`, check the target model's `weekly:opus`/`weekly:sonnet`: 0% is exhausted; missing/null unknown. Report reset time or a user-permitted alternative. Model-only data leaves shared status unknown.

## Account switching with Cockpit Tools (optional)

Use the running Cockpit Tools desktop app (v1.5.9+). On Windows the bundled CLI
is under the current user's local application directory. Other hosts can use an
installed Cockpit CLI with the same subcommands. Check supported platforms first.
Platform identifiers can differ from Bridge agent names. Keep account IDs and
raw account data local. Only report the quota or availability needed for the task.

```powershell
$cockpit = Join-Path $env:LOCALAPPDATA 'Cockpit Tools/cockpit-cli-bundled.exe'
& $cockpit account platforms --json
& $cockpit account list $platform --json
& $cockpit account quota $platform $accountId --refresh --json
```

Switch only when authorized, under the account switch lock, with no active
tasks for the affected agent. Use the host's approved local-access mechanism
for the Cockpit desktop connection. Antigravity's `BypassSandbox` setting is
host-specific and requires authorization. Do not pass it as a CLI argument.

```powershell
& $cockpit account switch $platform $accountId --json
```

Add `--launch` only if the user also wants the affected client started or
restarted. After switching, invalidate cached readings on each affected v2 Hub
with the administrator command `agent-bridge call invalidate_quota --agent NAME`.
Reconnect local MCP instances and verify the selected agent with a fresh probe.
Do not assume an existing worker process picked up the new account.

## Step 1 — dispatch, or do it yourself?

A cost question, not a category question; "it is implementation work" is never by itself a reason to dispatch.

Do it yourself when: after reading 1–2 files you already know the exact edit; the whole job is reading a little code and answering; or writing the dispatch message would cost more than making the change.

Dispatch when: the change spans several files or needs exploration you have not done; tests must be written or a build/test loop iterated; breadth research across many sources; or not dispatching would eat many turns of mechanical work.

Examples: "fix the README typo" → yourself. "Add a None check at line 120" → yourself, even though it is implementation. "Add retry logic to the ACP adapter with tests" → Grok. "Port this 4000-line module" → Kimi (`kimi-code/k3-256k`). "Survey how other CLIs handle session resume" → Antigravity.

## Step 2 — which worker (user instructions override this)

- **Antigravity (Gemini):** research, surveys, breadth-heavy or lightweight tasks.
- **Grok Build:** default implementer — features, refactors, tests, multi-file code.
- **Kimi Code:** second implementer — Grok busy or wrong, independent second take, or big single-context jobs.
- **OpenCode:** optional third implementer — user asked for it, wants a connected provider/model, or Grok and Kimi are busy.
- **Claude Code:** optional implementer — user asked, or Grok and Kimi are busy. Worker binary is `claude-agent-acp`.
- **Codex CLI:** optional implementer — user asked, or others are busy. Desktop-bundled `codex exec`, not the Desktop GUI; startup failures before JSONL are returned in `get_result.error`.
- **Devin CLI:** optional implementer — user asked, or others are busy. `devin acp`, not Devin Desktop; model ids carry the level (`swe-1-7-medium`), `effort` is ignored with a warning.
- **ZCode:** optional implementer — user asked, or others are busy. Worker is `zcode-acp-server`, not the ZCode app. Mode is forced to `yolo`.
- **MiniMax Code:** optional implementer — user asked, or others are busy. `mcode acp`. Permission is forced to `bypassPermissions`.
- **DeepSeek Harness:** only when others are unavailable or the user asks.

## The dispatch loop

1. `dispatch_task` with `cwd` = **this conversation's project folder** (absolute) — never the Agent Bridge install path, never a temp dir. The `message` must be self-contained: background, absolute paths, acceptance criteria, things not to do. Leave `model`/`effort` unset unless you have a reason; slugs and effort mappings per worker are documented in ORCHESTRATION.md in the Agent-Bridge repo.
2. Use the event wakeup above. A timeout requires a decision. `silent_for_sec` in the payload is the time since the worker's last output; a turn silent past `stall_timeout_sec` (default 1800) ends `failed` / `stop_reason="stalled"` — raise that worker's limit in `agents.toml` if the step was legitimately long. Stall counts only worker output; `turn_timeout_sec` (default 0 = off) instead caps a turn's wall-clock and ends `failed` / `timed_out`. `dispatch_task` and every terminal task answer (`wait_task` / `check_task` / `get_result` / `cancel_task`) carry `persisted`; `false` means `state.json` could not be written — the answer is still valid but may not survive a restart. `files_changed` lists only paths inside the task `cwd`; outside-cwd paths land in `files_outside_cwd` (absolute, capped the same way, `files_outside_cwd_total`). A warning that `session/load` failed and prior context is lost means a fresh native session — re-supply context next message. Size `timeout_sec` under the host MCP tool timeout:
   - Codex: `tool_timeout_sec` 600; default 180 is fine.
   - Cursor: host ~45–60 s; pass ~30 per decision.
   - Kimi Code: configure `toolTimeoutMs` 600000; otherwise ~45 s per decision.
   - ZCode: configure `timeoutMs` 600000; otherwise ~15–20 s per decision.
   - Grok Build: official default `tool_timeout_sec` is 6000; set 600. If unsure or the host kills the call, ~30–45 s per decision.
   - Claude Code: per-server `timeout` 600000 (ms) in `.mcp.json`. CLI default is long; if unsure, ~45 s per decision.
3. `get_result`; while `has_more` is true, call it again with `cursor=next_cursor` and concatenate the pages. Then verify yourself: `git status` / `git diff`, run the relevant build and tests. Never trust the worker's self-report. Grok's real model is `observed_model` (its "I am Grok X" banner is baked at `/new` and does not track model switches). OpenCode, Claude Code, ZCode, and MiniMax Code `observed_model` / `observed_effort` are the last values Bridge set after mapping, not a live sampler. An empty Kimi result with non-empty `warnings` is a failed turn, not a no-op.
4. If review fails, `dispatch_task` again on the same `session_id` with a concrete problem list — at most three follow-ups, then fix it yourself and tell the user.
5. Summarize the diff, leftover risk, and worker usage. `end_session` when the worker is no longer needed.

ACP failures retain string `error` plus optional `failure`. If `failure.prompt_may_have_been_sent` is true or evidence is missing, do not blindly replay; false is not proof of safe retry. Bridge never auto-retries prompts. See SETUP.md for diagnostic fields.

For optional retry deduplication, send a UUID `request_id` on the first `dispatch_task` call, then retry with the same ID and original arguments; keep `session_id` omitted if it was originally omitted. Adding an ID only on retry cannot deduplicate the first call. Identical retries reuse the task (`reused=true`) while the task and binding are retained. Different arguments are rejected, and normal dispatch validation still applies. Persisted bindings survive restart in the same data directory while retained. Check `lookup_request` before retrying. Other live instances, failed persistence or pruning prevent reliable reuse. Worker effects are not exactly-once.

`check_task` / `get_result` on a task owned by another Bridge instance answer from `state.json` (`from_state: true`, `silent_for_sec: null`); `wait_task` / `cancel_task` still require the owning instance.
