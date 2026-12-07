# worker-hub specification, version 0.1.1

The main session directs, workers do the work. worker-hub is a standard stdio MCP server for main sessions in Claude Code and Codex CLI. This version ships the `codex`, `claude`, and `antigravity` worker runtimes. Antigravity is supported as a worker runtime only.

The App Server driver, task handling, and cancel handling come from [codex-worker-mcp](https://github.com/phamviet86/codex-worker-mcp). Its permissions, approval denylist, trust store, folder locks, review data, error classes, usage ledger, and worker rules are left out on purpose.

## Layout

- `hub/server.py`: MCP tools. `hub/store.py`: SQLite. `hub/jobs.py`: queue and run.
- `hub/runtimes/__init__.py`: the contract and the registry of runtimes. Worker modules live alongside it.
- `hub/project.py`: per-project settings. `scripts/install.sh`, `scripts/register.sh`.
- Aim for under 900 lines outside tests.

## Install and state

- Install home `~/.worker-hub` (override `WORKER_HUB_HOME`), holding the code, its `.venv`, and `hub.db` for every project.
- Run `scripts/register.sh <claude|codex>` once per user in each client. Claude registration uses `claude mcp add --scope user`, and Codex registration uses `codex mcp add`. Registration passes `WORKER_HUB_HOME` and writes nothing in a project.
- The owner is `WORKER_HUB_OWNER`, then `CLAUDE_CODE_HOST_SESSION_ID`, then a per-process id. Instructions, tool descriptions, and errors refer to the main session.
- At startup, expose zero tools and explain why in the server instructions if any ancestor is a worker-hub server or if `WORKER_HUB_INSIDE=1`. A worker cannot start more workers through a hub visible in its MCP configuration.
- If ancestry cannot be read, use `WORKER_HUB_INSIDE` alone and show a warning in `catalog`.

## Runtime contract

Each runtime module gives:

- `name`, and `supports`, a set drawn from `steer`, `interrupt`, `archive`, `delete`.
- `models()`: model ids, their efforts, and the default.
- `open(cwd, model, effort) -> vendor_id`.
- `send(session, text, on_event, stop) -> (final_text, status)`, where status is `completed`, `interrupted`, or an error raised.
- `steer`, `interrupt`, `archive`, `unarchive`, `delete`, each only when listed in `supports`.
- `close()`.
- Every runtime sets `WORKER_HUB_INSIDE=1` in the environment of each process it starts.

### An unsupported operation

- The tool stays in the list. Calling it for a session of a runtime that lacks it returns an error that names the runtime, the operation, and what to do instead. Nothing else changes.
- `steer`: tell the caller to send the message with `assign`, which queues it after the running turn.
- `interrupt`: say the running turn cannot be stopped. A queued job can still be dropped by cancelling its `assign` task; cancelling a running one reports the same error and the job goes on.
- `archive`, `unarchive`: the core always hides or restores its own record; say when the vendor session stays as it was.
- `delete`: the core removes its record and says the vendor session remains.
- `catalog` lists `supports` and `unsupported` for each runtime, so the main session knows before it calls.

## Project settings

- The project of each call is the optional `WORKER_HUB_PROJECT` override, the first MCP root when offered by the client, or the server's working directory, in that order. Registration leaves the override unset.
- A new session's folder defaults to the project. If that default resolves to `/` or the user's home directory, `assign` requires an explicit `folder`.
- The only project file is the optional `.worker-hub.yaml` with `disabled: [<runtime>, ...]`. The server never creates it. Each call reads the project settings. Each assignment also reads the job folder settings, using the session's saved folder for follow-ups.
- `assign` to a runtime disabled by either file is refused for new and existing sessions. A malformed file from either location also refuses `assign`. `catalog` marks disabled runtimes and warns about unknown names and malformed settings for its default folder.

## Tools

Eleven, no more.

| Tool | Behaviour |
| --- | --- |
| `assign(text, session?, name?, folder?, runtime?, model?, effort?)` | Submit without waiting for the worker. An MCP task completes later with the answer. A plain call returns the job ID, session name, and current state immediately, with guidance to await a Codex CLI message or check `list` and `result`. A new session needs `name`. `folder` defaults to the project, `runtime` to the first enabled one. With `session` (name or id) it is a follow-up in the same folder, runtime, model, and effort, and queues behind a running turn. An archived session is restored |
| `steer(session, text)` | Add to the running turn |
| `interrupt(session)` | Stop the running turn; queued jobs stay |
| `list(all?, archived?)` | Show own sessions and sessions of inactive owners in the current project. Include name, id, runtime, folder, project, state, last message, last activity, owner activity, and every unfinished job with its ID, state, start time, and seconds since its last runtime event. `all` shows sessions of all owners in all projects |
| `result(job?, session?)` | A job by ID, or the latest job and the job IDs for a session. For an unfinished job, include its start time, seconds since its last runtime event, and latest message |
| `transcript(session, since?, limit?, job?)` | Messages, commands with exit codes, file changes |
| `archive(session)`, `unarchive(session)` | Hide and restore |
| `delete(session)` | Permanent |
| `prune(older_than=24)` | Archive idle sessions older than that many hours. Never deletes |
| `catalog()` | Runtimes with models, efforts, `supports`, `unsupported`, `disabled`; the default folder; warnings |

## Jobs

- States: `queued`, `running`, `done`, `needs_input`, `failed`, `interrupted`.
- `failed` carries the error text as the runtime or server gave it. No classification and no retry.
- A job whose server stopped is marked `failed` by the next server, with a plain reason. Check the job's runner independently of owner liveness, so another live server of the same owner cannot hide the failure. A follow-up uses the same session and keeps its saved vendor context.
- `needs_input`: the final message has a heading `Questions for the lead`; its list items are `questions`.
- Cancelling the `assign` MCP task through `tasks/cancel` stops that job only: interrupt it when running, drop it when queued. Use `interrupt` to stop a running turn from a plain assignment.
- The receipt and server instructions tell eligible interactive Codex CLI main sessions to expect a message and other plain callers to check `list` or `result`. MCP tasks still deliver their results through the client.
- For a plain assignment from `codex-mcp-client` with a thread ID and a turn trigger other than `exec`, remember the thread in memory. After storing a `done`, `needs_input`, or `failed` result, invoke `codex queue --thread <id> --message <text>` once, using `CODEX_BIN` if set. The message gives the worker session name, ID, and state and directs the main session to `result`. Worker answers, questions, and errors stay in the hub.
- Notification delivery has a timeout and runs outside the session's turn lock. Record delivery failures in the transcript and keep the stored job state. On graceful connection shutdown, wait for accepted jobs and their notification attempts before closing the runtimes.
- An unfinished job reports `started_at` as Unix seconds and `seconds_since_last_event` relative to the last runtime event. Each field is null until its event occurs. The server does no stall detection or retry.
- One turn at a time per session. No lock between sessions or folders.
- The server that accepted a job queues and runs it locally. Only that process can steer or interrupt it. SQLite stores job records and results.
- Other processes can inspect workers with `list`, `result`, and `transcript`. A follow-up assignment, steer, or interrupt from another process is refused while a live runner has unfinished work for that session, including when both processes have the same owner. An idle session can be followed up under the usual ownership rules.

## Ownership and cleanup

- An owner is active while any server process of that owner runs. Mark this with a shared file lock; a second process of the same owner starts normally.
- Track each runner separately. Serialize admission and cleanup for the same session so two processes cannot claim an idle session at the same time or start a job during cleanup.
- A session of another active owner is read-only to you. An accepted follow-up `assign` on a session of an inactive owner transfers ownership under the session and owner locks and keeps its vendor context. A name collision with a session you own or any other refusal leaves ownership unchanged.
- `assign`, `result`, and `transcript` look up your own names first. For other owners, a name can identify one matching session of an inactive owner in the current project. If several match, pass the session ID. IDs can identify sessions across projects.
- `steer` and `interrupt` require ownership. A session of an inactive owner can be archived or deleted.
- A running or queued session is never archived, deleted, or pruned.

## Codex module

- `codex app-server` over stdio, `CODEX_BIN` overrides the binary.
- Every thread: `sandbox: "danger-full-access"`, `approvalPolicy: "never"`. No approval is expected. Answer a command or file approval request with accept, and any other server request with an error.
- Developer instructions, only this: when you cannot finish without an answer, end your reply with the heading `Questions for the lead` and one question per list item. Answer `item/tool/requestUserInput` by telling the worker to do that.
- The server adds nothing about Git. The main session states in each task whether the worker commits.
- Interrupting a running turn, including through `tasks/cancel`, also terminates any Codex background terminal whose command item started in that turn. Use the thread's terminal list and terminate each matching process through the app server before the next turn can start.
- `supports`: `steer`, `interrupt`, `archive`, `delete`.

## Claude module

- Use `claude-agent-sdk==0.2.190` with the installed `claude` CLI. `CLAUDE_BIN` overrides the executable.
- Use native execution with permission mode `bypassPermissions`. Load user, project, and local settings and their MCP servers. Use the standard Claude Code system prompt with the instruction to ask under `Questions for the lead`.
- A follow-up resumes the saved Claude session in its original folder, including after a hub restart.
- Results are matched to the current prompt. A steer keeps reading past superseded results. The worker connection stays open for the final answer from background tasks associated with that prompt.
- Interrupting a Claude job, including through `tasks/cancel`, interrupts the foreground turn if active and stops its background tasks through the SDK. Wait for terminal messages before closing the connection and allowing a follow-up. A notification from an earlier job never supplies the follow-up's answer.
- Read models and supported efforts from the SDK initialization response. If the CLI does not list models, use its model aliases and common supported efforts.
- `supports`: `steer`, `interrupt`, `delete`. Archive and unarchive update the hub record only.

## Antigravity module

- Use `agent-client-protocol==1.1.0` with the official, unmodified `agy acp` and its own login. `AGY_BIN` overrides the executable.
- Use native settings and MCP servers, with the least-asking advertised execution mode and the `allow_once` permission option. Do not use `--dangerously-skip-permissions` or handle token files.
- Send each job as one ACP prompt with only the one-line `Questions for the lead` instruction appended. Resume conversations by ID through ACP. Do not replay history, add a system prompt or tool definitions, or poll usage.
- Discover the catalog with `agy models`, grouping the `-low`, `-medium`, `-high`, and `-xhigh` variants under the base model in that effort order. List unsuffixed models with no efforts. Cache a successful listing for the server process. If the command fails or times out, return the last known catalog and retry on the next call.
- Use the native default for an unspecified model. Report its advertised efforts under `default` once known and use the existing fallback efforts until then. Preserve other models' efforts when a native session reports its current model and effort options.
- `supports`: `interrupt` via ACP cancel and `delete` via `agy conversations clean -y <id>`. Follow-up assignments queue locally. Archive and unarchive update only the hub record.

## Tests

- Offline tests with fake Codex and Claude CLIs, a fake ACP agent, and a fake runtime that supports nothing, to prove the unsupported paths and that the core accepts different runtimes.
- Offline tests cover client roots and project fallbacks, and recursion prevention through both the environment flag and process ancestry, including a grandchild.
- Offline tests cover a plain `assign` returning before completion and reporting through `result`, and a dead server's jobs becoming failed while its session can be continued.
- Offline tests cover local queueing and cross-process reads, refusals while a session is busy, and follow-ups after it becomes idle.
- One live test file, marked `live`, selected with `LIVE_RUNTIME=codex`, `LIVE_RUNTIME=claude`, or `LIVE_RUNTIME=antigravity`: in a temporary Git folder named `~/Dev/worker-hub-test-<runtime>-<random>` (override the parent with `LIVE_ROOT`), assign a task that commits, follow up, ask a question and answer it, and exercise the runtime's control and cleanup tools.

## Done

`ruff` is clean, the offline tests pass, `README.md` explains setup, registration, tools, project settings, and that every worker runs with full access, and `docs/spec.md` matches the code.
