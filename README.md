# worker-hub

worker-hub 0.1.1 is a stdio MCP server for main sessions in Claude Code and Codex CLI.
It ships with Codex, Claude Code, and Antigravity worker runtimes. Antigravity is supported
as a worker runtime only.
**Every worker runs with full access as your user.** The server skips approval prompts. Give each
worker explicit task boundaries, including whether to make a Git commit.

## Setup and registration

worker-hub needs macOS or Linux, Python 3.12, `rsync`, and the worker CLIs you plan to use. It was
tested on macOS with Codex CLI 0.174.0, Claude Code 2.1.337, and `agy` 1.5.25; Linux was not
tested. Clone the release, install it, and register once per user for each client you use.

```sh
git clone --branch v0.1.1 https://github.com/phamviet86/worker-hub.git
cd worker-hub
./scripts/install.sh
./scripts/register.sh claude
./scripts/register.sh codex
```

Both scripts use `~/.worker-hub` by default. Export `WORKER_HUB_HOME` to use another location.
The install home holds the code, virtual environment, and shared `hub.db`. Set `CODEX_BIN`,
`CLAUDE_BIN`, or `AGY_BIN` in the server environment to override a worker executable.
`CODEX_BIN` also selects the executable for Codex completion messages.
Restart your client and call `catalog` to inspect the setup.

Choose `runtime="claude"` in `assign` to use Claude Code through the Agent SDK. It loads user,
project, and local settings and their MCP servers. Claude model choices and supported efforts
come from CLI initialization, with common aliases as a fallback. Follow-ups resume the saved
Claude session in its original folder. Claude archives are stored in the hub. A turn with active
background work stays open for the worker's final answer.

Choose `runtime="antigravity"` to use the official `agy acp` process with its own signed-in
account, settings, and MCP servers. Each assignment sends one complete task, with the question
heading instruction appended. The adapter selects the least-asking advertised mode and responds
to permission requests with `allow_once`. It supports interrupt and delete. Send a follow-up
assignment to queue another turn. Archive and unarchive affect the hub record. Check Google's
current terms before you use this runtime: it runs unattended and allows every request.

## Tools

| Tool | Use |
| --- | --- |
| `assign` | Start a named session or queue a follow-up by session name or ID. New sessions can choose a folder, runtime, model, and effort. |
| `steer`, `interrupt` | Message or stop the running turn. Cancelling an MCP task stops only its own assignment, including a queued one. |
| `list` | Show your sessions and inactive owners' sessions in the current project, with `owner_active` and each unfinished job's state, start time, and seconds since its last runtime event. Use `all=true` for every project and owner, and `archived=true` for hidden sessions. |
| `result` | Read a job by ID or the latest job and job IDs by session. Unfinished jobs include timing and the latest message. |
| `transcript` | Read messages, commands and file changes. Use `since=0` to page from the start with the returned `next` event ID. |
| `archive`, `unarchive`, `delete` | Hide, restore or permanently remove an idle session. |
| `prune` | Archive eligible idle sessions older than 24 hours by default. |
| `catalog` | Inspect available models, efforts, defaults, runtime capabilities and project warnings. |

An MCP task delivers the worker's answer when it finishes. Use `tasks/cancel` to cancel that
assignment. A plain `assign` call returns the job ID, session name, and current state immediately.
An interactive Codex CLI receipt that promises a message lets you keep working until the
worker finishes, asks a question, or fails. The message identifies the worker session and its
state. Call `result` for the answer, questions, or error. For plain calls without a notification
receipt, including `codex exec`, check `list` or `result`. Use `interrupt` to stop a running turn.
Notification failures appear in `transcript`.

For a Codex worker, `interrupt` and `tasks/cancel` also stop any background terminal that
Codex still associates with a command started in that turn. A follow-up uses the same session.
For a Claude worker, both operations interrupt active foreground work and stop the job's
background tasks before the next assignment can start.

Timing fields are empty until a job starts or its runtime emits an event. If a server process
dies, the next server marks its unfinished jobs failed and retains the session's context for a
follow-up. The main session can inspect progress and decide whether to steer, interrupt, or
assign again.

The process that accepted a job queues and controls its turns. Other processes can inspect
the session with `list`, `result`, and `transcript`. While that process has running or queued
work, other processes are refused when they try to steer, interrupt, or assign a follow-up,
even with the same owner.

Workers ask questions under `Questions for the lead`. Use `assign(session=…, text=…)` to answer
a `needs_input` result. Set `WORKER_HUB_OWNER` to identify a main session. When it is unset,
the server uses `CLAUDE_CODE_HOST_SESSION_ID` if present or a per-process ID. Session names are
unique per owner, and follow-ups retain the original runtime and settings. After a restart,
use `list` to find sessions from inactive owners in your project and `assign` to take over an
idle session. Use its ID or a unique name in the current project. If you already own another
session with that name, the takeover is refused. `result` and `transcript` can look up these
sessions by name or ID. `steer` and `interrupt` require ownership. Another active main
session's workers are read-only. You can archive or delete its idle workers after it disconnects.
If a runtime lacks archive, unarchive, or delete, the tool updates the hub record and reports
the vendor outcome. A hub inside a worker advertises zero tools. If process ancestry cannot be
read, the hub uses `WORKER_HUB_INSIDE` alone and reports that fallback in `catalog`.

## Project settings

For each call, the server uses `WORKER_HUB_PROJECT` if set, otherwise the client's first MCP
root or the server's working directory. A new session uses that project as its default
`folder`. If the default is `/` or your home directory, pass `folder` explicitly.

Optionally create `.worker-hub.yaml` in the project or in a job folder. For example,
`disabled: [codex]` in either place disables Codex for new sessions and follow-ups. The default
runtime is the first one enabled by both locations. Invalid settings block assignments.
`catalog` shows unknown names and invalid settings for its default folder.

## Development

```sh
python3.12 -m venv .venv
.venv/bin/python -m pip install -e '.[dev]'
mkdir -p .pytest-tmp
.venv/bin/ruff check .
.venv/bin/python -m pytest -q --basetemp=.pytest-tmp/b
```

Select a real CLI for the opt-in test with `LIVE_RUNTIME=codex`, `LIVE_RUNTIME=claude`, or
`LIVE_RUNTIME=antigravity`. The temporary Git folder is created under `~/Dev` by default.
Use `LIVE_ROOT` to choose another parent directory.

```sh
LIVE_RUNTIME=claude .venv/bin/python -m pytest -q -m live
```
