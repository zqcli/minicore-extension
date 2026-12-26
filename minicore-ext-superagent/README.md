# MiniCore Super-agent

Super-agent ships as one Rust executable with bundled SQLite FTS5. No Python,
separately installed third-party packages or extra model service are required.
MiniCore Host runs the models and owns native sessions, delegation and usage.
Super-agent keeps public messages, tasks, reports and explicit memory in one
local SQLite ledger. Target: Host/TUI 0.26.12, process protocol v4.

## Install

Download `minicore-ext-superagent-<version>-<target>` from a trusted CI run.
Extract the files together and check `SHA256SUMS` before installing:

| Target | Verification |
| --- | --- |
| `x86_64-unknown-linux-gnu` | `sha256sum -c SHA256SUMS` |
| `x86_64-apple-darwin` | `shasum -a 256 -c SHA256SUMS` |
| `x86_64-pc-windows-msvc` | Compare `Get-FileHash .\minicore-ext-superagent.exe, .\README.md -Algorithm SHA256` with `Get-Content .\SHA256SUMS`. |

Alternatively, build from the repository root with stable Rust:

```sh
cargo build --release --locked -p minicore-ext-superagent
```

Install the extracted executable or the one in `target/release/` in a private
location. On Unix, restore execute permission with `chmod +x` if necessary.
Run `minicore-ext-superagent --version` using the installed path. Use the `.exe`
suffix on Windows. Get the `example/` templates from the matching source tree.

## Configure Host and TUI

Back up your configuration. Start with isolated config and data roots.

1. Adapt [roles](example/roles/) and [Agent profiles](example/agents/) for a
   dedicated Router, persistent Worker and temporary memory Helper. Replace the
   model aliases and set `session_defaults.workspace.path` to an existing
   absolute project directory. Keep the ledger outside that workspace. The
   example Worker and Helper start read-only. Grant additional execution or
   research tools only as needed, with appropriate approvals.
2. On a fresh Host, bootstrap the profiles without extension tools first.
   Obtain the **actual Agent IDs** and the persistent **root Router Session ID**
   from Host. Declaration keys such as `sa-router` are not those IDs.
3. Merge [the tool entries](example/host.tools.fragment.json) into `host.json`
   under `tools`. Restore the role-specific tool selections. Check effective
   Session settings too: existing sessions may retain older defaults. Keep
   Router `web_search` explicitly off and leave execution to Workers and Helpers.
4. Merge `extensions.superagent` from [extensions.json](example/extensions.json).
   Replace all ID placeholders in `backend.settings` and `backend.grants`.
   Keep `chat_enabled`, `grants.tools` and `grants.hooks_before_toolcall` enabled
   for the sample. Automation grants are Agent-scoped, so use dedicated IDs.
5. Replace all three `command` values with the **same absolute executable path**
   and all three `--db` values with the **same absolute ledger path**. Use an
   existing private, writable parent directory (Unix: mode `0700`). Avoid `~`.
   Host and the local TUI must be able to access this file.

| Entry | Arguments | Purpose |
| --- | --- | --- |
| `backend.process` | `serve --db /ABSOLUTE/PATH/TO/superagent.sqlite3` | Host starts the stdio backend. |
| `ui.tui.panels` → `chat` | `chat --db /ABSOLUTE/PATH/TO/superagent.sqlite3` | Workspace requiring the running backend. |
| `ui.tui.panels` → `board` | `board --db /ABSOLUTE/PATH/TO/superagent.sqlite3` | Independent read-only modal. |

**Optional direct Helper access.** The sample grants Automation to Router and
Workers. Keep `backend.settings.helper_agent` set even with these minimal grants:
the Router can still delegate natively and relay follow-ups and results. To
connect directly, also add that same Helper Agent ID to
`backend.grants.automation.agents`. This enables zero-hop session stream
observation, context token telemetry and direct creation and follow-up of
memory Helpers in **Helpers · mem**. A memory Helper is temporary; use a
persistent Worker for authorized project work that must survive a restart.

Start or `/reload` MiniCore and continue the bound Router root. Verify the
actual session tools and try an ordinary question before dispatching work.

## Workspace

Open `/superagent:ui:chat`. The workspace uses the native `minicore-ui-kit`
editor and Markdown rendering, `boxmaid` for Mermaid diagrams and adaptive
**Obsidian Slate** and **Daylight Paper** themes.

- **Flow** is the main view. Four status tiles correspond to four panels:
  **Tasks** for tracked work, **Router** for the coordinator, **Workers** for
  project sessions and **Helpers · mem** for temporary sessions. Select a
  Router, Worker or authorized Helper to talk to that Agent directly. Check
  the target before sending, especially when several tasks are active.
- **Chat** is the public conversation with the Router. Ask a question, send
  another while work continues, or request a named project deliverable with
  clear acceptance criteria. A receipt confirms submission; check the reply
  and report for the outcome.
- **Board** groups project tasks by status. Inspect a card's goal, acceptance
  criteria and delivery evidence. Open `/superagent:ui:board` for the separate
  read-only modal, or run `minicore-ext-superagent board --db /absolute/path/superagent.sqlite3`
  against an existing ledger.

## Routing and recovery

- The Router handles conversation, state queries and recall. It delegates
  one-off investigation to a Helper. A project name in a question alone does
  not authorize a project task. Explicitly deferred work can stay in backlog.
- For an authorized project deliverable, reuse the relevant task or create a
  named project task with a goal and acceptance criteria. The Worker reports
  evidence. Keep delivered work in review until the user accepts it. A report,
  historical approval or Helper result cannot authorize new work.
- Query current tasks and memory for business state. Use `superagent_recall`
  for earlier conversations. FTS5 is lexical; supply aliases where useful.
  Verify current external facts separately. Forgetting a memory does not remove
  the original messages from history.
- If a dispatch outcome is unknown, check the actual Host session and receipts
  before any retry. A missing match does not prove that work never ran.
  Retiring an assignment does not cancel an active Host turn. Application tool
  policy cannot isolate untrusted processes running as the same OS user.

## Upgrade or remove

Stop the backend and close both panels. Back up the configuration, executable
or old runtime, and ledger with SQLite backup or a stopped database including
any WAL. Preserve Host session files, IDs and Router binding. When moving from
the script-based installation, replace all three command lines as shown above,
removing the interpreter flags and script path. Test on a copy before switching
the live ledger. Check existing tasks, reports and unresolved dispatches against
Host history. For rollback restore the matched runtime, configuration and data.

Before uninstalling, resolve active assignments and remove extension tools from
Agent, Session and Host selections. Keep a ledger backup to retain board and
memory data.

See [Rust tests](tests/README.md) and the [interactive acceptance checklist](VALIDATION_CHAT.md).
