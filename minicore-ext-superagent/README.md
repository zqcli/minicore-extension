# MiniCore Super-agent

Super-agent ships as one Rust executable with bundled SQLite FTS5. No Python,
separately installed third-party packages or extra model service are required.
MiniCore Host runs the models and owns native sessions, delegation and usage.
Super-agent keeps public messages, tasks, reports and explicit memory in one
local SQLite ledger. Requires Host 0.28.0 (process protocol v4).

**Breaking ledger change: schema v2.** Back up the stopped database and its WAL.
Choose a new `--db` path for all three processes or rebuild the old ledger from
scratch. There is no in-place upgrade. Keep the original data for rollback.

## Native collaboration

Host owns delivery, cancellation and delegation results. Super-agent binds tasks
and reports to the actual Worker Session, task revision and delegation.

- Router calls `superagent_inbox(action="claim")` to synchronize all native
  `<delegation-result>` inputs bound to this Turn. Handle each separately.
  A batch containing only `progress` or `paused(waiting_for="dependency")`
  needs no public reply. Publish user-facing replies with `superagent_reply`.
- For one-off work, use the claimed input's Turn-scoped `helper_alias` in
  `agent(action="create", agent=<helper_agent_id>, mode="memory", alias=<helper_alias>, allow_delegation=false, text=...)`.
  Send plain instructions. Memory Helpers disappear on restart.
- **Path Y: fixed Worker roster.** Look up `superagent_assign(action="workers")`.
  Within a project, reuse stable `worker_key` values across tasks. `create`
  finds or creates a persistent Session without overrides and binds a task;
  `prepare` continues a binding and `clarify` answers an eligible paused report.
  Each prepares one delegation for this Router Turn. Dispatch using
  `agent(action="delegate", target=<host_session_id>, text=...)`. To stop an
  active delegation, use `agent(action="control", command="cancel", target=<host_session_id>, task_message_id=...)`.
- Workers discover same-project peers with `superagent_message(action="list")`
  and coordinate with `agent(action="send", target=<peer_host_session_id>, mode="follow_up", text=...)`.
  Only a delegated Turn with `task_message_id` can submit a formal report.
  Peer and Direct Turns cannot.
- For explicit user pre-authorization, record `authorize_review` for each
  target. An independent Reviewer in a different Worker Session must submit a
  subsequent `ready` report listing the verified target `report_id` values in
  `reviewed_report_ids`. Check current revisions and coverage before calling
  `superagent_task(action="update", changes={"status":"done"}, report_id=..., reviewer_report_id=...)`.
  Use `revoke_review` to withdraw a grant.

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
   example Helper starts read-only. Router and Worker need the native
   `agent` tool. Keep approval set to `ask`. Configure each Worker profile's
   default workspace for its intended project before creating Sessions. A task
   scope does not change the workspace. Use separate profiles for distinct roots.
2. On a fresh Host, bootstrap the profiles without extension tools first.
   Obtain the **actual Agent IDs** and the persistent **root Router Session ID**
   from Host. Declaration keys such as `sa-router` are not those IDs.
3. Merge [the tool entries](example/host.tools.fragment.json) into `host.json`
   under `tools`. Restore the role-specific tool selections. Check effective
   Session settings too: existing sessions may retain older defaults. Keep
   Router `web_search` explicitly off and leave execution to Workers and Helpers.
4. Merge `extensions.superagent` from [extensions.json](example/extensions.json).
   Replace all ID placeholders in `backend.settings` and `backend.grants`.
   List the Router, all Worker profiles and the Helper in
   `backend.grants.automation.agents`: Host checks both message endpoints.
   Set `backend.grants.automation.allow_message_events` to `true`. Keep
   `chat_enabled`, `grants.tools` and `grants.hooks_before_toolcall` enabled.
   Use dedicated Agent IDs because Automation access is Agent-scoped.
5. Replace all three `command` values with the **same absolute executable path**
   and all three `--db` values with the **same absolute ledger path**. Use an
   existing private, writable parent directory (Unix: mode `0700`). Avoid `~`.
   Host and the local TUI must be able to access this file.

| Entry | Arguments | Purpose |
| --- | --- | --- |
| `backend.process` | `serve --db /ABSOLUTE/PATH/TO/superagent.sqlite3` | Host starts the stdio backend. |
| `ui.tui.panels` → `chat` | `chat --db /ABSOLUTE/PATH/TO/superagent.sqlite3` | Workspace requiring the running backend. |
| `ui.tui.panels` → `board` | `board --db /ABSOLUTE/PATH/TO/superagent.sqlite3` | Independent read-only modal. |

Start or `/reload` MiniCore and continue the bound Router root. Verify the
actual session tools and try an ordinary question before dispatching work.

## Workspace

Open `/superagent:ui:chat`. The workspace uses the native `minicore-ui-kit`
editor and Markdown rendering, `boxmaid` for Mermaid diagrams and adaptive
**Obsidian Slate** and **Daylight Paper** themes.

- **Threads** is the default master-detail workspace. The left sidebar keeps
  **`◎ Chat · All Messages`** permanently pinned above the searchable
  `All │ Attn │ Proj │ Ad-hoc` inbox, grouped cleanly into **`Projects`**
  (**1 Project = 1 persistent Thread**, canonical ID `project:<scope>`, showing
  per-project task status counts) and **`Ad-hoc (7d)`** (temporary threads with
  TTL countdown or `pinned` status):
  - Select **`Chat · All Messages`** (or press `0`) for the continuous `#U<n>`
    public conversation with the Router, reply-quote jumps (`╭ #U<n>`), and `/`
    history search.
  - Select any **Project** or **Ad-hoc** Thread to use the **dual-viewport
    layout** (`RESULTS` + `PROCESS`):
    - **Compact header** with on-demand drawers (`▸ Tasks`, `▸ Memory`, and
      `▸ Triggers` when scheduled triggers exist), plus `[📌 Pin]`/`[✓ Pinned]`,
      `[Dismiss]` (when an `unknown` Helper alert is present), and `[Chat ↗]`.
      Expanding a task in `▸ Tasks` shows that task's own `Goal`, `Acceptance`,
      and latest report summary.
    - **Upper `RESULTS` viewport** (always visible, retaining at least 25% / 4
      rows even when `PROCESS` is expanded): shows each Run's user message, live
      progress with unified `▸`/`▾` foldable `┃ ▸ Router · Ack` and
      `┃ ▾ ? Router · Decision` callouts, deduplicated per-Run collapsible
      Executor groups with inline `  │   ▎ ` report/alert cards (embedding the
      `Acceptance` checklist and `[✓ Approve]` / `[↺ Rework]` / `[✕ Cancel]`
      actions directly on `review` tasks), `[/]` item navigation + `Ctrl+O`
      three-state fold cycling, and the final Markdown/Mermaid answer with
      `Trace ↗` links into `PROCESS`.
    - **Middle `PROCESS` divider bar** (`[▾ Hide]`/`[▸ Show]`, `[⤢ Expand]`/`[⊟ Split]`)
      and **lower `PROCESS` viewport**: chronological `Run #1` → `Run #N` tree
      (`1. Trigger` → `2. Route` with full Ack details → `3. Execute` with
      native `▸ Worked` tool cards and per-turn `turn:<sid>:<tid>` slicing →
      `4. Report`), optional `[Full ↗]` Inspector (`f`), and `[Direct]` routing
      to live Workers or authorized memory Helpers.
  - **Docked Composer & Slash commands**: always displays its exact target and
    preserves per-target drafts independently. Typing `/` opens a real-time
    autocomplete palette (`↑`/`↓` select, `Tab` complete, `Enter` run or
    complete required arguments, `Esc` dismiss, mouse click/wheel supported)
    covering `/approve`, `/rework`, `/cancel`, `/dismiss`, `/rename`, `/pin`,
    `/unpin`, `/promote`, `/archive`, `/unarchive`, `/archived`, `/memory`,
    `/tasks`, `/process`, `/board`, `/chat`, `/clear`, `/help`, and `/quit`
    (`/exit`). Prefix literal messages starting with `/` as `//`.
- **Board** groups project tasks across 5 Kanban columns (`Backlog`, `Todo`,
  `Doing`, `Review`, `Done`) with a searchable Projects sidebar and split
  `Goal & Acceptance │ Reports` detail pane (`[Open Thread ↗]` jumps straight
  to the owning `project:<scope>` Thread). Open `/superagent:ui:board` for the
  separate read-only modal, or run
  `minicore-ext-superagent board --db /absolute/path/superagent.sqlite3` against
  an existing ledger.
- **Navigation & mouse**: `Tab` / `Shift+Tab` cycles panes (`List` → `Results`
  → `Process` → `Composer`, skipping `Process` when collapsed or in Chat /
  Inspector), `i` jumps straight to the Composer for typing or `/` commands,
  `Ctrl+←/→` toggles `Threads ↔ Board` (outside text inputs), `/` filters the
  inbox or Chat history, `?` displays help, `Esc` clears selections or backs out
  one level, and `Ctrl+Q` exits. Destructive/mutating actions use explicit
  inline buttons or `/` commands rather than single-letter shortcuts. Mouse
  wheel scrolls the exact viewport under the pointer (left inbox list, `RESULTS`,
  `PROCESS`, slash palette, search dropdown, or Board columns/details) without
  switching the selected Thread; drag across text to copy cleanly without rails
  or chrome.

## Routing and recovery

- The Router handles conversation, state queries and recall. It delegates
  one-off investigation to a Helper. A project name in a question alone does
  not authorize a project task. Explicitly deferred work can stay in backlog.
- For an authorized project deliverable, reuse the relevant task or create a
  named project task with a goal and acceptance criteria. The Worker reports
  evidence. Keep work in review until user acceptance or authorized independent approval. A report,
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

Close both panels and stop the backend before changing databases. Preserve the
matching executable, configuration, Host Session files and ledger backup for
rollback. A fresh ledger does not restore earlier tasks, grants or assignments.
Check Host history before reissuing work.

Before uninstalling, resolve active assignments and remove extension tools from
Agent, Session and Host selections. Keep a ledger backup to retain board and
memory data.

See [Rust tests](tests/README.md) and the [interactive acceptance checklist](VALIDATION_CHAT.md).
