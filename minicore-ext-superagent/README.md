# MiniCore Super-agent

Super-agent ships as one Rust executable with bundled SQLite FTS5. No Python,
separately installed third-party packages or extra model service are required.
MiniCore Host runs the models and owns native sessions, delegation and usage.
Super-agent keeps public messages, tasks, reports and explicit memory in one
local SQLite ledger. Target: Host/TUI 0.26.12, process protocol v4.

## V12.3 collaboration

Reply to any public message to inherit its thread. Router claims include a short
`quoted` preview. PROCESS shows both sides of peer messages, Router prompts and
resolved pauses. Session inspection reports bounded usage and indicates when the
history scan is incomplete; missing cache data has no hit percentage.

Workers can message `to="peers"` in their named project. Router can `inspect` an
assignment, `cancel` its current turn without closing the task, or `broadcast`
to active Workers outside review. Sends default to `follow_up`; `steer` is opt-in.
Peer messages and clarifications have no per-revision quota. For a claimed pause,
the Router may dispatch a read-only `Superagent helper report-<report_id>\n...`,
finish the event, then claim the result and `clarify` within the original authority.

## V12.4 identity, silent peer waits, and two-phase Ack

Assignments carry optional first-class `role` (e.g. `dev`, `reviewer`, `qa`) and
`label` (e.g. `Reviewer`, `Dev·Calendar`) fields. `superagent_message(action="list")`
returns each peer's `role`, `label`, `last_report_kind`, and `waiting_for` so
Workers can discover teammates and the project's Reviewer directly without waiting
serially for UUID handoffs.

Three-tier reporting keeps peer coordination quiet: `progress` and
`paused(waiting_for="dependency")` are persisted for ledger audit without waking
the Router, setting `blocked_reason`, or raising `needs_you` / `paused` alarms;
`PROCESS` renders peer messages with `<label> #<short6>` identities and projects
`waiting_peer` waits cleanly until resolved. `superagent_inbox(action="claim")`
includes an `active_assignments` global snapshot (up to 24 active assignments with
identity, latest report summary, and `peer_msg_count`), and `superagent_task` /
`superagent_assign` queries expose the same live status fields. For multi-task
batch dispatches, the Router sends a lightweight `superagent_reply(kind="ack", finish=false)`
receipt immediately after claim, followed by the full dispatch summary with
`finish=true`. When the user explicitly pre-authorizes auto-release upon
independent Reviewer approval, the Router records revision-bound grants via
`superagent_task(action="authorize_review")` (revocable via `revoke_review` or
automatically on rework/rotation/cancellation) and consumes them in the later
Reviewer report turn via `superagent_task(action="update", changes={"status":"done"}, report_id=..., reviewer_report_id=...)`.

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
   example Helper starts read-only. The Worker uses `read`, `write`, `edit`,
   `apply_patch`, `bash`, `superagent_report`, `superagent_memory` and
   `superagent_message`; review the workspace and approval settings first.
2. On a fresh Host, bootstrap the profiles without extension tools first.
   Obtain the **actual Agent IDs** and the persistent **root Router Session ID**
   from Host. Declaration keys such as `sa-router` are not those IDs.
3. Merge [the tool entries](example/host.tools.fragment.json) into `host.json`
   under `tools`. Restore the role-specific tool selections. Check effective
   Session settings too: existing sessions may retain older defaults. Keep
   Router `web_search` explicitly off and leave execution to Workers and Helpers.
4. Merge `extensions.superagent` from [extensions.json](example/extensions.json).
   Replace all ID placeholders in `backend.settings` and `backend.grants`.
   You may omit `router_session` (remove the key): startup validates the saved
   binding first, or discovers the newest eligible user-created persistent
   Router root with native `web_search: off`. If unavailable, check the IPC
   `scheduler_error`, create a suitable Router session and restart. Existing
   bindings are protected against implicit replacement. Worker configuration
   drift appears in `worker_config_drifts`; rotate an idle Worker to apply new
   defaults. Rotation does not replay past prompts; send new work explicitly.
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
