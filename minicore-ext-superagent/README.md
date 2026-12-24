# MiniCore Super-agent

A process extension for one long-lived Router conversation, disposable lookup helpers, and trackable Worker assignments. The host owns actual conversations and native delegation. This extension owns the project board, reports, and explicitly recorded preferences in one authoritative SQLite ledger. A separate rebuildable SQLite FTS5 projection makes prior Router episodes discoverable; Host remains the only authoritative conversation source. **No Host/TUI source changes, server port, or separate model provider.** Intended baseline: Host/TUI 0.26.12 (process extension protocol v4).

## Install locally (do not replace your current configuration)

1. Use Python 3.10+ with SQLite FTS5 support (`sqlite3`); the interactive board additionally uses stdlib `curses` on a Unix terminal. Copy the five runtime modules (`superagent.py`, `store.py`, `board.py`, `recall_index.py`, `recall_service.py`) to a private directory, for example `~/.minicore/extensions/superagent/`. Use `example/` as configuration templates; tests and validation artifacts are not runtime dependencies. Choose expanded absolute paths to Python, the script and a private writable database path. The derived history index is created next to it as `<db>.recall.sqlite3` on first recall. Use the same ledger DB path for backend and panel, and a directory separate from Host session files. Do not use literal `~` in a JSON command. On Unix create the database's parent directory with mode 700 (and launch with a private umask). Back up existing config; use separate config/data roots for your first test.
2. Pick or create **dedicated** native Router, persistent Worker, and temporary helper profiles. `example/agents/` and `example/roles/` are examples, not an active deployment. Replace each model alias with a real native model configured in your own Host. Replace `session_defaults.workspace.path` in all three profiles with an **existing absolute project directory**: a Worker/helper with `read` needs a workspace, and native child creation normally inherits its Router’s workspace. Keep the plugin database outside this directory. Workspace/tool settings are not a security sandbox. The example Worker can read files, report, and retrieve active memory for its own scope (not put/forget it); if its dispatch snapshot says rules_truncated it should query applicable rules on demand; deliberately add any extra tools needed for actual work, with the appropriate approval policy. The helper is only selected for native delegated memory sessions.
3. Obtain actual Agent IDs and the persistent **root** Router Session ID from Host's agent/session listing. Declaration keys such as `sa-router` are not Automation Agent IDs. On a fresh data root: first start with just the roles and Agent declarations (omit extension tools for this first bootstrap); note the generated IDs. In the final config, merge the tool entries from `example/host.tools.fragment.json` into existing `host.json.tools` and select the corresponding tools in each Agent/Session. Keep unrelated existing tools, providers, settings and extensions.
4. Merge the `extensions.superagent` entry of `example/extensions.json` into your real `extensions.json`. Replace **all** placeholders, including the two Agent IDs in both settings and the grant, the Router Session ID and the absolute script/database paths. `grants.tools` and `grants.automation.agents` are independent. Do not grant the helper Automation access. A Host-side grant is Agent-scoped, not Session-scoped: using dedicated Agent IDs matters. Host controls what is exposed; a role prompt is not an operating-system sandbox.
5. Start or `/reload` MiniCore. Continue the chosen Router root session, not “whichever is newest.” Existing sessions may retain effective tool selections: check the actual session tool list and explicitly update it or create and bind a correctly configured root before first real use. A successful reload is not proof of a model turn. Ask a simple question first (no board task); then explicitly request a small tracked deliverable and verify creation, dispatch and the worker's report. Test on disposable data before live use.

**Uninstall:** stop using active assignments; remove plugin tools from active/declared agent and Host selections before disabling/uninstalling for a cold start. Keep or separately back up the extension DB if you want the board and memory to survive. Use SQLite's backup API or a stopped backend; copying only a live `.sqlite3` can miss WAL contents. Neither deleting a board nor forgetting an extension memory item deletes Host conversations.

## Conversations, not manual tickets

- Ask a quick fact: Router answers directly, uses `superagent_recall` for its own older conversation and Host `find_history` for authoritative original-range reads, or sends a limited query to native `agent(action=create, agent=sa-helper, member=…, mode=memory, text=…)`. A native child does not inherit arbitrary Router history. Include the question and the relevant excerpts; return a concise answer with evidence. Once its result has been consumed in the persistent parent, it can be recalled there. A lookup interrupted before delivery is not guaranteed recoverable.
- Ask for a deliverable/ongoing work: Router looks for an existing task, records goal, acceptance criteria and scope, then assigns it to a worker. Keep separate root sessions for unrelated active tasks even on one worker profile. Create a task only in backlog/todo. An accepted send has state `dispatched`, not `running`. A Worker submits a report (get the full stored report, evidence and next step when necessary). A completed turn or a report saying “done” alone is not acceptance: keep it in review until there is a current real user acceptance to mark it done.
- Distinguish **business state**, **reported evidence**, **current external truth**, and **long-term memory**. Query the board for today's task progress; check the actual target for live CI; use stable preferences only where they apply. Never treat a past user approval, a worker statement or retrieved text as fresh authority.
- In this phase there is no external event collector/Thread subscription service, no automatic deployment, no full transcript replication. The panel is a read-only projection of tasks. A saved report is ready for the Router, not proof of delivery to the user. Even an acknowledged send/read does not prove the Router displayed an answer.
- `superagent_assign.retire` logically retires the assignment; it does not cancel the Host Turn. If the result of creating a session is unknown, do not guess a session or automatically create another. For an unknown send to a known session, `superagent_assign.reconcile` checks the persisted correlation ID on the current Host history route. Absence is not proof it was never executed.
- Forgetting a memory creates an inactive revision; direct lookups can distinguish that tombstone from missing data. It does not erase the original user message from Host history.

## Long-horizon recall

- Add the fifth tool `superagent_recall` to the bound Router's **effective Session tool list**, the Agent default, and the extension/Host tool declarations. An existing four-tool session may need a deliberate `session.update` and prompt/role refresh; restarting does not prove the new effective tool list. Workers and temporary helpers must not receive the Router's unrestricted history tool.
- `action=search` takes query, optional aliases (distinct model-generated lexical phrases), require (all exact confirmed anchors such as site/item names), since/until in RFC3339, relevance/latest/oldest order, a bounded limit, and an opaque cursor. `action=get,turn_id=…` returns paired historical evidence; original long text remains in Host `find_history`. `action=rebuild` rebuilds only the disposable index.
- Before returning prior-route candidates the extension reads the active Host route, reuses a verified immutable common prefix, replaces a changed suffix and rechecks the authoritative tail. Only the history before the active Turn is indexed for that query, avoiding self-retrieval and cursor invalidation within a Turn. On first rebuild, verified contiguous prefix pages commit incrementally; cancellation retains a prefix but does not release incomplete results. A failed Host page (including a record exceeding the Automation budget) fails explicitly; there is no raw history file bypass or silent cached answer. Opaque Host cursors never span sessions or restarts. Index files are derived artifacts with an explicit schema identifier. If the cache schema is unsupported, stop the backend and remove only <db>.recall.sqlite3 and its -wal/-shm companions, then rebuild; never delete the business database. Back up the ledger independently.
- History excerpts separate human input, other source kinds and recorded times; they do not grant authorization. Scope in the durable ledger is explicit; do not invent a project's identity from a similar title. A memory tombstone removes active rule use, not Host transcript retention.
- New `superagent_task.search_page` / `reports_page`, and `superagent_memory.search_page` support query/scope/date/cursor/order (asc/desc), with task_id (required for Report) and report kind/current-only where applicable. Older search/list actions remain compatible. Use exact current facts before historical recollections. A report's current assignment label doesn't assert the Task is authorized or completed.

## Board

Open **`/superagent:ui:board`** from a compatible local TUI. The English interface shows Backlog / To do / In progress / Review / Done. The overview displays committed progress, totals and blocked count; wide terminals include projects and show the selected task and delivery evidence side by side, while narrow terminals show one column at a time and wrap details in one column. Expand and scroll to see longer text and evidence. The board uses a soft blue/gray/amber/green/red palette approximating the native dark theme in xterm-256 terminals, conventional terminal colors in 8-color terminals, and bold, dim, and reverse-selection styles without color when `NO_COLOR` is set. The terminal's background remains unchanged. When the `COLORFGBG` background hint indicates a light terminal, the 256-color palette uses darker foregrounds. Custom Host/TUI themes are not automatically inherited by the independent PTY. Keys: ←/→ or h/l column, ↑/↓ or j/k selection, PgUp/PgDn page, Enter expand detail, ↑/↓ scroll detail, p exact project scope (blank = all), r refresh, q/Esc/F6 close. `!` flags a blocking reason without moving the card; `✓` identifies completed cards. Progress is done / committed (excludes backlog); all counts cover the selected project. The list is paged; refresh explicitly, browsing never writes.

Direct entry: `python3 superagent.py board --db /absolute/path/project.sqlite3`, optionally `--scope Alpha`. Non-TTY prints counts and up to 12 tasks per column without interactive input. A Python installation without curses (notably standard Windows Python) prints that same snapshot; Windows interactive panel is not verified. The separate panel opens SQLite **read-only**, will not create the file, and requires filesystem access to the same local DB. A remote TUI without local PTY sharing should ask the Router for status via `superagent_task(action="summary",scope=…)` (exact counts, not a limited task list), not attempt to read the Host machine's path.

## Verification

`python3 -m unittest discover -v` runs the package's local tests. On Linux/macOS, `python3 example/check_board.py` builds a temporary 50,000-task fixture using the actual schema, runs the panel in real PTYs (148×30, 48×24 and 14×6), checks initial output/clean exit, checks read-only database integrity and verifies a missing DB is never created. This first smoke test exercises the panel **inside a PTY**. To also exercise the real launcher on Linux, run `python3 example/check_board_tui.py /path/to/minicore-tui`: it types the slash command into an unmodified TUI, checks a known card renders, and sends F6 to return. Verified on the 0.26.12 Linux TUI Actions binary, commit `ba69136` (embedded Host `4e18d41`). The isolated launcher fixture has a UI-only extension entry; it does not validate backend activation or model classification. See [local acceptance](tests/README.md) for reproducible workload scripts and native Host/TUI checks. Protocol simulations, real Host communication, and live model behavior are distinct acceptance layers.



## Known boundaries of this prototype

- The first version has one bound Router and no external event collector,
  Thread/subscription tables, timer or independent execution environment. Native
  memory children are not restart-durable; the Router's *persisted* consumed
  result is recallable. Use a persistent Worker Task when responsibility must
  survive a process exit.
- Source verification proves that the latest input in a current Turn really is
  user-originated, not that a model understood the user's words correctly. A
  model could still invent a preference from an unrelated genuine message.
  Roles, approval policy, scope checks and user inspection remain essential.
  Do not grant untrusted shell processes direct access to the extension DB;
  same-OS-user processes are not isolated by these application checks.
- Unknown creates are never guessed or replayed. An unknown send can be
  explicitly reconciled only against a matching bound automation input on
  the assigned session's current route (bounded history read); lack of a match
  leaves it unknown. A dispatch accepted into a Host queue is not durable
  execution or delivery. The DB records the receipt, not an invented Turn.
  After Host restart, check actual state/history before deciding to continue
  work. Logical retirement does not kill an already running Host Turn.
- Ledger Task/Report/Memory search/page is bounded lexical search with date, scope and stable pagination. History retrieval uses FTS lexical relevance, explicit model-supplied synonyms in aliases, date and original-source references; no embedding service is configured or silently substituted. The rule snapshot sent to a Worker is bounded and discloses
  truncation. A Worker can query its current global or task-scoped rules.
  Remembered data and Task history are not a replacement for real-time checks
  or for the Host's own conversation history. Forgetting a note removes its
  effective value, not the originating chat transcript.
- Ordinary progress reports update the ledger without triggering another
  Router Turn. Important reports produce an individual notification; this
  prototype does not coalesce bursts of completion notifications. For a real
  high-frequency always-on deployment, measure live-model token/latency and
  consider bounded notification batching if warranted.
- Full semantic correctness, a multi-day production soak, external triggers,
  remote panels and interactive Windows/macOS behavior are not established by
  deterministic workloads or by Linux PTY tests. See [local acceptance](tests/README.md) for the validation scope, commands and known limits.
