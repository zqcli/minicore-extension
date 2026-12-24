# Super-agent unified workspace validation (local only)

Base: zqcli/minicore-extension dev `926169184aed278bd5f85c1d11422347d9d09189`.
Target Host/TUI 0.26.12; no Host/TUI edits, no remote push/CI, no version increment.
All fixtures are generated/synthetic, no user's actual sessions, databases or credentials.
The backend requires genuine real Agent IDs, a bound persistent user root Router Session and
Automation grant scoped to the Router and configured Worker Agents.

## Functionality

- New full-screen workspace chat with right sidebar (Router context/last response, task counts,
  Worker/Helper observations), no independent native Session list, F2 existing task board,
  F6 returns to the native TUI. Local authenticated loopback IPC only.
- Router default excludes read/write/bash/edit/apply_patch. Native persistent Session,
  model, tools, compaction, usage and approvals remain the Host's responsibility.
- Durable FIFO input/reply IDs, multiple replies per input, independent publication before final,
  claimed-user authorization, same-turn reply required before handled, report/helper no
  authorization, unknown receipt/restart not blindly replayed, coalesced idle wake.
- Worker report is bound to actual delivered assignment revision; stale report or old
  transport failure cannot overwrite changed task. Helper uses real verified native create
  receipt and child-origin result; even a missed claim is reconciled by bounded actual
  history. A chart or sidebar state is not proof of external execution.
- Public chat recall indexed by genuine message/reply_to, separate from current-route Host
  recall. Current claimed Turn excluded. No internal report notice in public chat index.
  FTS5 derived projection includes lexical Han ngrams, aliases, timestamps and exact source IDs.

## Final independent acceptance

| Test | Result |
|---|---|
| Actual Host 0.26.12, actual Extension+IPC, deterministic local SSE | 69 user inputs, 75 independent public replies, 74 user/report/helper events handled; no duplicated rows; 4 Worker roots in parallel, reports D/B/C/A; late native Helper in distinct Turn, skipped initial inbox claim recovered, precisely linked reply; unauthorized input/report/helper attempts rejected; old Worker report did not cover current revision; SIGKILL claimed unknown and never-started pending recovered |
| Real TUI 0.26.12 embedded Host / actual backend / actual IPC / deterministic SSE | 4 keyboard inputs, 5 independent visible replies; 2 while busy; F2 Board, F6 native and resume. Separate 4-input/5-reply real keyboard task/dispatch/acceptance/scope memory test: correct human message IDs, report may not accept task, human acceptance reached Done, Project A memory retrieved; F6 > /sessions filter actual [auto:superagent] Worker ID > native transcript > Ctrl+E Full View passed |
| Real TUI + separate actual local IPC with synthetic state/evidence (display and keyboard fixture) | 8 initial inputs, 4 replies, Chinese multiline paste; draft survives F2 and F6 workspace; 156/48 resize; 50 consecutive keyboard messages in 3.052s without waiting for Router, all 50 correctly committed; revised native-style layout, wheel scroll, history anchor + 2 late replies, Chinese two-line draft, F2 and resize retention, Ctrl+G latest |
| Project / Task board navigation | 50,003 scopes / 100,002 tasks, real SQLite, 500 interactions each. Project/task deep-page p95 11.3/13.1ms; 100K literal task search 160.9ms. Real TUI same-name insertion then resize preserved selected ID; read-only DB |
| Old 10K extension process load (synthetic Host) | 8 concurrent clients; 81 Worker sessions, 80 ready notices, 12 duplicate reports, one unknown receipt, reconciled exact correlation, no unintended resend |
| Old 10K SQLite mixed load | 2,625 assignments, 12,625 reports, 7,750 effects; 527 duplicate calls / 125 stale reports; 256/256 literal queries; integrity ok |
| Old native Host/TUI suite | 30/90/180-day seeded native history cold/warm/cached, real restart and compaction, active branch change (not stale), interrupted rebuild, genuine partial/failed output, giant >768KiB record coverage gap, old 52-question native retrieval 86/86 unchanged exact outputs, prior native helper after child reclamation+compact+restart, real TUI board launcher/50K PTY |
| Unit suite | 61/61 on the frozen revised native-style workspace. Includes storage/recall/authorization/IPC/board/UI and stale revision tests |

Actual Host high-frequency IPC submit p50 0.439ms / p95 1.154ms (local tmpfs);
first independent bubble appeared 55.617ms after script release, not real model latency.
Old 10K process test took 11.458s; mixed store took 37.985s; concurrent fixture and hardware
variance mean these are not controlled before/after SLA measurements.

## 30 / 90 / 180-day public chat horizon (75 inputs/day)

Prior independently frozen model query plans + archived adaptive rewrites, at most ten merged
evidence episodes per question. The original oracle is scored independently; no fresh model answer
inference in this replay. Simulated calendar labels are not real elapsed months.

| Horizon | Input pairs / visible messages | Full required source top-10 | Cold FTS | Warm query p95 |
|---|---:|---:|---:|---:|
| 30d | 2,250 / 4,500 | 41/42 | 1.46s | 15.7ms |
| 90d | 6,750 / 13,500 | 72/72 | 3.59s | 58.7ms |
| 180d | 13,500 / 27,000 | 72/72 | 7.48s | 100.3ms |

The 30-day remaining missing source is Q50, not concealed; any-source 42/42.
27,000 visible message UI history also tested: 50 at startup, 100 after paging, then 102 after two incoming replies; message-ID scroll anchor retained. Reopen/rebuild, late reply to old input, exact message fetch, current-Turn exclusion,
literal scope, pagination and incremental append passed. No answer correctness or abstention
accuracy claimed from retrieval alone. Previous historical blind answer score is unchanged, not
a new live-model result. No embedding service used. Prior real Host test scores are distinct.

Production lines (non-test Python, `wc -l`): dev 2,101 → final 4,221 (+2,120). The initial unified workspace was 4,064; native-style UI redesign adds 157 lines. The net additions consist of board/Windows +324, backend +358, store +118, chat store/IPC +396, public recall +211 and chat UI +713. Full original deterministic `tests/run_local.py` passed on the earlier UI, then final UI/real TUI and all unit tests were rerun. No unused implementation or test data shipped as runtime.

## Limitations

- Actual Windows and macOS interactive hardware was not available. GUI captures were rendered from real Linux TUI ANSI output, not mockups. Native-style references from 0.26.12 user block, composer and theme source. The Windows branch uses
  native Console VT + ASCII chrome, avoids Windows-curses/PDCurses mixed screen buffers.
  Windows console mode/ConPTY behavior was checked by mocks and real Linux embedded TUI
  rendering, not a Windows physical reproduction. Real terminal flood of 450+ keyboard
  events in one os.write exceeds Host/TUI PTY input queue and can produce its explicit
  Queue full warning; ordinary rapid Enter and durable IPC queues tested separately.
- Host executes one Turn per Session; input can be durably accepted while busy but a model
  cannot process it until its next check/idle wake. Public messages publish complete tool
  payloads, not hidden reasoning/token-by-token final streaming.
- Worker states distinguished from Host runtime and receipts. Helper observability only from
  linked verified native receipt/results; full native child transcript and approvals remain
  original TUI. Automation cannot query overall usage; display unavailable rather than
  inventing totals. Remote TUI has no local PTY panel. Full Thread/subscription model is
  not implemented yet; one public conversation is the supported source.
- True live natural-language model behavior, OS-level sandboxing, external side effects,
  actual multi-month operation, and cross-lingual zero-overlap recall are not proven by these tests.
  Internal local IPC token is not isolation from hostile processes running under the same OS user.

## Reproduce

Use a disposable data root. See README and tests/README.md for baseline fixtures.

```sh
python3 -m unittest discover -v
python3 tests/chat/recall_horizon.py --output /tmp/chat-horizon.json
python3 tests/board_navigation_benchmark.py
python3 example/check_board.py
python3 tests/acceptance/rpc_load.py --count 10000
python3 tests/acceptance/storage_load.py --count 10000 --threads 12
python3 tests/acceptance/edges.py
python3 tests/acceptance/reload.py
python3 tests/chat/effect_revision.py
python3 tests/chat/real_chat.py --help
python3 tests/chat/real_chat_tui.py --help
python3 tests/chat/real_chat_tui_actions.py --help
python3 tests/chat/ui_tui.py /absolute/path/minicore-tui /tmp/chat-ui-captures
```

Raw captures/results may be included separately in the delivery evidence bundle; never commit
fixture database files, user data, screenshots or access tokens into the project.
