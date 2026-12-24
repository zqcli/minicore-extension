# Local Super-agent checks

Run from the plugin directory on Linux with Python 3.10+ (stdlib, SQLite FTS5,
Unix PTY and curses; no network/model credentials):

```sh
python3 tests/run_local.py
# Keep structured output in a NEW directory outside the checkout:
python3 tests/run_local.py --output /tmp/superagent-check-001
# Include real Host execution and the real TUI's local extension launcher:
python3 tests/run_local.py --host /absolute/path/minicore-host --tui /absolute/path/minicore-tui
```

The expected native baseline is Host/TUI 0.26.12 (extension protocol v4):
pass compatible binaries explicitly. The standard run has no dependency on
a previously captured dataset, model output, or installed MiniCore user config.
All test databases and generated conversation histories are synthetic; every
native test uses an isolated configuration/data root. Tests create temporary
files and listen only on a local ephemeral port for scripted SSE where needed.
The runner fails on a nonzero exit or a frozen candidate-recall regression.

## Coverage

- Top-level unittest discovery: store, recall index, board.
- 10,000-task mixed SQLite workload; foreign keys, duplicates, current vs retired
  reports, independent scopes, restart integrity.
- Actual extension stdio JSON-RPC against a scripted Host: 10,000 task load,
  interrupted requests/reconciliation, duplicate calls, reload fencing,
  worker isolation and 30-day durable ledger; 180-day paginated ledger and scope
  mismatch checks.
- Actual extension via that same wire boundary: 2,250/6,750/13,500 simulated user
  turns across 30/90/180 days; include source revisions, aliases, conflicting
  names, irrelevant noise, branch replacement, foreign caller rejection and an
  unreadable Host history page. The old 52-question suite's final candidate
  threshold is 41/42 answerable questions, including 3 frozen evidence-based
  follow-up searches. Each newer 90-question horizon requires 72/72 answerable
  questions (all required sources among the final 10 turns).
- Actual 50,000-card board in real 148/48/14-column PTYs; terminal color modes
  and read-only integrity.
- With `--host`: actual native model-turn orchestration, persistent Workers,
  simultaneous work distinct from Router, native memory delegation and
  late/partial results, true compaction/reopen, history branching. The model
  is a deterministic local SSE fixture, **not live LLM inference**.
- With `--tui`: real local PTY launcher invokes the slash command, reads a card
  and uses F6 to return. This launcher fixture is UI-only; Host backend activation
  is covered by the real Host checks.

The deterministic history fixture is generated in memory by
`month/corpus.py`, `month/semantic_questions.py` and `recall/fixtures.py`.
Only the two small, frozen model-selected query plans
(`recall/blind_plans.json`, `recall/fresh_followup_30.json`) need to be
checked in. They contain no answers or raw conversations. Replaying them checks
retrieval, not today's model choice of queries or answer/abstention quality.

## Longer native Host replay

Seed a new isolated data-directory (not a user's session or database);
the script creates it and exercises real Host commands and compaction.
Generate each horizon independently, then run the full native replay suite:

```sh
HOST=/absolute/path/minicore-host
TUI=/absolute/path/minicore-tui
for d in 30 90 180; do
  python3 tests/month/real_host_month.py --host "$HOST" --data-dir "/tmp/sa-seed-$d" --days "$d" --turns 75
done
python3 tests/recall/host_final_suite.py --host "$HOST" --tui "$TUI" \
  --days30 /tmp/sa-seed-30 --days90 /tmp/sa-seed-90 --days180 /tmp/sa-seed-180 \
  --output /tmp/sa-host-results
```

The suite works on copies of the synthetic stores and exercises cold/warm
index builds, reload, native history branches, partial/oversized entries, and
interrupted rebuild. Real recorded timestamps remain actual wall-clock times;
the simulated calendar labels are not evidence that actual months elapsed.
For the time-filter benchmark against a synthetic seed, see
`recall/host_time_perf.py --help`.

## Historical validation archive (optional)

Previous independent model evaluation and diagnostic artifacts were delivered
separately. They are **not required for the default deterministic suite** and
are not source-controlled: full generated JSONL corpora, SQLite/Host data,
captured responses and model answers, logs, ZIPs and screenshots.
The original reports and raw artifacts remain available in that archive.
To check the exact native *prior 52* outputs, add
`--prior52 /absolute/path/host_prior52.synthetic.zip` and
`--prior52-cache /absolute/path/model_query_cache.json` to the suite above.
The original transcript and cache must match. A newly generated session cannot
substitute for the original because Host identities and record positions differ.

To rerun archived semantic scoring, extract the archived evidence and model
answers into their original relative locations in a disposable copy of this
plugin, then run:

```sh
python3 tests/month/corpus.py
python3 tests/month/semantic_questions.py
python3 tests/recall/blind_score.py 30 final_fresh_
python3 tests/recall/blind_score.py 90 final_initial_
python3 tests/recall/blind_score.py 180 final_initial_
```

These commands score **previously recorded** answers, not fresh inference.
The archived independent blind evaluation used separately selected questions,
evidence-only answers and fixed gold criteria, with these results:

| Synthetic horizon | Full source recall (top 10) | Strict attributed answer (answerable) | Correct abstention |
| --- | --- | --- | --- |
| 30 days / 52 prior questions | 41/42 | 37/42 (88.1%) | 10/10 |
| 90 days / 90 new questions | 72/72 | 72/72 | 18/18 |
| 180 days / 90 new questions | 72/72 | 72/72 | 18/18 |

The older strict 90% answer target was **not met**, even though the five missed
cases were factually supported in a separate human review. No live-model
accuracy is claimed by a local deterministic replay. These finite fixtures
do not establish production accuracy, latency/token cost, cross-language
semantic coverage, or Windows/macOS operation. A genuinely new blind
evaluation needs an independent model to choose queries from unseen questions
and another evidence-only model to answer; neither should be shown the oracle.

## Unified chat workspace acceptance

The public chat store and UI tests are part of unittest discovery. For the new independent
message transport, task-revision/Helper association, and actual 0.26.12 Host/TUI integration,
see [REAL_INTEGRATION](chat/REAL_INTEGRATION.md) and [VALIDATION_CHAT](../VALIDATION_CHAT.md).

`python3 tests/chat/recall_horizon.py --output /tmp/chat-horizon.json` generates the previous
30/90/180-day synthetic corpora and replays the frozen independent query plans against the
new public message projection; it uses at most ten merged evidence episodes per query, not
fresh model inference.

`python3 tests/chat/ui_tui.py /absolute/path/minicore-tui /tmp/chat-ui-captures` exercises
actual TUI workspace input/resize, real IPC and synthetic public messages.
For genuine embedded Host + scripted native SSE use `tests/chat/real_chat_tui.py`;
for high-frequency real Host use `tests/chat/real_chat.py`. Both expose command-line help.
