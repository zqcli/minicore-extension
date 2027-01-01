# Native primary Worker teams: isolated engineering pressure evidence

**Binaries:** Host 0.28.1 SHA256 `d1c14599591fc8eb9f90d7031afbb7515b34b62cf892b3d29b848a546e78d1fa`, Extension SHA256 `b8fb2bc5a6c7ac374c205a6efcf62faf6693506580b48fe328aa37ee14ff2de7`. The actual shipped Chinese roles were installed and checked against the model request, including native Host/system/subagent text. This is **real Host/Extension/SQLite/native tools/IPC with a local deterministic inference script, not a model-quality benchmark**. No external account, production configuration, network API or real personal data is used.

## Reproduction

With the final binaries and stock configuration available, from the extension package:

```sh
python tests/fixtures/primary_worker_pressure.py \
  --stock /abs/host/example-config --host /abs/minicore-host \
  --extension /abs/minicore-ext-superagent \
  --waves 10 --parallel 3 --reuse 2
python tests/fixtures/primary_worker_pressure.py \
  --stock /abs/host/example-config --host /abs/minicore-host \
  --extension /abs/minicore-ext-superagent --capacity-only
```

The isolated test uses actual Host native admission; stock max active delegations is 12, max depth 4, observed simultaneous primary count 3. Each wave starts three business Tasks and three independent ordinary questions, plus an independent taskless Helper; one follow-up asks the Router to steer the correct running primary. Both projects have distinct actual stored scopes (work/personal), actual distinct primary Agent profiles, and separate Sessions. Only the two synthetic project directory records are seeded; actual assignments, user messages, progress, reports and replies all go through the product. These are non-writing Agent configurations (no business filesystem tools); scope verification is not an OS sandbox test.

Every running primary emits progress, starts two Host-native memory-mode Members (no formal Superagent tools), exchanges four primary→member, four member→primary and two sibling↔sibling accepted sends, waits for actual native child completion messages, sends one real native follow-up to the Router, and submits exactly one ready report. The Router publishes the report on the proper origin. A different-team send is deliberately attempted in each qualifying wave; its destination does not receive the disallowed marker. The test checks complete actual Worker/Member model requests for other Task canaries and unrelated raw owner-private data. The two primary Agent profiles use the configured default model; **model/reasoning override is tested separately, not measured here**.

Two subsequent continuations explicitly address one Task and reuse its native persistent primary Session with different actual delegation IDs and Turn IDs. New member aliases are unique each Turn (the Host correctly rejects aliases still bound to earlier Sessions). Reuse is not an automatic model resume policy. Finally a real SIGKILL interrupts a primary after its progress was written; restarting against the same isolated data preserves that exact Report, task/input/exec linkage and an unknown/running last-observed execution, without duplicate dispatch or fake final. An unrelated new Project Task/ordinary question/Helper complete afterward. The interrupted Task is deliberately not replayed; the fixture does not assert that external side effects or old model processes resume automatically.

## Full successful repeat (stress-confirmed.log)

|Actual category|Count|
|---|---:|
|New project Tasks in 10 waves|30|
|Additional interrupted and post-restart Task|2|
|Successful primary executions (including 2 continuations)|33|
|Ready reports, all by primary|33|
|Native memory Members, real Session mode and completion verified|66|
|Native send acceptances, recipient model-bound marker verified|374|
|Primary→Member / Member→Primary / sibling|132 / 132 / 66|
|Primary→Router / Router→Primary|33 / 11|
|Cross-team member sends rejected|10|
|Ordinary questions / independent Helpers|31 / 11|
|User inputs / public final replies|87 / 86 (one deliberately interrupted)|
|Wrong/duplicate published replies; child formal assignments|0 / 0|
|Provider requests / issued tools|1205 / 1045|

Elapsed 52.612s; per-wave durations recorded in raw log. In this local run, no actual LLM inference latency or remote network cost is included.

|Latency (ms)|P50|P95|
|---|---:|---:|
|Durable IPC ingress|7.05|18.24|
|Project original event→public final|3507|5715|
|Ordinary question original event→public final|855|2627|
|One-shot Helper original event→public final|1976|3809|
|Explicit steer original event→ack reply|318|826|

The separate capacity run sets real Host `max_active_delegations=2` (a primary and one live memory member). The next member creation is rejected by Host with code 3103 / SESSION_BUSY / "active delegation limit reached", existing member completes, and the primary writes only progress + paused. The Task remains in progress, and the public response says no usable final report rather than creating a fake ready report.

## Failed attempts are preserved

- `fixture-initial-correlation-failure.log`: scripted routing initially assumed the last model-bound message was a tool result. Real asynchronous native user inputs arrived after it. Corrected the **fixture** to correlate new results by actual tool_call_id (Host recorded accepted dispatches; no receipt fabrication).
- `fixture-member-native-tool-failure.log`: initial assertion incorrectly excluded Host's built-in find_history; corrected to require agent and forbid Superagent business tools.
- `fixture-reused-alias-failure.log`: Host correctly rejected a reused native member alias on same persistent primary's next Turn (3204). Fixture now uses distinct per-episode aliases without disabling Host identity checks.
- `stress-preliminary.log`: full 32-Task pressure passed, elapsed 53.607s, 1216 model requests.
- `stress-intermittent-failure.log`: following repeat, after three complete waves, received one real model-facing Extension REQUEST_FAILED / "record unavailable" during wave 4. Initial capture only provides last interleaved tool list, not exact failing source. The cause was **not** established; no production code change, broad catch, automatic retry or relaxation was applied. Two subsequent instrumented full repeats each completed all 10 waves + continuation + restart, with diagnostic capture now capable of recording actual failing tool/role/args and scoped synthetic ledger rows. The observed failure did not recur; do not interpret passing repeats as proof it cannot recur.

## Last full repeat and native memory-retention readback (stress-retention.log)

The third successful complete pressure run again handled 32 Tasks, 33 successful primary executions, 66 completed memory Members, 374 accepted native sends, 10 denied cross-team sends, and 86/86 expected final replies, with 1203 actual provider requests in 72.752s on the shared machine. Ingress P50/P95 11.62/30.93ms; project source→reply P50/P95 6.116/10.296s; ordinary question .638/3.475s; Helper 2.196/6.466s; steer .538/1.796s. Machine load and the scripted provider are not representative of real LLM latency.

Before SIGKILL the Host had created 64 distinct member memory Sessions and 10 Helper memory Sessions. Its operator `session.get` readback across all 74 actual IDs proved 64 retained, 10 reclaimed with AGENT_SESSION_NOT_FOUND (8 Members, 2 Helpers), consistent with the stock finite idle Memory-retention budget of 64. Assertions never force-close an unrelated Session or count a failed lookup as successful disposal absent the specific Host fault. Memory-mode does not mean immediate physical deletion at completion; the native Host manages bounded idle retention. The pressure confirms native completion and separate child identity, not permanent child archival. This scripted test deliberately uses step-wise milestones and an abrupt actual Host crash; it does not validate hours of real model reasoning, autonomous planning quality, real LLM memory compaction, or real external side effects. No code-level single-owner policy is inferred from the scripted role contract.
