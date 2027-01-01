# Direct Extension dispatch: native acceptance

The pinned source builds use Host production commit `7013698` and Extension
production commit `0e45589` (same v0.28.0 version; local-only branches).
Tests run real executables, native Host approval and delegation lifecycles,
actual Extension SQLite ledger/IPC and isolated, synthetic, scripted provider
responses. No remote accounts, actual personal data, or scored LLM inference.

* `before-settlement-fix.json`: baseline 24 distinct cases, 25 attempts
  including a corrected Host-close fixture assertion, 23 distinct passing.
  The real corrected-evidence failure was a redundant Router wake caused by
  completed execution with native result delivery still pending. The six
  unchanged-binary repeats found one more failure (2/7 across original and
  repeats, not a general failure-rate estimate). Preserve both observations.
* `final.json`: **30/30 attempts passed**, 24 distinct scenarios plus six
  additional corrected-result repetitions; corrected evidence result 7/7
  single Router wakes, one final response and no stale answer. Pre/post binary
  hashes match exactly. Both original results and the fix are separately
  traceable.

## Key production boundaries

- Actual Worker and Helper launched with two Router dispatch ToolCalls and
  zero model-generated native create/delegate follow-ups; four launches used
  four calls and preserved all 12/12 directed peer deliveries. These are
  structural ToolCall counts, not measured real-model token savings.
- Host delegation origin equals the actual dispatch invocation, with the
  precise task/session identity retained. Business replay returns the same
  execution and native task message ID. A real accepted callback response
  intentionally dropped by a test relay was reconciled through native events,
  without duplicate delegation.
- The native callback rejects duplicate/forged/completed invocation references
  and the old operator-only `session.delegate` method for Automation.
  Router attempts to bypass business scope via raw native create/delegate
  are refused; inspect, send, wait, and exact control remain real primitives.
- Actual Operator denies the one dispatch approval: zero assignment/execution
  records or new Worker Sessions. Actual allow-once: one native delegation,
  zero second native approval requests. Actual target closed before admission:
  definite rejection, one unchanged receipt upon replay, no native launch.
  Controlled pause before real callback admission retained original queued
  Stop semantics without relying on a removed model/API gap.
- Persistent Worker Session reuse retains distinct delegation and Turn IDs;
  native intake/reopen covers 100/100, fixed maintenance, interruption,
  direct/stale publication, authorized knowledge mutations and native scoped
  vector indexing regressions pass. The original close-fixture mistake was an
  asynchronous Host state assertion, not a production failure; the corrected
  result-settlement race was a real production issue.

Example local commands from plugin root (both binaries and stock config
must be from the exact compatible Host+Extension source pair):

```bash
h=(--host "$HOST_BIN" --stock "$HOST_CHECKOUT/example-config" --extension "$EXT_BIN")
python tests/fixtures/host_executor_e2e.py "${h[@]}"
python tests/fixtures/host_executor_e2e.py "${h[@]}" --callback-fence
python tests/fixtures/host_executor_e2e.py "${h[@]}" --drop-reply
python tests/fixtures/host_executor_e2e.py "${h[@]}" --queued-stop
python tests/fixtures/host_executor_e2e.py "${h[@]}" --closed-target
python tests/fixtures/host_executor_e2e.py "${h[@]}" --reuse
python tests/fixtures/host_executor_e2e.py "${h[@]}" --matrix
python tests/fixtures/direct_dispatch_approval.py "${h[@]}" --decision both
python tests/fixtures/next_version_primitives.py "${h[@]}"
python tests/fixtures/next_version_delivery.py "${h[@]}" --case all
python tests/fixtures/next_version_maintenance.py "${h[@]}"
python tests/fixtures/next_version_interrupt.py "${h[@]}"
python tests/fixtures/native_host.py "${h[@]}" --count 100
```

This dataset does not certify live model routing behavior, semantic recall
quality, real Windows/ConPTY or macOS behavior, or an embedded UI rebuilt
against the new Host. Existing standalone PTY and Rust gate results are
reported separately by the integration lead, not counted here.
