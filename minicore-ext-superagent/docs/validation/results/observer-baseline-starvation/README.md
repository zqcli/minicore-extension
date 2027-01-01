# Independent native observation baseline starvation reproduction

Before fix: actual Host 0.28.1 release-equivalent f156b48 (exact corrected
release Host 56b51eb), updated primary-team Extension 91db424, frozen SHA256
values in before-summary.json. The scripted provider uses only isolated
synthetic data and a tiny native read-only file. An extra real native
profile is explicitly granted for Extension Automation observation, but is
not a formal Superagent Worker. Each operator-created Session performs
64 real read tool calls; no SQLite ledger, claim, Turn, or state is seeded.
No forced resync, injected error, manual wake, or actual user data.

Existing Host-wide state baseline grows with retained completed tool
states. At 6/12/18/24/30/36 persisted actual Sessions, the authorized
operator-state projection reached 935,279 bytes. Actual resync
fault 1503 temporarily left a newly received input pending while native
Router was idle, but recovered by the next 1.5s sample each time.

The separate 48-Session run reached 3,072 actual read tool executions
(3,084 retained tool states including Router), authorized operator
state projection approx. 1,239,539 bytes, and the *real* Host Automation
fault 1501 from events.subscribe. For 11 polls over 19,184 ms, spanning
multiple scheduler intervals, Extension host_ready remained false,
native Router idle with no active Turn, new question state stayed
pending/claim_turn null, priority 1 and no router-wake effect. No response
was presented as complete. Trace before-over-limit.jsonl retains every
status and native-state sample; before-summary.json adds independent
read-only actual ledger verification of priority and absent wake.
The projected size is operator evidence, not an assertion that its JSON
size equals Automation's policy-projected payload; actual fault proves
the baseline limit.

The two first setup attempts failed before workload because the read-only
profile lacked required workspace and because a fixture diagnostic
selected a nonexistent sa_host_effects.id column (actual native_id).
Neither is a product failure; both were corrected before these captures.
The permanent fixture additionally validates the expected outcome and
records binary hashes; it never forces user input handling.

Run against exact compatible Host and Extension binaries:

```sh
python -B tests/fixtures/observer_baseline_repro.py \
  --host "$HOST_BIN" --extension "$EXT_BIN" \
  --stock "$HOST_CHECKOUT/example-config" \
  --keep /tmp/new-private-test-dir --sessions 48 --tools 64 --wave 12 \
  --expect stalled
```

Use --expect answered for a fixed candidate. All model output is scripted;
this is a real native scheduling/observation correctness check, not
language-model inference quality or latency.

## Fixed candidate, actual business workflows while observation degraded

Final production commit cef0047 (root scheduler correction 7d35c40 and
precise live-read-only inspection correction cef0047), SHA256
d997842c37d6820fcf26b09672c0b009a45ebdba8db9027a70d8f3fb43dc0c81; Host
unchanged. A fresh exact 48-session, 3,072-real-read workload with 3,084
retained tool states, projected granted operator-state 1,240,250 bytes,
again reached the real events.subscribe 1501 fault. Unlike the before
build, root host_ready remained true while observation_ready remained
false. The independent P1 question received an accepted actual wake
receipt and one correct answer by the next 1.5s sample; no manual wake.

The same test continued **while actual 1501 remained present**:

- Created two genuine business Tasks and worker delegations; four live
  execution snapshots across initial and continuation/new-task probes.
  The broad active executor projection correctly reported Unknown rather
  than Live. Exact direct live inspect independently matched native
  Session, delegation, running Turn identity and timestamp, and provided
  records_available=false and empty rows, not fabricated active history.
- The wrong Turn on inspect and Stop was denied. Exact A1 native Stop
  was accepted and idempotently replayed, only A1 became cancelled,
  unrelated B1 continued and settled completed/accepted. Cancellation
  has an honest incomplete user reply with no formal ready report.
- Explicit B2 continuation retained B1's persistent primary Session but
  used fresh native delegation, execution and Turn IDs. C1 was a distinct
  Task/Session. Three genuine ready reports each had exactly one
  source-linked public final and genuine terminal record inspection;
  precisely three business Tasks, four executions, no false ready
  report after cancellation. The actual observer remained degraded,
  not falsely restored, even after these successes.

The strict full run passed. after-fixed-business.jsonl retains actual
status samples, exact native state/delegation/inspection, Stop receipt,
report IDs and all final source linkage; after-summary.json gives a
compact machine-readable result. Two intermediate attempts with
7d35c40 are preserved too: root wake succeeded but Extension attempted
terminal-only turn.result during active inspection (real Host 3201,
not a Host bug); a diagnostic-only continuation of that known gap
confirmed exact cancellation and B1 ready result then hit a *fixture*
error trying to mark a cancelled trigger handled without a user-facing
response. The strict final fixture emits the correct honest incomplete
answer instead. Neither intermediate was counted as passing full business
scope. The native Host and actual product code are exercised in all cases;
inference is scripted.

For strict final regression use the same command above with:

```sh
--expect answered --business-probe
```
