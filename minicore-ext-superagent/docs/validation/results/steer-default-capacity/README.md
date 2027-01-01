# Stock 12-slot Host capacity and fully correlated steers

Actual frozen MiniCore Host 0.28.1 release-equivalent f156b48 /
56b51eb547e5c84314366f63ee76149053c3d924, Extension production 91db424
plus role text 578faf3. No production code was changed for this test.

Two fresh isolated native runs passed. Each proved ten simultaneously live
business Task primary Worker Turn identities, two simultaneously live
native memory members, and the actual Host admission ceiling. The stock
config was unchanged at capacity 12; the real Host rejection log confirms
both current active and effective capacity are 12. The 13th delegation
was refused as SESSION_BUSY 3103. The ten existing main Turns and two
children were still alive after refusal. Cross-team unauthorized child
send was also rejected. Precise cancellation of A left ten native primary
Turns plus still-working member B; a distinct native creation of C was
then actually admitted, bringing the live total back to 12. No helper
occupied a hidden slot.

Each run exchanged **72 actual steer messages / 36 request-reply pairs**.
Each of ten primary Workers sent three independent messages to Router,
each with a native in_reply_to response; each of three members sent two
requests to its own primary and received two exact replies. Their native
accepted receipts, message.accepted and message.bound observations,
sender/target Session identities, message IDs, steer mode, reply link,
and recipient actual provider input are checked. Every accepted/bound
message occurs exactly once. Within the same target, actual native input
history position and queue order agree (all 14 targets, 30 Router inputs
in order); there is no global FIFO guarantee across different targets.
Each actual Worker/member input excludes all unrelated task and owner raw
private canaries. Each primary generated exactly one ready report and one
public final directed to the correct originating event with its own report;
there are ten Task/Assignment/Execution rows and no business rows for child
members.

Raw event/receipt/prompt provenance and clock samples, including exact
in_reply_to and actual Turn IDs, are recorded in run-1.json and run-2.json.
Clocks are distinct:

- issue -> ACK: simulated provider emits its real native tool-call request
  until the *sender's next actual model request* observes the accepted
  receipt, not the pure transport RPC duration.
- issue -> recipient: until actual recipient model request contains the
  native agent message, not just admission to inbox.
- Native accepted -> bound: authoritative Host event timestamps for
  acceptance and actual input insertion into the destination Turn.
- Full round trip: issue of the first send until actual provider input
  includes the reply linked by in_reply_to to that exact message.
- Sender ACK observation -> destination input can be negative. In each run
  the destination observed four messages before the sender's next model
  request observed the ACK, which is valid asynchronous behavior, not
  negative network latency.

| ms | Run 1 p50 / p95 / p99 | Run 2 p50 / p95 / p99 |
|---|---:|---:|
| Issue to sender-observed ACK (n=72 each) | 122.37 / 197.71 / 242.28 | 102.14 / 365.12 / 489.16 |
| Issue to actual recipient input (n=72 each) | 205.31 / 368.23 / 396.91 | 186.00 / 499.42 / 505.12 |
| Native accepted to bound (n=72 each) | 99.26 / 228.35 / 252.07 | 80.84 / 190.03 / 241.88 |
| Request to actual correlated reply (n=36 each) | 533.96 / 3564.97 / 3713.22 | 419.27 / 3100.87 / 3162.62 |

Nearest rank p95/p99; at these sample sizes p99 is the maximum. The
single Router serially handles its replies and is responsible for most of
the observed tail. These are Linux local scripted-inference measurements,
not real LLM latency or correctness; the correlated request/reply marker
is protocol evidence, not a semantic reasoning benchmark. Long work in
an actual model or tool can delay its next safe boundary. This test does
not imply a wall-clock delivery guarantee.

Three initial unsuccessful fixture attempts remain in diagnostics.json.
The first used an incorrect optional InputContext sender assumption; the
second artificially flooded inspect turns while waiting for orchestration
and observed real compaction, subscription resync and a missing active
Turn at snapshot; the third saw the true capacity refusal and cross-team
refusal but did not recognize the latter's plain denial format. The final
controlled fixture waits at known in-flight inference and actual message
or phase boundaries instead of generating idle inspect traffic. No
production change, artificial limit change or test bypass. Post-run p99,
FIFO, runtime rejection diagnostic and exact report linkage were
independently recomputed from preserved native traces and isolated actual
DB rows, then included as explicit assertions in the checked-in fixture.

Reproduce from plugin root:

```sh
python -B tests/fixtures/steer_default_capacity.py \
  --host "$HOST_BIN" --extension "$EXT_BIN" \
  --stock "$HOST_CHECKOUT/example-config"
```
