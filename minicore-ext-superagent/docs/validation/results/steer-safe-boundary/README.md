# Native steer: admission vs actual model visibility

Observed with the unmodified local frozen **Host 0.28.1** binary SHA256
`d1c14599591fc8eb9f90d7031afbb7515b34b62cf892b3d29b848a546e78d1fa`
and Extension binary
`b8fb2bc5a6c7ac374c205a6efcf62faf6693506580b48fe328aa37ee14ff2de7`.
The only replacement is local scripted SSE inference; no paid provider, real
account, simulated runtime, or generated native receipt. This two-project
experiment complements (does not replace) the separate 10+ simultaneous Task
pressure test. All peer sends use `steer`, including replies with the actual
native `in_reply_to` message ID.

Run `python tests/fixtures/steer_safe_boundary.py --host … --extension …
--stock … --burst 10`. Two real Bash tools write only marker files in a
fresh isolated workspace and wait for an explicit release. The Worker and
its two members use native `ask`; the synthetic local Operator accepts only
the fixture's exact calls. Router uses the restricted existing auto profile.
A first smoke rejected a Bash-capable auto Worker with the correct existing
`unbounded auto Worker; use native ask` error, before dispatch. The fixture
was corrected to use the real approval path; there was no product change.
The subsequent 4-message smoke and full 20-message burst both passed.

## Observed outcomes (full burst)

- P and sibling B each sent 10 unique requests into memory member A's actual
  ongoing Bash, all accepted with receipt queue `next-step`; neither any
  original request nor its model input appeared before A's tool release.
  Accepted order and bound history positions were monotonic within each
  sender's ordered burst; no global inter-sender order is assumed. All 20
  bound in the original delegated Turn. A responded with 20 independently
  correlated native steers.
- P's real Bash was held while B and Router sent four more requests. A's
  ten replies to P and ten replies to B were accepted while P's Bash and
  B's real provider request were respectively held, but not yet bound or
  seen. All drained after the respective releases. A/B/P/R native request
  and reply directions were verified against source, receiver, actual native
  MessageID, and recipient's provider Input Context.
- 51 accepted/bound/distinct provider-visible steers = 26 requests + 25
  exact correlated replies (one idle boundary, below); no duplicate/lost
  admitted message or cross-task unauthorized delivery. 53 real, local,
  exact synthetic Operator approvals exercised the ask policy.
- Two formal Tasks, Assignments, Executions and ready Reports. The same
  fixture database after clean shutdown has exactly four actual user
  input rows, four corresponding public answers (two receipts and two
  formal report answers), and two handled internal result triggers. The
  51 native collaboration messages did not create business Tasks or public
  user messages.
- Cross-project native send from active P to F was rejected by the existing
  entrusted-context check; no native accepted/bound event. Explicit idle
  persistent F received an ordinary steer with receipt queue `next-step`,
  **bound to a new Turn**, not the old completed delegation. Its model saw
  the request, but a native reply tool was denied `no unique active execution
  for session`. This is a current permission/lifecycle boundary, not a
  dropped accepted input or a new formal assignment; steer does not itself
  promise a reply. No product restriction was weakened to pass the test.

## Timing

The clock is Python monotonic milliseconds in one process: issuance just
before emitting the scripted model's tool call, actual Host event observed
by the dedicated stdio reader, next actual sender provider request with the
ACK, and first actual recipient provider request containing the input.
Event observation and model callbacks travel on distinct asynchronous paths;
a receiver can see an input before the observer reads its bound event.
This is not a direct internal Host timestamp or a real-model latency
benchmark. Ask timings include the test Operator approval; actual humans
may wait arbitrarily longer. The deliberately held barriers/selective
release introduce waits; don't interpret them as Host's intrinsic delay.
Nearest-rank p95/p99; small sample, not population percentiles.

| Sample / elapsed ms | p50 | p95 | p99 | max |
| --- | ---: | ---: | ---: | ---: |
| all 51 issue → observed native accepted | 41.057 | 87.224 | 166.819 | 166.819 |
| all 51 issue → sender ACK visible at model | 49.125 | 110.885 | 169.828 | 169.828 |
| 20 questions to held member A: issue → observed bound | 1205.249 | 1410.227 | 1412.221 | 1412.221 |
| 20 questions to A: issue → recipient model | 1194.583 | 1409.668 | 1411.628 | 1411.628 |
| A actual gate release → recipient model | 37.256 | 37.331 | 37.336 | 37.336 |
| 20 questions to A: issue → correlated reply at original sender model | 2170.977 | 2373.620 | 2408.940 | 2408.940 |

Actual Bash tool intervals observed: A 1460.795 ms, P 1622.620 ms.
Raw `burst20.json` includes native accepted/bound events, original IDs,
recipient model input metadata, all wire clocks, actual tool start/finish,
approval observations and the verified ledger. `smoke4.json` is an earlier
four-message smoke of the same native boundary test.

The raw native Host timestamps give a second, independent estimate of queue
waiting (`message.accepted.data.received_at` → `message.bound.data.recorded_at`;
not affected by the observer reader's latency). These intentionally gated
intervals were:

| Native wait / ms | n | p50 | p95 | p99 | max |
| --- | ---: | ---: | ---: | ---: | ---: |
| all | 51 | 868.910 | 1467.323 | 1543.528 | 1543.528 |
| held member A's incoming questions | 20 | 1136.703 | 1347.129 | 1363.584 | 1363.584 |
| B's incoming replies during held provider request | 10 | 696.965 | 932.928 | 932.928 | 932.928 |
| primary P's incoming questions during Bash | 4 | 1444.526 | 1528.911 | 1528.911 | 1528.911 |

Selected original diagnostic records in `idle-router-native-events.json`
also establish the idle Router case, different from the idle Worker case:
Router's preceding Turn finished at 00:59:45.827021962 UTC. The primary's
steer was accepted at 00:59:46.565002467; the new Router Turn began at
00:59:46.577322967 (12.32ms later) and bound the exact message. Its actual
model received and sent the correlated native reply, without manufacturing a
public user input or public answer. No new formal Assignment was created.
The diagnostic file contains only four records from this synthetic run,
not the full temporary Host log.

## Final observer-fix binary regression

The final extension SHA256
`d997842c37d6820fcf26b09672c0b009a45ebdba8db9027a70d8f3fb43dc0c81`
and same exact Host were rerun through this full 20-burst fixture **after**
the large exclusive workload. Exit 0: all 51 native steers, 25 exact
correlated replies, no loss/duplicates, per-sender accepted/bound FIFO,
original active Turns, real Bash barriers and separate held-model boundary,
cross-task deny, explicit idle Worker denied collaboration tool, actual
terminal idle Turn and exact ledger/public reply checks passed. The
strictly checked idle ordinary Turn differs from the old completed Turn.
Raw `final-d997.json` is the actual response, not reconstructed from the
earlier binary. This was an ordinary functional regression, potentially
concurrent with other functional tests, not an improvement comparison or
a new exclusive-machine latency benchmark. Observed sender model ACK
p50/p95 38.359/79.994ms; burst issue→model p50/p95 957.590/1155.315ms;
actual release→model p50/p95 11.634/11.687ms, request→correlated reply
p50/p95 1810.394/2006.905ms.
