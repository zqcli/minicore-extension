# All-steer native Worker-team scale and timing

Frozen Host 0.28.1 SHA256 `d1c14599591fc8eb9f90d7031afbb7515b34b62cf892b3d29b848a546e78d1fa`; frozen Extension SHA256 `b8fb2bc5a6c7ac374c205a6efcf62faf6693506580b48fe328aa37ee14ff2de7`. Tests run real local native Host, Extension, SQLite, Host operator subscriptions and authenticated Extension IPC, with **deterministic loopback scripted inference only**. No real account, paid provider, private data or workspace writes; project directory rows alone are synthetic seed metadata. The configured test-only native delegation capacity is 40 (stock Host default 12; process-extension concurrency remains stock default 4), because ten primary Workers and twenty subordinate Memory agents genuinely overlap. The earlier independent stock-capacity test covers default admission separately. No production defaults or source changed by this lane.

## Actual scale and long-session results so far

```sh
TMPDIR=/private/disposable/test-disk python tests/fixtures/primary_worker_steer_scale.py \
  --stock /abs/host/example-config --host /abs/frozen-minicore-host \
  --extension /abs/frozen-minicore-ext-superagent --waves 7 --parallel 10 \
  --reuse 2 --capacity 40 --output /private/result-folder
```

Each wave submits 10 actual tasks plus ordinary questions and one independent Helper, waits for ten real active primary native Turn IDs inside a common provider gate, creates two Memory member Sessions per primary (observes actual native current-team provenance and active state before release), sends four scoped check/correction messages and requests to other members, and sends a concrete owner-requested correction to each active primary. Recipients parse the actual model-bound request to compute a short response with exact native `in_reply_to`, same source/target and latest scope constraints. Work requests require no push; personal requests require comparison only, no external contact. Primary verifies both members' real native completion and latest revision, submits one formal ready report; Router retrieves actual authoritative report summary and publishes it to the correct original event. Native automatic completion notices are separate from **all explicit agent.send mode=steer**.

| Run | Actual result |
|---|---|
| Two-team initial smoke | 28 complete sends/14 replies; fixture initially misidentified old history in deliberate same-session continuation as wrong destination. Corrected fixture to recognize previously seen identical native IDs/body in same root Task physical Session only. |
| Two-team + continuation + real SIGKILL restart smoke | All four successful primary episodes, 56 native accepted and consumed sends; operator observer lacked one bound event, so 55/56 exact observation subset but all 56 actual diagnostic-bound/model-visible. Earlier preliminary fixture mistakenly made observer completeness a business gate. Observation and actual delivery are now counted separately. |
| Stock 128k context first 7×10 arm | Three waves completed (30 formal ready); 35 Tasks created. The stock Host automatically requested compaction and the original deterministic provider had no text-only summarization behavior, producing 14 real 3702 compaction failures. Run stopped without claiming complete score; native timeline/ledger checkpoint retained. |
| Stock 128k context with actual text-only stock compaction request handler | Six full 10-primary waves completed, 70 total distinct Tasks created. Native live peak recorded 31 delegations including transient Helper. All three actual automatic compaction jobs completed (4 provider summary calls, one job contained two); no larger context or production default change. Seventh wave reached real 10 primaries +20 members and committed progress but 10 owner correction inputs remained unclaimed pending after the actual Router's empty inbox/finished Turn. Script's model gates timed out at 90s without fabricating a report. This is a **material sustained wake/observation failure**, not a green 70-Task run. Prior exact evidence and subsequent investigation are retained. |

## Timing: completed/accepted subsets, second sustained arm

All **880 attempted explicit sends had actual native accepted receipts**; 840 also had native bound evidence and actual destination model message with exact sender/native message ID and 420 actual correlated responses. Forty accepted primary→member sends in the last wave remained behind the deliberate model-step gate, waiting for the owner's corrections; they were not model-observed and cannot be classified as lost. Wrong destinations, unmatched **completed** responses, duplicate native acceptance/bound and per-pair order errors: zero in the observed complete subset. Actual operator message/ToolFinished observations fully cover the 840 consumed messages; this does not imply the Extension's separate internal observation subscription was healthy.

Percentiles (ms, p50 median, p95/p99 nearest rank):

| Metric | n | p50 | p95 | p99 | max |
|---|---:|---:|---:|---:|---:|
| Provider emitted send → precise Host accepted received_at | 880 | 432.662 | 740.668 | 987.271 | 1059.736 |
| Provider emitted send → actual Host tool finished | 840 | 443.477 | 746.023 | 987.545 | 1060.355 |
| Provider emitted send → sender next provider observed ACK | 840 | 455.264 | 780.394 | 1057.202 | 1726.865 |
| Host accepted → precise target bound | 840 | 556.215 | 4707.414 | 5119.265 | 5596.706 |
| Precise bound → actual first target model input | 840 | 16.185 | 75.805 | 132.407 | 1038.956 |
| Emit → actual target first model input | 840 | 1162.207 | 4876.515 | 5314.656 | 5866.913 |
| Original send → correlated response first model input | 420 | 4762.647 | 6438.714 | 7522.690 | 7800.366 |
| Host accepted event → operator wire observation | 840 | 49.757 | 344.175 | 483.577 | 600.218 |

The target model step was held intentionally during team creation, scope corrections and explicit work holds; user-input receipt and Host-native accepted times are distinct; model-delivery and end-to-end response timings **include that intentional waiting** and are not intrinsic transport or real LLM latency. Host received_at/recorded_at and local provider time.time_ns share the VM UTC wall clock; user IPC ingress uses monotonic timing. Signed values are preserved; operator-observer wire delivery delay is measured separately. See `aggregate-confirmed-partial.json` for aggregate, interarrival and same-pair spacing; `timing.json` contains per-direction distributions.

70 actual Host warning events `observation.resync_required` (1503), all connection number 0, had subscription IDs disjoint from the operator trace's two-stage stream. Thus the internal Extension observation flow experienced resync, despite no observed operator-stream resync for the completed messages. This is a significant high-frequency visibility/scheduler finding, not evidence that 840 already delivered messages were somehow lost. Do not solve it by hiding resync, enlarging the queue without measurement, or retrying user operations.

Evidence: each raw `send-evidence.jsonl` record contains actual sender/target Session identities, tool invocation ID, accepted receipt/message ID, recipient actual InputContext and observed body/in_reply_to, native accepted/bound diagnostics, operator observed message/ToolFinished events with wire arrival, and timing. Expected rubric is separate from the model input. Provider outputs are deterministic arithmetic/constraint responses to actual received synthetic text. Independent content review is reported separately, not a real model planning benchmark. Host native memory eviction is separately evidenced from its actual LRU closed_ok events (stock retention64), not a demand to erase all children immediately. No hardware inference benchmark for the owner's 135U is claimed.

## Final corrected candidate: full requested sustained load passes

The unchanged Host d1c14599… and final corrected Extension cef0047 SHA256
`d997842c37d6820fcf26b09672c0b009a45ebdba8db9027a70d8f3fb43dc0c81`
ran the identical seven waves of ten primaries, two same-task continuations,
and real SIGKILL/restart. Actual process **exit 0**. See
`final-cef0047/{summary.json,aggregate-confirmed.json,send-evidence.jsonl,formal-deliveries.json,wake-observation.json}`.

| Category | Observed |
|---|---:|
| Ten-primary waves | 7/7 complete |
| Distinct business Tasks | 72 (70 first Tasks + 1 intentionally interrupted + 1 new after restart) |
| Successful primary executions, ready reports | 73 (including 2 explicit same-Task continuations) |
| Genuine simultaneous active primary Turns / all native delegations | 10 / 31 peak |
| Real native memory child Sessions | 146 |
| Explicit collaboration send, accepted + bound + actual destination model input | 1022/1022 |
| Native in_reply_to request-response pairs | 511/511 |
| Native duplicate acceptance/bound, wrong targets, unmatched completed replies, pair reordering | 0 |
| Expected public final replies | 229/229 (230 original inputs including the deliberately killed execution, no fake final) |
| Ordinary questions / one-shot Helpers / targeted owner steers | 73 / 10 / 73 |
| Actual stock 128k Host compactions | 3 completed jobs / 4 scripted summarizer requests |
| Real successful native memory evictions | 89 (stock idle retention unchanged) |

All actual explicit collaboration tool calls have mode `steer`; their native
acceptance queue is `next-step`. Native delegation initial inputs and automatic
result notifications remain normal Host-owned protocol messages, not mislabeled
explicit Agent sends.

**Wake recovery:** first six corrected waves complete, then actual same-process
authenticated status in seventh wave observes `host_ready=true`,
`observation_ready=false`, `router.observation_error=events.subscribe: Host fault
1501`, `router.error=null` and actual native Router idle, with ten correction
inputs not yet claimed. Those ten inputs subsequently route and deliver, and
all ten tasks complete. The same actual 1501/degraded observer plus healthy
root condition is observed again in both continuation episodes, which complete
on the original persistent Worker Session. The earlier source-independent
baseline-overflow reproduction is a separate direct demonstration of the
original persistent 1501 starvation. The final run still records sixteen
internal Host resync warnings (connection 0); its operator subscribed stream
observed all 1022 accepted/bound/tool-finished messages with zero gaps/resync.
Do not claim that the observer failure is eliminated: the corrected scheduler
continues business work without falsely claiming observation freshness.

Elapsed 211.877s on the 9-logical-CPU cloud VM (starting system load
0.48/0.50/0.79, other timed workloads were paused), 2972 normal scripted
provider requests plus 4 real text-only compaction provider requests,
2684 actual tool calls. 70 first Tasks completed in seven actual overlapping
waves: 19.924, 23.551, 16.363, 24.739, 21.773, 25.336, 25.160s.
No actual LLM response quality or local 135U/NPU performance inferred.

### Corrected-run timing

Same VM wall clock for actual log/event/provider timestamps, monotonic user IPC
ingress; p50 median, p95/p99 nearest rank. Times in milliseconds.

| Metric | n | P50 | P95 | P99 | max |
|---|---:|---:|---:|---:|---:|
| Durable user IPC receipt | 230 | 22.811 | 54.670 | 63.847 | 89.592 |
| Emit → exact Host accepted | 1022 | 133.262 | 411.226 | 620.757 | 726.052 |
| Emit → Host native tool finished | 1022 | 134.976 | 416.303 | 622.617 | 730.372 |
| Emit → sender model next sees actual receipt | 1022 | 175.587 | 715.663 | 1185.880 | 2173.045 |
| Exact acceptance → target Turn bound | 1022 | 326.971 | 4208.772 | 4794.846 | 5098.137 |
| Exact target bound → first model input | 1022 | 19.020 | 101.117 | 1042.147 | 2061.841 |
| Emit → actual first target model input | 1022 | 784.909 | 4443.937 | 4943.300 | 5298.079 |
| Original request emit → response first model input | 511 | 3306.275 | 5441.876 | 6018.209 | 6349.162 |
| Actual accepted event → observer wire | 1022 | 185.887 | 944.263 | 1183.487 | 1345.608 |

There is real queue/step-boundary latency under load. The primary→member
messages and Router correction are deliberately queued while provider requests
are held to prove full overlap, so the largest accepted→bound tail includes
intentional fixture waiting. This is not a pure transport RTT and is not
guaranteed real LLM latency. In 42 cases the receiver's actual next model input
was observed before the sender's next model request saw its native ACK; the
native accepted/finished event times—not sender-model observation—determine
actual transport admission.

| Direction | count | send→native accept P50/P95/P99/max (ms) | target first model input P95 (ms) |
|---|---:|---|---:|
| Main→member | 292 | 87.121 / 179.576 / 299.662 / 325.820 | 4882.958 |
| Member→main | 292 | 173.869 / 372.204 / 423.962 / 478.535 | 1175.344 |
| Member↔member | 292 | 190.474 / 601.441 / 687.878 / 726.052 | 1301.727 |
| Router→main | 73 | 13.772 / 27.845 / 95.275 / 95.275 | 3374.185 |
| Main→Router | 73 | 163.785 / 353.183 / 390.405 / 390.405 | 1222.528 |

Actual primary summaries are retrieved from their authoritative reports before
public replies. All current revisions, arithmetic, native reply references,
scope constraints and originating IDs are checked against the actual receiver
input; previous revisions and unrelated project canaries do not replace current
records. This scripted result is engineering verification of coordination and
data flow, not proof of autonomous model planning or answer quality. Independent
review uses the retained complete actual sends and formal report/reply bodies.
