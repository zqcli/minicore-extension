# v2.1 local acceptance, 2026-12-31

This is a development result, **not a qualification for release under SPEC §14**. These tests do not call real accounts, hosted reviewers or a leaderboard. Source pins are in `tests/benchmark/manifest.json`. Native Host `d3734d5e10fe35d40692d85d81d1747ad63a0298` and TUI `cad7a856d4c73fe98940963abd41f96a6470278e` are unmodified v0.28.0. Separate actual local Host/Extension from simulated time, seeded histories, scripted model providers, and hosted inference.

## Operator-reproducible entry points

From the extension root, use absolute paths for the two actual binaries and stock configuration (not your installed/private config):

```bash
h=(--host "$HOST_BIN" --stock "$PINNED_HOST_CHECKOUT/example-config" --extension "$EXT_BIN")
python tests/fixtures/native_host.py "${h[@]}"
python tests/fixtures/host_executor_e2e.py "${h[@]}" # add --ask for actual native operator denial
python tests/fixtures/knowledge_native.py "${h[@]}" --approval both
python tests/benchmark/router_burst.py "${h[@]}"
python tests/benchmark/work_volume.py "${h[@]}"
python tests/benchmark/long_horizon.py "${h[@]}"
python tests/benchmark/longmemeval.py "${h[@]}" --cache "$TMPDIR/longmemeval-first3.json"
# Python environment with exact ARE checkout and dependencies; no remote judge or accounts:
PYTHONPATH="$PINNED_ARE_CHECKOUT" "$ARE_PYTHON" tests/benchmark/are_canary.py "${h[@]}"
PYTHONPATH="$PINNED_ARE_CHECKOUT" "$ARE_PYTHON" tests/benchmark/public_catalog.py
# Python test-only pexpect + pyte; actual native TUI (not the standalone UI harness).
python tests/fixtures/embedded_tui.py "${h[@]}" --tui "$TUI_BIN"
```

`longmemeval.py` reads an existing prefix if supplied; omit `--cache` to let its pinned downloader stream through the frozen rows. All integration roots/credentials are generated solely for the test. The fixture explicitly changes AND verifies the already-persisted Router's session settings, not just its agent configuration. Native authorization does not become auto by accident. The first hook configuration placed the scoped hook in global required declaration and incorrectly blocked Host startup; that was fixed in the test setup, held dataset positions unchanged and reran. A distributed user installation is not assumed to inherit settings retroactively.

## What the measurements mean

* **Native busy Router:** Eight submitters send 100 distinct, interleaved test questions while the first provider request is held. All 100 were committed, claimed and made visible under their own origin; 100 unique answer slots, no wrong destination, no duplicate, no spurious Task. Local receipt P95 21.91 ms. Observed scripted reply P50 7.80 s, P95 17.76 s, max 20.15 s. They are distinct clocks: a fast receipt does not mean an immediate answer from a single Router under a burst. Polling at 80 ms resolution can put two events in the same tick. 300 real loopback HTTP provider requests, scripted responses; **not** semantic answer latency/accuracy. This does not measure allocation of a shared real LLM across maintenance and foreground.
* **Worklist:** 200 projects, 30,000 preseeded Tasks (100 open), 365,000 quiet synthetic events. In each run the actual Host and Extension served 100 individual project queries through authenticated IPC with concurrency 8. Only one user message visible; no task/noise injected into Chat. Before/after index+cursor fix `ad2ea0d`: P50 218.49→11.09 ms; P95 590.32→24.89 ms; max 867.12→31.99 ms. On one shared Linux VM; synthetic setup writes are not an end-to-end task creation benchmark.
* **History:** 30/180/365 synthetic days × 100 inputs + 100 replies/day (6,000/36,000/73,000 events), 10 day-one literal probes and 10 direct refs per populated database plus an 8-way ingress burst. 30/30 literal hits and 30/30 exact refs in the initial run are **not** a 95% paraphrase recall or answer-quality qualification. No LLM or actual months of session compression. Initial 180-day receipt P95 495.85 ms exceeded the ≤200 ms goal while the native compiler was active; unaltered resampling separate. Do not discard the initial result.
* **ARE tutorial:** the control is a direct scripted reference; product arm exposes an ARE source notification while the *real* MiniCore Router is busy at its loopback-provider boundary. The early independent answer does not stop execution; only the source-correlated second result is handed to the simulator. Official same tutorial verifier succeeds at simulated 15.123 s (control) and 15.088 s (product), before the same 30 s deadline, with oracle off. This verifier covers scheduled effects/response presence, **not** semantic quality. It is not a Gaia2 row, leaderboard score or model A/B.
* **LongMemEval-S:** publication’s first three frozen entries, all non-oracle single-session-user. Raw question and unsupervised term fusion use the same real search endpoint after offline import of all each item's history, without labels, answer or evidence location in the production prompt/index. Session-level top-5/top-10 evidence for 3/3 in both arms. The 53+45+50 source sessions contain 550+485+529 turns. Official model QA, M, oracle, abstention, cross-session and time subsets **not run**. Frozen=3, attempted=3, graded retrieval=3, runner errors=0, graded QA=0, judge errors=0. Three easy items say nothing about release-quality accuracy.
* **Public release suite:** frozen EN/zh-Hans rows and GDPval report metadata are *input* import smoke only. Dataset errors / retries are recorded separately. Real model/judge paired scores for English/zh-Hans, Agent2Agent/Noise, S/M QA, and GDPval gold deliverables are all **unmeasured**. No hosted scoring authorization implied.

## All 25 internal/public scenarios, with limits

“Partial” means at least one sub-invariant was exercised; it does not imply the entire composite scenario passed. Look at the listed tests for semantic boundaries. Repository Rust suites run by `cargo test --locked --all-targets`; native fixtures require isolated binaries and config. Unit assertions do not prove native UI or live-model behaviour.

| SPEC | Evidence and remaining boundary |
|---|---|
| T01 | 100/100 burst; durable receive/restart; independent slots under receipt replay in Store. Live LLM generalization not measured. |
| T02 | Independent unresolved questions/final slots, including task-less questions, have Store tests. No twenty-day real GUI decision trace. |
| T03 | Task/revision/scope and source references; synthetic long histories. Ambiguous natural routing not graded. |
| T04 | Superseded executions/revisions and stale reports rejected by Store; unknown write not replayed. Not every real crash interleaving induced. |
| T05 | Native gate exact queued/current turn matching, actual `--queued-stop` and UI precision controls, not cancellation guaranteed after external acceptance. |
| T06 | One writer per actual workspace; watch/short Q&A need not create Projects; native mixed-input fixture. No blanket real-model selection score. |
| T07 | Schedule epoch/pause/natural expiry, DST gap/fold, unresolved business questions retention; seeded no-change stress. Not 365 real-time wakes. |
| T08 | Structured facts, forget/corrections, original-preview CAS, scoped guard and index tests; no real cross-month paraphrase QA. |
| T09 | Synthetic dates/direct refs and LongMemEval-S3 retrieval only; full Chinese paraphrase/abstention QA thresholds unqualified. |
| T10 | Stock native process v4 handshake, real generation/token restart, wrong-token test, protocol/unit tests; do not infer every pathological frame/generation race. |
| T11 | Real Linux PTY, UI tests for edit/scroll/receipt anchoring and CJK paste. Not exhaustive under all terminals. |
| T12 | Standalone Linux PTY plus the unmodified native MiniCore TUI → embedded Host → Extension PTY. Dark 120×35 and light 60×20; entered native slash command, verified English/Chinese receipt, switched Work/Chat and returned to native with F6. No Windows ConPTY hardware, real SSH/WSS client or macOS terminal certification. |
| T13 | Real schema-v2 fixture, WAL, source file retained, refused incompatible DB, migrated knowledge provenance. Not validated against user's personal data. |
| T14 | Native restricted Worker/Helper only see scoped brief, not the mixed original; FTS/scope and auth tests. Not an OS sandbox guarantee. |
| T15 | Duplicate/conflicting receipt replay, native restart, stale generation, unknown-write handling; distributed crash window is not proven exactly-once. |
| T16 | Unmodified Host actually delegates Worker and creates Helper under explicitly restricted auto. Real ask denies claim and leaves user input pending. Not all Operator permission actions certified. |
| T17 | Real Helper→Worker native follow-up, receipt and read-only observation; additional actual Host `--matrix`: 2 Workers and 2 Helpers, 12/12 distinct directed native steer sends delivered and all 12 observed at target provider inputs; recycled/permission combinations not fully exhausted. |
| T18 | Real Markdown/filesystem, revision conflicts, receipts, rebuild and namespace filters verified; partial for arbitrary manual changes across devices. |
| T19 | Multiple real native dispatch/report hops and compressed dated fixtures separately; not one entire live, multi-month, model-graded journey. |
| T20 | Concurrent helper-direct vs Router A/B slots, explicit questions, stale candidates, two real typed reports; no alternate publisher. |
| T21 | Real burst at Router, 100 visible answers, publication time separate from ack. Fairness has unit coverage; no mixed real-model 20/minute trial with measured Report→UI latency. |
| T22 | Native Host delegated Worker report → memory Helper creation → native message.send → recall/propose → turn.result → managed Markdown → close. Auto: no native approval prompts; ask: two real Operator allow-once decisions. With a 350 ms scripted single-slot hold, 3 foreground receipt latencies were 10.5/5.1/4.0 ms (auto), 8.9/10.5/4.2 ms (ask); first answers 573/768/1002 and 556/710/813 ms respectively. Report creation → visible reply 224/383 ms. Neither a preemption guarantee nor live-model performance. |
| T23 | File/source guard prevents promotion of duplicated untrusted evidence, scoped proposal and single-section undo. Not 100 independently judged real reports. |
| T24 | Cooperative managed pause waits for writer, CAS, reconciliation, suppression and undo tests; ordinary external uncooperative editors not guaranteed safe. |
| T25 | See public counters above and separate raw data below; no model leaderboard, aggregate release pass or GDPval quality score. |

Result JSON contains counters/timing only, no credentials, full private transcripts, or benchmark answers. Compare separately generated debug binaries on a shared VM cautiously.

### Fixed-input reruns and a distribution shift

* Native restart replay: 100/100 original receipts recovered, current-generation ID/auth checked; burst receipt P95 57.23 ms. The unaltered 30/180/365-day rerun returned 30/30 literals, 30/30 refs and receipt P95 158.81/123.98/43.41 ms respectively. Initial and repeat timing files are both retained, not averaged into a guarantee.
* The easier literal benchmark **failed to predict natural Mandarin retrieval**: after pinning twelve full questions including paraphrase, same project nickname across work/home, household small details, corrected facts and two very low overlap examples, the first production search returned the right original in the first ten for **0/12** at each of 30/180/365 days. Same twelve independent cases repeated at three history sizes, not 36 independent cases. No gold query rewrites/aliases or model answers were injected. Results are preserved before any fix.
* Official pinned Gaia2 execution validation used EN row 0 `scenario_universe_25_vetd7u` and Omni cmn_Hans_execution test row 0 `scenario_universe_21_2m6akl` (distinct IDs: not a cross-lingual pair), both imported by the official BenchmarkScenario importer with completed-event loading disabled. Initial Chinese parse failed because the published column is `scenario`, not EN `data`. On the same frozen rows after the loader fix: frozen 3, official scenario imports 2, GDPval metadata reads 1, runner errors 0, judge errors 0, official task outcomes graded 0. GDPval row `83d10b06-26d1-4636-a32c-23f92c57f30b` lists one reference file, no artifact generation/grading attempted. Raw before and after are retained.

**After the general CJK retrieval fix:** same 12 Mandarin natural questions × each of three history sizes: 10/12 (83%) in top 10, up from 0. Literal and direct-ref regressions remain 10/10; three English public LongMemEval retrieval cases still pass. A second independent query/alias manifest (`65517b1`, before running or sharing the holdout) tests work/home entities with the same name, date versions, acronyms, alternate words and absent evidence at 73,000 history rows (`python tests/benchmark/zh_holdout.py "${h[@]}"`). Of 10 positive cases, raw Top10 **8/10**, Top1 **7/10**; adding only names/terms already in the question scored the same. The deliberately weak/disjoint-overlap questions missed. Both no-evidence probes still returned 10 candidate records rather than conclusive truth: this is not a QA/refusal test. Searching very common terms can be slow (one negative 727 ms raw, 400 ms with the optional aliases). Historical/current versions sometimes appeared together (current item ranked second in one case). **Neither these samples nor the tiny English sample establish the 95% release retrieval target or the 90% answer-quality target.** Do not add hardcoded synonyms from either test to boost the numbers.

### Final no-leak recall rerun

Endpoint: native local Host plus release Extension after the work-link retrieval correction, SHA-256 `9cc3465b203b40439c2050bc0ecf5f69c9602313b26a891a7eedca7ef10ca3d8`. The fixtures deliver ordinary queries through the authenticated product endpoint, then check expected refs **outside** the product. These are synthetic dated conversations, **not** model-graded QA or actual months of use.

| Frozen set | Retrieval results | Negative controls |
|---|---|---|
| Original 12 Mandarin queries; same set at 30, 180, 365 days | Top10 **10/12** at each size (initially 0/12); literals and exact refs each 10/10 at each size. | No negative controls in this set. |
| Independent original holdout, 73,000 events | Top10 **8/10**, Top1 **7/10** positives; neither changed. | Two missing-evidence questions: candidate counts **10 and 0** (before: 10 and 10). |
| Further blind set (manifest frozen in `f3c3037`, six positives + two negatives), same 73,000 events | Top10 **5/6**, Top1 **4/6**, before and after. The weak-overlap family question still missed. Query-only aliases did not improve either blind set. | One asks for an unstored attribute of a known item and one concerns a never-recorded item: **2 and 10** candidates respectively, before and after. |

No answer/refusal was generated or judged in these three runs. A candidate is not evidence of the requested attribute. Positive samples are too small, and the measured Top10 fractions too low, to claim §14’s 95% retrieval target. The separate 90% QA criterion is unmeasured. The three original history sizes produced 100-receipt, eight-sender local P95s of 31.28/53.15/48.82 ms in this run; raw previous runs and their outliers are retained. Reproduce the extra manifest with `python tests/benchmark/zh_holdout.py "${h[@]}" --blind-v2`; other entry points unchanged. See `docs/validation/results/chinese-*-final.json` and the retained initial measurements.

### Native embedded workspace (Linux)

Pinned TUI `cad7a856` (unmodified) built offline with embedded Host `d3734d5e`; final TUI binary SHA-256 `6940899b09c5c8fb87ed899f2889f52658281d45f3ac8ce44e8d30266f237672`, extension SHA-256 `a657695ac263d7b7dde419a6e6780ed2e0f4f8e294717e83096a28193bc59a0e`. This is not the direct CLI smoke test. From the native editor the harness typed `/superagent:ui:chat`, waited for the workspace, pasted and submitted English (120×35 dark) or Chinese (60×20 light), checked the actual IPC ledger for that exact user message, entered Work with F2, returned to Chat with Esc, and returned to the native composer with F6. Both passed. First launch refused to put stock diagnostic stderr on the fullscreen terminal; directing the fixture's stderr to its own private 0600 file matched the native launch requirement. No product workaround or source change to Host/TUI. This proves local embedded Linux entry/navigation and receipt, **not** a model-generated reply, Windows/macOS delivery or WSS panel support. Summary: `results/native-embedded-tui.json`.

Final negative-probe latencies (raw search, same shared machine; baseline debug vs final release so not a like-for-like performance comparison): original two negatives 20.71→18.50 ms and 727.29→8.04 ms; added blind negatives 17.28→5.23 ms and 17.67→4.17 ms. See the row-level per-arm data for candidates and alias timings.
