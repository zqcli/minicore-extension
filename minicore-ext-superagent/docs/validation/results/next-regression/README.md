# Next-version native and frozen replay

All fixtures use the unchanged pinned Host 0.28.0 binary, SHA256 `1833db85a4c6b616967643b87c5975939b5a11a71f0941b7df9efefc366563af`, with disposable synthetic histories and native local IPC. No private user database, external account, paid model, or new answer oracle was used. Every frozen retrieval result keeps the original question, scope, evidence requirements, Top10 cap, frozen query-only alternatives, and actual candidate rereads. These are retrieval/engineering checks, not fresh autonomous LLM QA or public benchmark scoring.

## Candidate release, 70f91eea9631611125d276dc20c881bebf63522d7cdcd7b1b7e54407655b1491

`native/summary.json`: 10/10 original engineering fixtures passed. `lexical/summary.json`: 6/6 cohort/scale runs passed; the unconfigured-encoder lexical mode is distinct from the optional two natural query-only alternatives, and both are distinct from the E5 hybrid results.

| Frozen question cohort | Sources | Original FTS all evidence Top10 | FTS + two frozen natural alternatives | Actual E5 + same variants |
|---|---:|---:|---:|---:|
| Original66 30d | 6,076 | 55/66 | 62/66 | 64/66 |
| Original66 180d | 36,076 | 55/66 | 62/66 | 64/66 |
| Original66 365d | 73,076 | 55/66 | 62/66 | 64/66 |
| Independent cold24 30d | 6,114 | 12/24 | 22/24 | 23/24 |
| Fresh40 30d | 6,126 | 30/40 | 39/40 | 40/40 |
| Fresh40 365d | 73,126 | 30/40 | 39/40 | Not rerun here |

Every reported score has zero observed scope crossing and request errors. On prior identical reference runs, the complete ranked reference IDs (including negatives) are identical: original66 annual, cold24, fresh40 annual for both lexical arms; original66 30/365, cold24, fresh40 30 for the E5 arm. The same original questions repeated across scales are not independent samples. The independent 40-question cohort ranks are unchanged, not a new reader grade.

The E5 run reopened complete synthetic indexes, verified all source vectors were present before querying, and used the actual local multilingual-e5-small encoder, `intfloat/multilingual-e5-small@614241f622f53c4eeff9890bdc4f31cfecc418b3/onnx/model_qint8_avx512_vnni.onnx` (model file SHA256 `dd476dd0c2514e9b9be83aeb3853fac0763e0bdf4a71645407587d77c48a2d88`). All five E5 arms completed, no inference fee. Timings are measured amid concurrently compiling/testing the product on the shared VM. They exclude query reformulation and answer generation: annual E5 p50/p95 681.33/1772.21 ms; 30d 150.74/622.02 ms, 180d 368.79/905.46 ms. Do not claim these represent the user's 135U or a controlled throughput regression. The candidate's later changes concerned maintenance Turn/input authorization, file splits and actual Host observation-resync handling, not the retrieval algorithm.

## Intermediate full-release check, fb5ae2e16ddb0fd0d844dd7708e7d65393dc6be68aacca9dfa126657527fc963

`final-native/summary.json` initial run 8/10: worker/helper cooperation saw a transient Host observer-ready rejection under concurrent workload; the semantic guard fixture got a premature shutdown EOF in fixture setup, before the retrieval assertion. Both original failure logs remain. After the E5 workload ceased, both were rerun successfully in `final-recheck/`: actual peer receipt, two formal reports, private mixed input absent/read-only inspect; scope enforced before encoder, restart scope/model isolation, malformed vector rejected with no index row. These passes do not mean all ten passed on the first attempt. Independent new-version QA additionally reproduced the short observer-not-ready error with multiple fixtures under load; low-contention reruns passed. Subsequent production correction reuses the same live Host binding and permission verification for an affected callback, without marking the observer cache globally ready, retrying an action, or widening authorization.

`final-sanity/` on the same intermediate release after E5/build load fell (other brief native QA still ran):

- Annual 73,076-source lexical: 55/66 raw and 62/66 natural variants; p50/p95 12.46/71.02 ms and 24.87/61.90 ms. This is a new timing observation, not a refactor causality claim.
- 200 projects, 30,000 tasks, 365,000 change-free background events, 100 project-page queries from 8 concurrent consumers: p50 8.08 ms, p95 **20.16 ms**, max 27.94 ms; public messages 1, open count 100.
- 100-message burst from 8 submitters: all 100 acknowledged/claimed/independent correctly linked visible replies, zero duplicates, wrong destination, or accidental Task; p95 receipt 16.30 ms, scripted answer 9.372s. The first candidate same burst also 100/100, p95 23.15ms / 14.631s under shared build+QA+lexical load, retained separately.

These are local synthetic data/load and actual Host/Extension behavior with scripted native inference where appropriate. No model intelligence score, Windows/macOS real hardware claim, or public official grading is implied.

## Reproduce

Use the pinned Host and previously created **synthetic** snapshots with their matching `.host/` identities. The original `tests/benchmark/frozen_mix_v3/README.md` documents how to create them. Do not import an actual user's database, modify the corpora/variants, seed from the gold set, or overwrite an existing result directory.

```sh
python3 tests/benchmark/next_regression.py --host "$HOST" --stock "$STOCK" \
  --extension "$EXT" --expected-sha "$SHA256" --output "$OUT" \
  --snapshot30 "$SYNTH30" --snapshot180 "$SYNTH180" --snapshot365 "$SYNTH365" \
  --phase all
```

## Final R3 exact release, 485cb43641e06add60ffef2210aafd687e70138cc225b5f6066ff2f93f70d89a

The final native authority verification reuses the existing actual root/session/config and lifecycle checks only when the observation-ready flag is false. Each callback still passes its own real role, exact session, per-operation scope and revision gate. Successful per-callback verification does not mark the observation cache ready, retry previous operations, or declare an in-flight effect complete.

- `final-r3-native/summary.json`: **10/10 on one uninterrupted round**, including both scenarios which first failed under the intermediate binary. This run overlapped the separate native QA and final annual lexical replay. During the scripted 100-message burst, all 100 requests were acknowledged, claimed and independently replied to with 100 actual reply slots and 0 duplicates, wrong targets or created Tasks. Receipt p95 40.95 ms, scripted answer p95 15.935s. Earlier reduced-contention intermediate result 9.372s is retained; do not conflate the three timings with actual model generation.
- `final-r3-annual/`: final actual 73,076-source annual lexical replay: raw **55/66**, frozen natural variants **62/66**, all 78 case candidate rankings including negatives identical to candidate binary in both arms; no scope crossing or request errors. Raw p50/p95 9.23/50.43 ms, variants 18.19/60.68 ms. The previous all-scale E5/lexical numbers and Work-volume measurement stay under their actual binary hashes.

This validates replacement code using the original real Host engineering scenarios under overlapping workloads. It does not prove observer-resync never occurs, or guarantee latency/authorization in every workload; a live verification fault must still be rejected, and unknown native side effects remain unknown.
