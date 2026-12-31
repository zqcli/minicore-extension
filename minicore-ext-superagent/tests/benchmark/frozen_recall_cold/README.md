# Independent cold retrieval check

This new cohort was frozen at commit `4b92620` before either generating variants or running retrieval. It contains 24 positive and 6 unanswerable questions, 38 new dated synthetic source messages, and several realistic work/home distractor distinctions. Questions cover Chinese-English recall, paraphrases, multiple required records, changing facts, same-name work/life entities and exact IDs. The labels are not supplied to the extension. No previous test question, gold data, or per-item errors were used when constructing it. This is a small independent check of the already-chosen policy, not new training data.

The query-only reformulator received just a file of 30 IDs and question strings. It independently supplied two natural reformulations for each one, saved verbatim as `query_only_variants.jsonl`. The requested reader was Astra 6.2 ultra; it could not independently introspect the actual model/effort, which is separately described in the task record. The reformulator never read source material, candidate lists, or answer labels. This is an extra model stage, not an assertion that the product's Router automatically reproduces its wording.

## Reproduce

Use the actual local Host and Extension executables, the configured trusted local encoder (see `example/local-embedding`), and the previously measured complete 30-day synthetic SQLite snapshot from `frozen_mix_v3/run.py --save-snapshot`. Its accompanying `.host` identity directory is required. The script reads the snapshot only, copies it into an isolated directory, and adds the 38 independently authored records. It requires complete 6,114-source coverage, not a gold-selected semantic index. The original compiled Host, extension and corpus are unmodified.

```sh
python -B tests/benchmark/frozen_recall_cold/run.py \
  --host /absolute/minicore-host \
  --extension /absolute/minicore-ext-superagent \
  --snapshot /absolute/full-30d.sqlite3 \
  --encoder /absolute/local-embedding-wrapper \
  --variants tests/benchmark/frozen_recall_cold/query_only_variants.jsonl
```

The three arms use the same snapshot, scope metadata, limit 10, and questions. The final query uses the original plus two independent variants in one native hybrid request. Every returned candidate is checked by actual source retrieval and scope. Unanswerable questions are retained and scored as candidate presence only; real abstention/grounded QA is not scored here.

The first actual run is stored at `docs/validation/results/frozen-recall-cold.json`:

| Arm | All necessary evidence Top10 | Any necessary evidence Top1 | Search P95 |
|---|---:|---:|---:|
| Raw lexical | 11/24 (45.8%) | 12/24 | 69.72 ms |
| Raw hybrid | 12/24 (50.0%) | 12/24 | 409.21 ms |
| Query-only variants + hybrid | 23/24 (95.83%) | 22/24 | 510.40 ms |

All three arms: no search errors, no observed scope crossings, and nonempty candidate lists for all six unanswerable questions. Real full-text evidence and origin checks ran, but no generative answer reader ran. The final arm clears 95% retrieval on this small cohort; this does **not** establish a population-wide success rate, a 365-day score for this cohort, or the necessary 90% grounded QA gate. Latency excludes the cost/time of independent model reformulation and is not a 135U hardware measurement; the 6,076 preexisting vectors were reused.
