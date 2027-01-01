# Native business regression on the current-state observation pair

The unchanged existing `tests/fixtures/next_version_suite.py` ran all 14 cases with the frozen actual Host 0.28.2, embedded TUI 0.28.2, and Extension production `0fbfeda` binaries. **14/14 exit 0**, about 110.67 seconds of cumulative command wall time. Exact hashes and per-case durations are in `summary.json`; every binary was unchanged after the run. These concurrent functional checks are not an isolated latency benchmark.

- Dedicated persistent maintenance: same project may reuse its Session, another project's actual bound inputs are clean, corrected/forgotten evidence remains absent following restart; revoked in-flight candidate cannot save, no empty knowledge writes.
- Actual native delegate/create/inspect/send/wait/control, stable dispatch receipt, exact native provenance and unowned target denial.
- Native approval deny/allow_once of the single Extension dispatch, no second native Agent approval and no preapproval delegation, receipt loss is not replayed.
- Actual isolated Host SIGKILL during Worker execution: previously committed progress survives and the unresolved execution is not automatically replayed or completed.
- Two existing native embedded PTY fixtures, each dark and light, including real Active Executors, original draft retention and F6.
- Existing direct, unrelated-input, Router-first, correction, forgetting, exact delegated Helper edit and unauthorized edit cases.

Run from the Extension directory:

```sh
python -B tests/fixtures/next_version_suite.py \
  --host /path/to/frozen/minicore-host \
  --tui /path/to/frozen/minicore-tui \
  --extension /path/to/frozen/minicore-ext-superagent \
  --stock /path/to/matching-host/example-config \
  --output /path/to/new-private-results
```

Python needs the existing PTY dependencies. All data and locally scripted inference are synthetic. Native Host/Extension/SQLite/IPC, operator approvals and PTY are actual; no public benchmark score, autonomous crash recovery, or real-model judgment is claimed. This reruns these 14 commands, not every earlier 35-command regression or the separate 72-task stress.
