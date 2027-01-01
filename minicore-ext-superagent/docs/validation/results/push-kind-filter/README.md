# Filtered native observation: focused Extension evidence

Production commit `c40f8136dac4f4fd5ba6f6e31df799f45a68b708`. Only the subscription shape and actual resync diagnostic status change; no new scheduling, Inbox, steer or queue mechanism. Test-only commits `79a4d78`, `e9cdffd`, `70030fa` add the controlled native relay proofs without changing the product.

Exact Linux debug binaries:
- Extension `92983754955bebe7e96fe149bc6d67079a03aa2b00519278d110dd9c0512ee0d` (20,435,504 bytes).
- Host 0.28.2 `14c0d371e75ff12d0a9cd0c0cb84249d43f8bdab60e4c8f80fdd25fdddbdb4e0` (production `8144ae0`).

## Real native controlled resubscription

`extension-resubscribe-final.log`: exit 0. A test-only transparent process relay injects **one explicitly synthetic** 1503 after a real initial subscription receipt. The actual Extension sends a native unsubscribe (the real receipt is `ended=true`) and a new subscribe, with two distinct native IDs and the same exact four-kind filter; scope/categories stay unchanged. The actual status becomes fresh, retaining the reason/ID of that synthetic control notice. One ordinary user question produces exactly one linked answer; actual pushed kinds are a subset of the selected filter. This is a controlled recovery test, not a claimed real transport overflow.

## Real live push, not post-hoc exact reconciliation

`extension-live-projection.log`: exit 0. The test relay pauses the actual first reverse delegate request before acceptance. An Operator pauses the just-created genuine native Worker Session, then forwards the original dispatch; it is accepted queued (ledger revision 1, no Turn). The scripted Router holds its actual in-flight model request. Operator resumes the native Worker; its first actual model request is held before any report/tool call.

- Actual `session.state` paused -> running and `delegation.state` running, revision 2, one exact Session/Turn.
- Actual SQLite execution becomes running at the same revision/Turn, and Active Executors reports running, live and native available.
- Between the queued snapshot and that live projection, the relay observed **zero** Extension `session.delegations`, `turn.result`, relevant Worker `session.state` exact requests, or new subscriptions. Router still owns its original active Turn; the Worker has not yet invoked its first tool or written a report.
- Release Worker; before the still-held Router is released, its actual completed/accepted delegation push and SQLite ledger agree on revision 4 and the original Turn. There were again zero exact repair queries in that interval. The Router finally releases and one linked user answer is delivered.

These exact identifiers and revisions are preserved in the log. This proves included real push processing, not a successful eventual answer masking a broken observer.

## Native core regression

`core/summary.json` and per-case logs: **8/8 exit 0**, 36.19 seconds cumulative command wall time, both frozen binaries unchanged. Existing fixtures check dedicated maintenance, six native cooperation primitives and unowned-target denial, actual one-dispatch approval, dropped native receipt, SIGKILL with retained progress, direct formal delivery, forgotten knowledge and ungranted edit. These concurrent tests are not isolated latency benchmarks.

To reproduce the two focused fixtures from the Extension directory:
```sh
python -B tests/fixtures/push_filter_resubscribe.py \
  --host /path/to/frozen/minicore-host --extension /path/to/frozen/minicore-ext-superagent \
  --stock /path/to/matching-host/example-config
python -B tests/fixtures/push_filter_live_projection.py \
  --host /path/to/frozen/minicore-host --extension /path/to/frozen/minicore-ext-superagent \
  --stock /path/to/matching-host/example-config
```
Use the same arguments for each core fixture/extra argument listed in `core/summary.json`. All data is synthetic, actual Host, Extension, SQLite/IPC, Operator control and native messages are real, and only the provider's inference is scripted. Larger independent stress runs and true-model work are separate results. Library/PTY/strict lint results are recorded separately after the shared build target becomes available.
