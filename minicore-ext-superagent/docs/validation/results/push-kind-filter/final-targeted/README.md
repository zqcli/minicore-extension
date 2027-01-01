# Final targeted delegation lookup regression

Exact frozen Linux debug artifacts:
- Host 0.28.2, local capacity128 production `f1b51ce`, SHA256 `56b8d6980299943913cdafe3edb580f4c154698c95172c8c7c4c3ef0b03281f5`.
- Extension production `448da06` (same production source at the final four-callback-slot manifest), SHA256 `493f2d495723f0d81c5b1575b7b35c7e3cc6d41a9de897a063b3dea8c24558d6`.
- Actual unit test harness built from that production source, SHA256 `4c6c7db2798d2da6bff1b3b8f02e17c3ca98f40f69b9493b887e80ce7c6d4712`.

## Native regression: 24/24 actual commands passed

All 24 native commands in `native/summary.json` returned exit 0. These use actual Host, Extension, native tool callbacks and SQLite/IPC, with isolated synthetic data and deterministic local scripted inference instead of a scored model. The cases include all twelve non-TUI cases from the existing 14-case native suite. The two separate embedded TUI cases are verified by the independent TUI lane against its new matching embedded Host, not counted here. Historical version strings in some older fixture outputs are fixed labels; the actual tested Host binary is the pinned 0.28.2 executable above.

Further checks cover exact native dispatch/cancellation, callback fences, receipt loss, same-Task continuation, member model overrides, current lineage, native peer sends, normal approvals, and the original live observer and resubscription relay. The live push test verifies actual queued-to-running and terminal projection before targeted reconciliation. The controlled resubscription test injects a synthetic 1503 notification only into the test relay and verifies native unsubscribe/re-subscribe; it is not a real overload measurement.

A distinct, member-enabled formal peer matrix added in test-only commit `c0343e0` confirms that the narrower incoming lookup does not prevent legitimate formal peer fallback: two Workers and two Helpers, twelve directed native steer sends, twelve received, zero unrelated mixed-input disclosure, with a real authorized member Agent installed and its ID frozen into both Worker native policies. Existing nested native fixture verifies authorized memory members (four actual delegations to three members), all six native collaboration actions, sibling/primary/Router communication, exact member cancellation, and rejects unauthorized member access to Router and grandchild creation. The new focused pure unit test additionally rejects mismatched current parent task/turn and foreign incarnation. Actual cross-team negative sends are also checked in the separate final targeted stress run.

## Rust and actual terminal

`engineering/lib.log`: **91 passed, 0 failed, 1 ignored**. The one ignored opt-in Linux PTY test was independently run against the exact frozen Extension: **1 passed, 0 failed**, dark 120×35 and light 60×20, real SQLite/authenticated IPC. Therefore 92/92 checks executed. This standalone PTY does not involve native Host or a model. These functional tests ran during other engineering work and are not isolated latency measurements. Native/PTY/Rust outputs are recorded separately; no model quality, real-account task, or official benchmark score is claimed.

To reproduce the native case list from the Extension directory with matching local artifacts, use the fixture names and arguments in `native/summary.json`:
```sh
python -B tests/fixtures/host_executor_e2e.py \
  --host /path/to/frozen-host --extension /path/to/frozen-extension \
  --stock /path/to/matching/example-config --matrix --with-members
cargo test --locked --offline -p minicore-ext-superagent --lib
SUPERAGENT_TEST_BINARY=/path/to/frozen-extension cargo test --locked --offline -p minicore-ext-superagent --lib real_cli_pty -- --ignored --nocapture
```

## Remaining locked engineering gates

After the shared build target was released, the exact same production source completed strict Clippy (`--all-targets -- -D warnings`), documentation tests (no doctests are defined), and Rustdoc (`--no-deps`, `RUSTDOCFLAGS="-D warnings"`), all exit 0. Changed Rust source formatting and production diff-check both passed. All Cargo checks used the locked dependency set, offline mode, and two build jobs; exact outputs and status are in `engineering/` and toolchain settings in `engineering/toolchain.txt`. No production source is changed by this verification record.
