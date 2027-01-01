# Current-observation regression: Extension engineering

- Production: `0fbfedadf4a8ebf468c1720a44b8cf65f737f8c0`.
- Frozen Linux debug executable SHA-256: `736b94ff00a8ce231d87855a81f7a7fb9e1a4d76c436364b7fe649a7da3c6f78` (20,430,952 bytes).
- Test-only follow-up: `de26d2d`; no production changes or binary replacement. Matching native 0.28.2 Host and pressure runs are recorded separately.
- Full locked offline Rust library tests: **89 passed, 0 failed, 1 opt-in ignored**. Both added regressions passed (older native revisions after idle, and jumping over missed terminal observations with an exact later native receipt).
- The opt-in actual Linux PTY test was separately executed from the same freshly compiled Rust test harness against that frozen product executable: **1/1 passed** in 3.27 seconds. Dark 120×35 and light 60×20, actual SQLite and authenticated Extension IPC; no Host or inference in this isolated UI test.
- Combined library and isolated PTY coverage: **90/90 exercised, 0 failures**. Strict locked offline Clippy for all targets with `-D warnings`: **passed**, exit 0 (32.75 seconds including a package cache wait). Rustfmt for the touched Rust files and Git whitespace checks also passed.

## Reproduce

Use the stable Rust/Cargo toolchain and existing lockfile; the PTY test requires Python `pexpect` and `pyte`. Build the product with `cargo build --locked --offline -p minicore-ext-superagent`, then preserve the executable for the isolated PTY check.

```sh
cargo test --locked --offline -p minicore-ext-superagent --lib
SUPERAGENT_TEST_BINARY=/path/to/frozen/minicore-ext-superagent \
  cargo test --locked --offline -p minicore-ext-superagent --lib real_cli_pty -- --ignored --nocapture
cargo clippy --locked --offline -p minicore-ext-superagent --all-targets -- -D warnings
```

The first actual PTY test used the just-linked library test executable with `ui::tests::real_cli_pty --ignored --nocapture` directly, avoiding a second Cargo lock wait without altering the test. The queued Cargo-managed invocation subsequently passed too (4.89 seconds, `pty-cargo.log`); this is a duplicate confirmation, not another distinct scenario. Logs normalize only the temporary workspace prefix and trailing whitespace.

The exact settlement module test uses a real in-memory SQLite ledger, dispatch/report handling and the native identity merger used by recovery. It intentionally skips delivery of intermediate states, then supplies an exact later receipt, a duplicate receipt and a late old revision. It does **not** claim that a live Host subscription was deliberately interrupted at that exact boundary. The actual 72-task workload independently exercises repeated observation resynchronization and formal result delivery.
