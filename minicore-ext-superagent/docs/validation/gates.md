# Final engineering gates (Linux)

> **Purpose**: Reproducible final source validation; retain observed failures. **Baseline**: SPEC 2.1, source code commit `4ccafbfe67d5f61edaa2241fb05cab4549a6c4b2`. **Updated**: 2026-12-31. **Update when**: production source/tests or verification basis changes.

Rust `1.100.1 (20ddd0171 2026-11-25)`; bundled SQLite, pinned `minicore-ui-kit` 0.28.0. Offline locked dependencies were used for the final gate. The matching native Host/TUI sources were unmodified and checked at their pinned commits. This is an engineering pass, not release qualification under §14.5 (see [acceptance](acceptance.md)).

| Check | Actual final outcome |
|---|---|
| `cargo fmt --all -- --check`, `git diff --check` | Pass |
| `cargo clippy --offline --locked --all-targets -- -D warnings` | Pass |
| `cargo test --offline --locked --all-targets` | 58 passed, 0 failed, 1 opt-in real PTY ignored by ordinary invocation |
| `cargo test --offline --locked --doc` | Pass (no doc examples) |
| `RUSTDOCFLAGS='-D warnings' cargo doc --offline --locked --no-deps` | Pass |
| `cargo build --offline --release --locked --bin minicore-ext-superagent` | Pass, 1m10s after final fix (cached build, concurrent shared VM) |
| Actual release `--version` | `minicore-ext-superagent 0.28.0 (Host 0.28, process v4, Superagent SPEC 2.1)` |
| `python3 tests/migration/check.py --binary <final-release>` | Pass; consistent snapshot of schema v2 WAL, original message identities, structured memory, forgotten marker, migrated MD evidence/FTS, old unknown execution, exact FK, refusal of existing destination, private staging root |
| `SUPERAGENT_TEST_BINARY=<final-release> cargo test --offline --locked --lib ui::tests::real_cli_pty -- --ignored --nocapture` | Pass 1/1, 3.30s, real Linux PTY with 120×35 dark and 60×20 light; actual SQLite and authenticated IPC; no Host/model in this separate panel fixture |

**Total: 59 distinct Rust tests exercised (58 regular + 1 separately opted-in), 0 failed on final source.** Native scripted-provider and load fixtures in `acceptance.md` are additional tests; they are not counted as Rust tests and do not grade semantic LLM quality.

The first full gate caught an actual migration regression after stricter private notes-directory validation. The staged new TempDir followed the process umask and was not 0700. Migration correctly returned failure and retained the original and consistent old backup. Commit `4ccafbf` creates the newly owned staging directory privately without loosening any existing directory; the complete gate and actual WAL fixture were then rerun successfully. This failure is not hidden in the final pass.

Final Linux x86-64 release binary size 9,114,256 bytes; SHA256 `a657695ac263d7b7dde419a6e6780ed2e0f4f8e294717e83096a28193bc59a0e`. This is an ELF GNU/Linux dynamic executable; it is not a Windows or macOS build. Windows ConPTY, macOS, actual SSH and WSS client combinations and real online model grading remain independent release qualification work, not verified by Linux compile or PTY success.
