# Development and local verification

> **Purpose**: Reproduce local build and validation of the standalone Super-agent extension. **Baseline**: Host/TUI 0.28.0, SPEC 2.1. **Updated**: 2026-12-31. **Update when**: supported native interfaces, test setup or release checks change.

Use stable Rust and the committed lockfile. No sibling repository changes are necessary.

```sh
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --all-targets
cargo test --locked --doc
RUSTDOCFLAGS='-D warnings' cargo doc --locked --no-deps
cargo build --release --locked --bin minicore-ext-superagent
```

A small synthetic WAL migration fixture executes the actual binary:

```sh
python3 tests/migration/check.py --binary target/debug/minicore-ext-superagent
```

Native fixtures in `tests/fixtures/` require an unmodified Host built at `d3734d5e10fe35d40692d85d81d1747ad63a0298` and where relevant an unmodified TUI at `cad7a856d4c73fe98940963abd41f96a6470278e`. Make a separate config/data root with test credentials only; scripts use real process/IPC and a local scripted model boundary. Use the `--help` of each fixture for exact arguments. Never apply them to a real user's ledger or accounts.

The public-data adapter/manifest is in `tests/benchmark/`. Treat all public benchmarks as separate from offline system invariants; frozen IDs and revisions, model/judge budget, actual scorer, number graded vs selected and exact limitations belong in the run report. Do not upload actual user records or future/oracle answer evidence. Missing safe credentials/resources are `not run`, never a synthetic aggregate score. See SPEC §14.5.

To recover a final bundle containing the branch and history, `git clone -b feat/superagent-v21 final.bundle restored-superagent`. An intermediate snapshot bundle can contain only its named `refs/backup/stageNN-SHA`: inspect with `git bundle list-heads file.bundle`, initialize a new empty repo, then `git fetch file.bundle refs/backup/stageNN-SHA:refs/heads/restore` and switch to `restore`. A separate tarball contains the corresponding committed source. Compare supplied SHA256 and the committed revision first; no network push is needed.
