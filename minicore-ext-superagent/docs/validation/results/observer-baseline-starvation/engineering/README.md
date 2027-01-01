# Final extension engineering regression

Production source: `cef0047` (includes observer liveness fix `7d35c40`).
Actual frozen debug extension SHA256:
`d997842c37d6820fcf26b09672c0b009a45ebdba8db9027a70d8f3fb43dc0c81`.
Paired Host 0.28.1 SHA256:
`d1c14599591fc8eb9f90d7031afbb7515b34b62cf892b3d29b848a546e78d1fa`.
Build and test source remained unchanged during the gates; the frozen and
shared built extension executables had the identical SHA256 before/after.
These checks took place **after** the separate exclusive large pressure run.
Absolute executor paths in the saved logs are replaced with `<WORKSPACE>`.

With the pinned stable Rust toolchain (actual version in toolchain.txt),
Cargo.lock and populated offline cache, from the extension checkout:

    export CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
    cargo build --locked --offline -p minicore-ext-superagent --bin minicore-ext-superagent
    cargo test --locked --offline -p minicore-ext-superagent --lib
    # Set SUPERAGENT_TEST_BINARY to the verified built executable.
    # Python pexpect/pyte/Pillow must be available for the opt-in PTY test.
    cargo test --locked --offline -p minicore-ext-superagent --lib real_cli_pty -- --ignored
    cargo clippy --locked --offline -p minicore-ext-superagent --all-targets -- -D warnings

| Gate | Result |
| --- | --- |
| Offline debug build | passed |
| Rust lib | 87 passed, 0 failed, 1 opt-in ignored |
| Opt-in actual Unix PTY | 1 passed: dark 120×35, light 60×20, actual SQLite and authenticated extension IPC |
| Strict Clippy all targets | passed |
| Modified Rust files rustfmt --check; git diff --check | passed |

All 88 Rust tests were exercised; no provider/model quality or Windows/macOS
physical hardware claim. The Rust suite includes recovery preserving an
already verified native acceptance through a current-incarnation read
failure and the next actual-identity report, old/unavailable native outcome
remaining unknown, and truthful stale-observation header rendering. Actual
native overflow/business regression is recorded separately in the parent
directory; the PTY test does not substitute for native Host integration.
