# Super-agent Rust checks

From the workspace root, run the full package suite with stable Rust:

```sh
cargo test --locked -p minicore-ext-superagent --all-targets
```

For a focused run, select an integration test target:

```sh
cargo test --locked -p minicore-ext-superagent --test server_stdio_tests
cargo test --locked -p minicore-ext-superagent --test store_ipc_tests
cargo test --locked -p minicore-ext-superagent --test ui_tests
```

Use the [interactive checklist](../VALIDATION_CHAT.md) separately to verify
real Host permissions, Agent routing and terminal behavior. CI packaging runs
`--version` on each target; this does not exercise an interactive session.
