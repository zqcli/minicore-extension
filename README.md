# minicore-extension

> - **Purpose**: Workspace overview and Host registration.
> - **Baseline**: `0.26.2` · **Updated**: `2026-12-19`
> - **Update when**: Driver responsibilities, Host integration or verification changes.

This Rust workspace contains the [ACP driver](minicore-ext-acp/README.md)
and the [Antigravity adapter](minicore-ext-agy/README.md) for the MiniCore Host
0.26.2 extension SPI. The Host Git pin (`cdcae4c`) awaits the paired release.

ACP pools conversations by `(SessionId, remote_generation)`. `prepare_session`
probes resume without sending user input. When Host supplies `TextBootstrap`,
it replaces the first prompt. `ExternalTurnSettlement` reports whether the
peer confirmed continuity. AGY advertises `Durable` resume and manual compaction.

Register `minicore_ext_agy::AgyPackage` explicitly with the Host resource
builder via `.with_extension(minicore_ext_agy::AgyPackage)?`.
For non-HTTP providers, including `ProviderApi::External`, omit both
`network` and `request_timeout_ms` (`None` in Rust).

The same adapter package provides the [quota panel](minicore-ext-agy/README.md#quota-panel)
via `minicore-ext-agy quota`.

Requires Rust 1.90 or newer and Python 3 for the ACP fixture tests.
With matching Host dependencies, run `cargo test --workspace` to exercise the drivers and storage baselines.
