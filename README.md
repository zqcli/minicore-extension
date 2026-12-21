# minicore-extension

> - **Purpose**: Workspace overview and Host registration.
> - **Baseline**: `0.26.6` · **Updated**: `2026-12-21`
> - **Update when**: Driver responsibilities, Host integration or verification changes.

This Rust workspace contains the [ACP driver](minicore-ext-acp/README.md)
and the [Antigravity adapter](minicore-ext-agy/README.md). Local integration of
Extension `0.26.6` requires the Host `0.26.5` working tree. The manifest still
pins Host `0.26.4` (`a5f30e1`); the paired dependency update is pending.

ACP pools conversations by `(SessionId, remote_generation)`. AGY resumes the
original remote ID in the Turn itself before sending any input. A failed resume
never falls back to `TextBootstrap`. Replaceable adapters can use a separate
`prepare_session` probe. `ExternalTurnSettlement` reports whether the peer
confirmed continuity.

Register `minicore_ext_agy::AgyPackage` explicitly with the Host resource
builder via `.with_extension(minicore_ext_agy::AgyPackage)?`.
For non-HTTP providers, including `ProviderApi::External`, omit both
`network` and `request_timeout_ms` (`None` in Rust).

The same adapter package provides the [quota panel](minicore-ext-agy/README.md#quota-panel)
via `minicore-ext-agy quota`.

Requires Rust 1.90 or newer and Python 3 for the ACP fixture tests.
With matching Host dependencies, run `cargo test --workspace` to exercise the drivers and storage baselines.
