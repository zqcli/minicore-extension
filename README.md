# minicore-extension

> - **Purpose**: Workspace overview and Host registration.
> - **Baseline**: `0.26.8` · **Updated**: `2026-12-21`
> - **Update when**: Driver responsibilities, Host integration or verification changes.

This Rust workspace contains the [ACP driver](minicore-ext-acp/README.md)
and the [Antigravity adapter](minicore-ext-agy/README.md). Local integration
uses the Extension and Host `0.26.8` working trees. The formal pairing has
not been pushed. The manifest still pins Host `0.26.4` (`a5f30e1`).

ACP pools conversations by `(SessionId, remote_generation)`. AGY uses strict
`recovery_scope`: each Host Session keeps its original AGY conversation ID
for life. The driver reuses or resumes that ID before sending input. A failed
resume never falls back to `session/new` or `TextBootstrap`.
Replaceable adapters can use a separate
`prepare_session` probe. `ExternalTurnSettlement` reports whether the peer
confirmed continuity.

Host session metadata requires `binding_revision`, `external_continuity` and
`prompt_inheritance` under `data`. The AGY restart fixture uses the metadata
written by Host unchanged. Extensions do not migrate older session records.

Register `minicore_ext_agy::AgyPackage` explicitly with the Host resource
builder via `.with_extension(minicore_ext_agy::AgyPackage)?`.
For non-HTTP providers, including `ProviderApi::External`, omit both
`network` and `request_timeout_ms` (`None` in Rust).

The same adapter package provides the [quota panel](minicore-ext-agy/README.md#quota-panel)
via `minicore-ext-agy quota`.

Requires Rust 1.90 or newer and Python 3 for the ACP fixture tests.
With matching Host dependencies, run `cargo test --workspace` to exercise the drivers and storage baselines.
