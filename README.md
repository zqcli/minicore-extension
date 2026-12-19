# minicore-extension

This Rust workspace contains the [ACP driver](minicore-ext-acp/README.md)
and the [Antigravity adapter](minicore-ext-agy/README.md) for the MiniCore Host
0.25.0 extension SPI.
Register `minicore_ext_agy::AgyPackage` explicitly with the Host resource
builder via `.with_extension(minicore_ext_agy::AgyPackage)?`.
For non-HTTP providers, including `ProviderApi::External`, omit both
`network` and `request_timeout_ms` (`None` in Rust).

The same adapter package provides the [quota panel](minicore-ext-agy/README.md#quota-panel)
via `minicore-ext-agy quota`.

Requires Rust 1.90 or newer and Python 3 for the ACP fixture tests.
Run `cargo test --workspace` to exercise the drivers and storage baselines.
