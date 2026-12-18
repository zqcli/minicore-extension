# minicore-extension

This Rust workspace contains the [ACP driver](minicore-ext-acp/README.md)
and the [Antigravity adapter](minicore-ext-agy/README.md) for MiniCore Host.
Register `minicore_ext_agy::AgyPackage` explicitly with the Host resource
builder via `.with_extension(minicore_ext_agy::AgyPackage)?`.

The same adapter package provides the [quota panel](minicore-ext-agy/README.md#quota-panel)
via `minicore-ext-agy quota`.

Requires Rust 1.90 or newer and Python 3 for the ACP fixture tests.
Run `cargo test --workspace` to exercise the drivers and storage baselines.
