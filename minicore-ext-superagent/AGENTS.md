# MiniCore Super-agent

- Normative product/development specification: [SPEC.md](SPEC.md), v2.1. Package and binary `minicore-ext-superagent`; extension ID `superagent`.
- [README](README.md) covers installed profiles, permissions, native Host/TUI pairing, migration and actual usage. [Module boundaries](docs/dev-boundaries.md) identify the single authority for each purpose.
- Follow the pinned [Host engineering rules](https://github.com/zqcli/minicore-host/blob/d3734d5e10fe35d40692d85d81d1747ad63a0298/docs/rules.md) and [TUI engineering rules](https://github.com/zqcli/minicore-tui/blob/cad7a856d4c73fe98940963abd41f96a6470278e/docs/rules.md). Do not modify their code or invent a Host protocol; operation/message IDs are not native idempotency keys. Stable Rust, no unsafe.
- Keep one durable business timeline and one public publish gate. Explicit user-authorized scope and actual native identities govern access. Never turn unknown, pending, or unavailable into success; privileged external effects require verified authority.
- Prefer orthogonal primitives and direct bounded queries. No parallel legacy state machine, unbounded background polling, automatic whole-node memory injection or new service. Preserve valid persisted data; migrations are offline and new-file-only.
- Tests use exact Host/TUI builds, isolated synthetic data and explicit scripted-vs-real-model labels. See SPEC §14 and measured validation artifacts. Never claim a public benchmark aggregate based on a smoke test.
- Use local English Conventional Commits without co-author trailers, stage explicit owned files. No remote push/tag without user authorization. Exclude real data, secrets, build products and temporary logs from repository and portable source backup.
