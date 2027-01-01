# Parallel development boundaries

Normative spec: SPEC.md v2.1. Host and TUI 0.28.0 base pins in §2; current installation requires matching Host/TUI 0.28.3 for granted root session.delegate and native turn.delegate and the current-state broad observation baseline; no new extension-side observation RPC or TUI UI changes. Product package/binary: minicore-ext-superagent; installed extension ID: superagent.

One server owns a SQLite Store and knowledge writer; local PTY uses authenticated loopback IPC only. Shared business identity is `common::CallContext` derived from native Host context. JSON at the process and IPC boundary, typed action validation inside each module. The Host bridge never owns a duplicate Task or publish state.

Module owners:
- store/: Store lifecycle, schema v7, stable business operations, ingress/task/report/execution/claims/schedules/triggers/projections.
- host/: actual v4 stdio handshake, trusted identities/hook, Automation transport, scheduler and recovery.
- knowledge/: SQLite structured memory, authoritative MD, FTS and evidence/guard.
- ui/: PTY and user operations; no DB access.
- ipc.rs/tools.rs/common.rs/main.rs/lib.rs/Cargo.toml: integration and commands/config (lead).

The user-facing IPC and tools are §8, §9.1. Do not invent Host methods or represent mocked outcomes as actual Host outcomes. For fixture runs and benchmark reports distinguish native host, scripted provider, online model and public evaluator results. Coordinate shared contracts before changing another module. Commit only owned files. No remote push.

External adapters own collection and source-specific filtering. The private loopback ingress authenticates a source with its dedicated credential; the Store alone resolves an opaque Trigger ID, records a source event and authorizes its effect. Schedules and Triggers share execution, reports and the wake path, not a second queue. See [external triggers](external-triggers.md).
