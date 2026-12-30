# minicore-ext-acp

> - **Purpose**: Overview of the reusable ACP driver.
> - **Baseline**: `0.26.13` · **Updated**: `2026-12-25`
> - **Update when**: Driver responsibilities or adapter registration change.

This library runs inside an independent extension process. Implement
`AcpAdapter` for peer-specific launch, configuration and permissions, then
call `minicore_ext_acp::serve(adapter).await` from the executable's `serve`
command. The library owns session pooling, Turn projection, compaction and
the loopback Streamable HTTP MCP bridge. The AGY executable's `quota` command
runs independently of this driver.

A successful `driver.turn` reply always includes its actual `delivery` state.
Host 0.26.13 treats a missing field as a protocol error, not as proof of delivery.

Keep stdout exclusively for the Host v4 JSON-RPC stream. The Host boundary
limits each encoded frame to 4 MiB. The driver splits model deltas and observed
tool output at UTF-8 boundaries, reserving space for JSON escaping and framing.
An oversized indivisible frame fails. The
separate ACP peer transport bounds stdout lines at 16 MiB even without a
newline. Child stderr is discarded and never included in faults.

`AcpAdapter::resume_capability()` defaults to `Durable`; adapters without durable
resume must override it. With `None`, successful delivery grants no continuity;
with `ProcessLocal`, only the same live ACP child can continue the conversation.
For `ProcessLocal`, Host bootstraps from history after that process is replaced.
The driver advertises manual compaction only when `resume_capability()` is
`Durable` and `compact_command()` returns `Some`. Compaction must be able to
resume the checkpoint in a fresh ACP process.

The pool isolates remote generations. All non-strict adapters advertise
`separate_session_prepare: true`. Non-strict `Durable` adapters also advertise
`adapter.id()` as their `resume_domain`. Host calls `driver.session.prepare`
to probe a saved conversation without
sending user input. Only a `session/resume` resource-not-found error (`-32002`)
with a matching `data.sessionId` confirms absence. Host can then bootstrap a
replacement from history in the same Turn, before dispatching the prompt.

Adapters providing `recovery_scope`, including AGY, advertise
`strict_recovery: true` and `separate_session_prepare: false`. They use the
runtime `recovery_scope` as their isolation domain, resolving the non-secret
storage identity under Host environment exclusions. They open the conversation
directly in `run_turn`. The Host sink records first creation:

1. Await `begin_remote_creation` to persist `Creating` before `session/new`.
2. On success, immediately await `persist_recovery` with the returned ID
   before sending any prompt.
3. Call `abort_remote_creation` only when creation is known not to have occurred.
   An unknown outcome (such as a lost reply) leaves `Creating`
   in place and blocks another `session/new`, even after restart.

Once bound, the driver can only reuse the live conversation or call
`session/resume` with the original ID. Resume does not call `persist_recovery`
again. A missing, mismatched or unavailable target fails without replacing
the binding or bootstrapping from text.

The prompt and Steers share one inactivity clock. Nonempty text or thought
deltas, advancing tool status or output size, tool completion, dispatched Steers
and replies reset it. Metadata, keepalives and repeated snapshots do not.
Approval waits and active Host MCP calls suspend it; Stop remains available.
Every prompt must finish with `end_turn` on a live peer. Once the newest replies,
earlier acknowledgements have one fixed budget left, with a distinct timeout
and no further Steers during that wait.

Adapters receive a `ToolEnvironmentExclusions` snapshot in `resolve_launch`
and `prepare_launch`. Check it before reading environment-derived inputs.
The driver rechecks exclusions over `driver.env_exclusions` before peer
launch or reuse. If the set changes, retry the rejected request to resolve
all inputs again.

Local permission failures produce one redacted `po_` observation per ACP
call ID, including permission-only requests. A grant must reach the peer
before it is treated as delivered. Registered MCP executions are recorded
by the Host under `hc_` IDs; sparse progress notifications do not create
additional tool calls.

See the [workspace overview](../README.md).
