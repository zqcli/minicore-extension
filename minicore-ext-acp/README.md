# minicore-ext-acp

> - **Purpose**: Overview of the reusable ACP driver.
> - **Baseline**: `0.26.8` · **Updated**: `2026-12-21`
> - **Update when**: Driver responsibilities or adapter registration change.

`AcpDriver` implements the Host extension contract
for stdio ACP peers. It owns session pooling, turn projection, compaction and
the loopback MCP bridge. Supply an `AcpAdapter` for peer-specific launch,
configuration and permissions. No adapter is registered automatically.

The driver uses the `Unscoped` policy for resumable adapters and disables resume for `None`.
`AcpAdapter::resume_capability()` defaults to `Durable`; adapters without durable
resume must override it. With `None`, successful delivery grants no continuity;
with `ProcessLocal`, only the same live ACP child can continue the conversation.
For `ProcessLocal`, Host bootstraps from history after that process is replaced.
The driver advertises manual compaction only when `resume_capability()` is
`Durable` and `compact_command()` returns `Some`. Compaction must be able to
resume the checkpoint in a fresh ACP process.

The pool isolates remote generations. For replaceable adapters, resume preparation
sends no user input. Only a `session/resume` resource-not-found error (`-32002`)
with a matching `data.sessionId` establishes that the conversation is missing.
Where allowed, text bootstrap replaces the first prompt.

Adapters providing `recovery_scope` opt into strict recovery. They resolve
their non-secret storage identity under Host environment exclusions and open
the conversation directly in `run_turn`. The Host sink records first creation:

1. Await `begin_remote_creation` to persist `Creating` before `session/new`.
2. On success, immediately await `persist_recovery` with the returned ID
   before sending any prompt.
3. Call `abort_remote_creation` only when the peer explicitly confirms that
   creation failed. An unknown outcome (such as a lost reply) leaves `Creating`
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

The Host assigns model step indices through `begin_model_step()`; approval
requests no longer take a peer call ID. The runner passes
`ExternalDriverResolveRequest::tool_specs` directly to the loopback MCP server
and launch fingerprint, replacing the `mcp_specs_builder` closure.

Adapters receive the Host's live `ToolEnvironmentExclusions` in `resolve_launch`
and `prepare_launch`. Check it before reading environment-derived inputs.
For turns and compaction, the pool snapshots names before preparation and
rechecks them after acquiring the session lock and immediately before spawn.
If the set changes, retry the rejected request to resolve all inputs again.

The transport bounds stdout lines at 16 MiB even when a peer never sends a
newline. Child stderr is discarded and never included in faults.

Local permission failures produce one redacted `po_` observation per ACP
call ID, including permission-only requests. A grant must reach the peer
before it is treated as delivered. Registered MCP executions are recorded
by the Host under `hc_` IDs; sparse progress notifications do not create
additional tool calls.

See the [workspace overview](../README.md).
