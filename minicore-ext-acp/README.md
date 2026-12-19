# minicore-ext-acp

> - **Purpose**: Overview of the reusable ACP driver.
> - **Baseline**: `0.26.2` · **Updated**: `2026-12-19`
> - **Update when**: Driver responsibilities or adapter registration change.

`AcpDriver` implements the Host extension contract
for stdio ACP peers. It owns session pooling, turn projection, compaction and
the loopback MCP bridge. Supply an `AcpAdapter` for peer-specific launch,
configuration and permissions. No adapter is registered automatically.

The driver uses the `Unscoped` policy for resumable adapters and disables resume for `None`.
`AcpAdapter::resume_capability()` defaults to `Durable`; adapters without durable
resume must override it. With `None`, successful delivery grants no continuity;
with `ProcessLocal`, only the same live ACP child can continue the conversation.
The Host bootstraps from its history after that process is replaced.
The driver advertises manual compaction only when `resume_capability()` is
`Durable` and `compact_command()` returns `Some`. Compaction must be able to
resume the checkpoint in a fresh ACP process.

The pool isolates remote generations. Resume preparation
sends no user input. Only a `session/resume` resource-not-found error (`-32002`)
with a matching `data.sessionId` establishes that the conversation is missing.
Text bootstrap replaces the first prompt, and every prompt and steer must finish
with `end_turn` on a live peer before the driver confirms continuity.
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
newline. A separate ring buffer keeps at most the last 8 KiB of stderr.

Local permission failures produce one redacted `po_` observation per ACP
call ID, including permission-only requests. A grant must reach the peer
before it is treated as delivered. Registered MCP executions are recorded
by the Host under `hc_` IDs; sparse progress notifications do not create
additional tool calls.

See the [workspace overview](../README.md).
