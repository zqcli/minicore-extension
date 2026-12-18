# minicore-ext-acp

> - **Purpose**: Overview of the reusable ACP driver.
> - **Baseline**: `0.24.0` · **Updated**: `2026-12-18`
> - **Update when**: Driver responsibilities or adapter registration change.

`AcpDriver` implements the Host extension contract
for stdio ACP peers. It owns session pooling, turn projection, compaction and
the loopback MCP bridge. Supply an `AcpAdapter` for peer-specific launch,
configuration and permissions. No adapter is registered automatically.

The transport bounds stdout lines at 16 MiB even when a peer never sends a
newline. A separate ring buffer keeps at most the last 8 KiB of stderr.

Local permission failures produce one redacted `po_` observation per ACP
call ID, including permission-only requests. A grant must reach the peer
before it is treated as delivered. Registered MCP executions are recorded
by the Host under `hc_` IDs; sparse progress notifications do not create
additional tool calls.

See the [workspace overview](../README.md).
