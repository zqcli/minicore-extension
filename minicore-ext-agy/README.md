# minicore-ext-agy

> - **Purpose**: Overview of the Antigravity extension package.
> - **Baseline**: `0.26.12` · **Updated**: `2026-12-23`
> - **Update when**: Package registration or profile responsibilities change.

One executable provides two independent commands. Follow the [installation
and configuration guide](../README.md) to register `agy` with Host and
`agy-quota` with the TUI.

## Host backend

Host starts `minicore-ext-agy serve` over stdio. It runs `AgyAdapter` with the
[ACP driver](../minicore-ext-acp/README.md), which handles the v4 handshake and
chunks streaming deltas to fit the 4 MiB Host frame limit. Reserve stdout for
JSON-RPC. `external_agent.command` selects the separate `agy` CLI for `agy acp`.
The adapter owns profile isolation, bridge plugin setup, permission classification
and peer-specific metadata. AGY supports durable resume and manual compaction.

Strict `recovery_scope` binds the AGY conversation ID to the Host Session for
its lifetime. Configuration changes, source switches and rebinds preserve the
ID. Host rejects an incompatible identity and keeps the original binding.
The scope follows the resolved storage directory, including symlinks.
Set `profile_dir` and `app_data_dir` directly; `args` cannot override them.

A bound Session cannot switch branches in place.
Use `/new` or `/fork` to obtain a new Host Session ID with an independent
AGY conversation.

Even after an interrupted first Turn, new input must reuse or resume the saved
ID. A failed resume preserves the ID. If the outcome of `session/new` is
unknown, the [ACP driver](../minicore-ext-acp/README.md) blocks another creation.

For a well-formed process RPC error, Host truncates the message to at most
2,048 UTF-8 bytes at a character boundary, replaces control characters
(including newlines), U+2028 and U+2029 with spaces, then prefixes `[ext:agy] `.

For Turns, Host accepts `fault_kind` values in the `TurnModel` class, external
Session not found (`4301`), invalid Host, Agent or Session configuration
(`1601`, `2101`, `3401`) and Session configuration conflict (`3402`). An
explicit authentication fault maps to `4204`; AGY's unclassified upstream ACP
errors map to `4299` even when the text mentions authentication. A missing or
unsupported kind defaults to `TURN_MODEL_REQUEST_FAILED` (`4211`), also used
when resume returns a different conversation ID. Remote compaction errors and
`failed` replies map to `SESSION_COMPACTION_FAILED` (`3702`).

Delivery tracking is independent of error classification: an uncertain
delivery never triggers automatic prompt replay.

`external_agent.prompt_idle_timeout_ms` (1–86,400,000 ms, default `model_timeout_ms`)
limits inactivity across the prompt and its Steers. Changing only this setting
preserves the remote identity. Setup and compaction keep their own timeouts.

Both turns and compaction launch AGY with an explicit platform, locale,
proxy and TLS environment allowlist. `$NAME` references in `env` resolve
only against that allowlist after Host credential exclusions. Excluded names
cannot be override targets or profile environment additions. Name matching
is case-sensitive on Unix and ASCII case-insensitive on Windows.
`MINICORE_*`, `AGY_*`, `ANTIGRAVITY_*`,
`GEMINI_HOME` and `SSH_CONNECTION` cannot be overridden through `env`.

Default and `~` profiles check exclusions before reading `HOME` or falling
back to `USERPROFILE`. If a required source is excluded, launch fails before
constructing `--gemini-dir` or writing the bridge plugin. Use an explicit
`profile_dir` without `~` to avoid home lookup.

## Quota panel

The `minicore-ext-agy` binary runs a terminal panel using `agy usage --json`.
With no account flags it checks `~/.gemini`. Each additional isolated account
uses an existing root containing `gemini/` and optional `home/` and `tmp/`.
The probe does not install or synchronize ACP plugins.

```sh
minicore-ext-agy quota --agy-bin /opt/agy --default --profile work=~/profiles/work --
```

End configured panel arguments with a literal `--`. The optional argument
after it is a case-insensitive profile name filter, never a launch option.
Use `--app-data-dir NAME` to override `antigravity-cli`. Prefer an absolute
executable path; bare names search only absolute PATH directories.

The top tab bar displays per-profile health dots and the tightest active
remaining percentage, plus an `All` overview tab when multiple accounts are
configured. The active profile owns the detail view, update time and switch
hints; disabled buckets render honestly as `paused` with no percentage or bar.
Colors follow Catppuccin Mocha on a transparent terminal background and fall
back to plain styling when `NO_COLOR` is set.

Use `Tab`/`Shift+Tab`, `←`/`→`, `h`/`l` or `1`–`9` to switch profiles, `a` to
toggle the multi-account overview (`Enter` opens the selected account),
`↑`/`↓`, `j`/`k` or `PgUp`/`PgDn` to scroll or move selection, `r` to refresh,
and `Esc`, `q`, `F6` or `Ctrl+C` to close. Mouse left-click selects tabs or
overview rows and the wheel scrolls or moves selection. The panel probes once
on launch and on manual refresh with no idle polling timer. `stale` identifies
a previous successful snapshot; its timestamp is not advanced on failure. Reset
times show relative countdowns alongside local `MM-DD HH:MM` timestamps.
