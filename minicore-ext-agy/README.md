# minicore-ext-agy

> - **Purpose**: Overview of the Antigravity extension package.
> - **Baseline**: `0.26.4` · **Updated**: `2026-12-20`
> - **Update when**: Package registration or profile responsibilities change.

`AgyPackage` registers the Antigravity adapter for the [ACP driver](../minicore-ext-acp/README.md).
This crate owns profile isolation, bridge plugin setup, permission classification
and peer-specific metadata. See the [workspace overview](../README.md)
for explicit Host registration.
AGY advertises durable session resume and supports manual compaction.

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

The account marked `›` owns the visible quota, status and update time.
Use Tab or ←/→ to switch profiles, ↑/↓ or PgUp/PgDn to scroll,
`r` to refresh, and `q` or F6 to close. The panel probes once on launch and
on manual refresh. `stale` identifies a previous successful snapshot; its
timestamp is not advanced on failure. Reset times are local.
