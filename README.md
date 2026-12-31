# minicore-extension

This repository ships independent process extensions for MiniCore. Install only
the extensions you need; neither Host nor TUI compiles in these standalone
extensions. The AGY adapter uses one `minicore-ext-agy` binary and a separate
Antigravity CLI (`agy`). Super-agent ships as a single Rust executable with SQLite FTS5.

| Component | Compatibility and responsibility |
| --- | --- |
| `minicore-host` ≥ 0.26.12 | Starts `minicore-ext-agy serve` over stdio. Process protocol v4 must advertise `driver.strict_recovery`, `driver.idle_timeout` and `driver.host_tool_cancel` in `host_capabilities`. |
| `minicore-tui` ≥ 0.26.12 | Uses the process backend through Host. Independently launches `minicore-ext-agy quota` as an interactive terminal panel. |
| [minicore-ext-agy](minicore-ext-agy/README.md) | Adapts `agy acp` to Host and queries `agy usage --json` for the panel. |
| [minicore-ext-acp](minicore-ext-acp/README.md) | Reusable ACP driver library for extension authors; no separate executable to install. |
| [minicore-ext-superagent](minicore-ext-superagent/README.md) | Rust process extension for Router, Workers, memory Helpers, tasks, recall, Chat, Work and Active Executors (superagent 0.28.0, Host/TUI 0.28.0, process protocol v4). |

**AGY upgrade order:** stop old clients, upgrade the TUI (and any standalone Host),
then enable the process entry below. An older TUI with a static `agy` package
conflicts with a process package of the same ID. Keep the existing data root.

## Super-agent

Download `minicore-ext-superagent-<version>-<target>` from a successful CI run
for Linux x86-64, Intel macOS or Windows x86-64. The same executable runs the
`serve` backend and `chat` workspace, including Work and Active Executors.
Follow the [Super-agent guide](minicore-ext-superagent/README.md) to configure
the native Agents (Chinese role instructions; use `example/` from the same
branch or commit), bind a Router session and
connect both commands to one ledger. Superagent 0.28.0 uses the matched
Host/TUI 0.28.0 process API; AGY/ACP retain their independent 0.26.13 versions.

## AGY adapter setup

### 1. Check prerequisites

Run as the account that will launch MiniCore. Record the absolute CLI path with
`command -v agy` (macOS/Linux) or `(Get-Command agy -CommandType Application).Source`
(PowerShell). If missing, install the Antigravity CLI before continuing.

```sh
minicore-tui --version
agy --help
agy models
agy usage --json
```

Check for the `acp` subcommand and a successful account response. If signed
out, run `agy login` interactively and repeat the account checks. Record a
model ID available to this account. Do not copy credentials into JSON or logs.

`--config-dir` overrides `~/.minicore/config`; `--data-root` independently
defaults to `~/.minicore/data`. Use the same directories at startup and during
verification. On a fresh installation run `minicore-tui` once with the chosen
flags to scaffold missing starter files (exit 1 when it creates `host.json`).
Review the generated provider settings and `roles/coding.json` before editing.

### 2. Build or download, then install

For a source build use stable Rust (minimum 1.90) from this workspace root.
The commands assume Cargo's default target directory. For a prebuilt binary,
choose a trusted release package when available or the successful CI run's
`minicore-ext-agy-0.26.13-<target>` artifact. Extract it, work from the directory
containing `SHA256SUMS`, and **replace the build and `src` lines** with the
corresponding download instructions below. Other platforms or architectures
(such as Apple silicon macOS) can build from source with the commands below.

| System | Target | Verify extracted files |
| --- | --- | --- |
| Linux x86-64 | `x86_64-unknown-linux-gnu` | `sha256sum -c SHA256SUMS` |
| macOS Intel | `x86_64-apple-darwin` | `shasum -a 256 -c SHA256SUMS` |
| Windows x86-64 | `x86_64-pc-windows-msvc` | Compare `(Get-FileHash .\minicore-ext-agy.exe -Algorithm SHA256).Hash` with the executable entry in `Get-Content .\SHA256SUMS`. |

Stop on a checksum mismatch. For an upgrade stop the running backend and panel
before replacing the executable. On **macOS or Linux**, for a verified download
set `src=./minicore-ext-agy` instead of the first two lines:

```sh
cargo build --release --locked --bin minicore-ext-agy
src=target/release/minicore-ext-agy
dest="$HOME/.minicore/extensions/agy"
mkdir -p "$dest"
cp "$src" "$dest/minicore-ext-agy"
chmod +x "$dest/minicore-ext-agy"
"$dest/minicore-ext-agy" --version
```

On **Windows** (PowerShell, MSVC toolchain), for a verified download set
`$src = '.\minicore-ext-agy.exe'` instead of the first two lines:

```powershell
cargo build --release --locked --bin minicore-ext-agy
$src = 'target\release\minicore-ext-agy.exe'
$dest = Join-Path $env:USERPROFILE '.minicore\extensions\agy'
New-Item -ItemType Directory -Force -Path $dest | Out-Null
Copy-Item $src -Destination $dest
& "$dest\minicore-ext-agy.exe" --version
```

Expect version `0.26.13`. The recommended paths are
`~/.minicore/extensions/agy/minicore-ext-agy` and
`%USERPROFILE%\.minicore\extensions\agy\minicore-ext-agy.exe`.
Host does not scan these directories. Explicitly configure the absolute path
in `extensions.json`. Use expanded paths, e.g.
`C:/Users/alex/.minicore/extensions/agy/minicore-ext-agy.exe` on Windows.

### 3. Merge configuration

**Back up the active configuration. Never overwrite existing files or entire
collections with these examples.** Merge extensions and providers by map key,
panels by `id`, models by `name`, and Agent files by `key` across `agents/`.
Preserve all unrelated entries and local settings. Stop and resolve conflicting
IDs before changing them. Replace both example executable paths everywhere.
Never store real keys or tokens here; use `"$ENV_VAR"` only in fields supporting
environment references. AGY requires no HTTP provider secret.

### `<config-dir>/extensions.json`

Host launches the outer **extension** command with `serve`. The optional
`agy-quota` UI-only entry uses the same binary. Keep the final `--` so the
TUI's optional profile filter cannot become a launch option.

```json
{
  "extensions": {
    "agy": {
      "enabled": true,
      "backend": {
        "kind": "process",
        "process": {
          "command": "/home/alex/.minicore/extensions/agy/minicore-ext-agy",
          "args": ["serve"],
          "shutdown_timeout_ms": 10000
        },
        "grants": { "driver": true, "driver_approval": true },
        "required": { "driver": true }
      }
    },
    "agy-quota": {
      "enabled": true,
      "ui": { "tui": { "panels": [
        {
          "id": "quota",
          "title": "AGY quota",
          "slot": "modal",
          "command": "/home/alex/.minicore/extensions/agy/minicore-ext-agy",
          "args": ["quota", "--agy-bin", "/home/alex/.local/bin/agy", "--default", "--"]
        }
      ] } }
    }
  }
}
```

### `<config-dir>/host.json`

Keep your default model. `agy/chat` is a local alias; replace `model` with the
ID from `agy models` and set `context_window` to the actual model limit. Omit
HTTP credentials, base URL, headers, `network` and `request_timeout_ms` on this
external provider. Extension declarations belong only in `extensions.json`.

```json
{
  "providers": { "agy": { "api": "agy" } },
  "models": [
    {
      "name": "agy/chat",
      "provider": "agy",
      "model": "replace-with-agy-model-id",
      "context_window": 128000,
      "reasoning": ["auto"],
      "supports_tools": true
    }
  ]
}
```

### `<config-dir>/agents/agy.json`

For the default account (`~/.gemini`), point the inner `external_agent.command`
at the **downstream CLI**. The adapter adds `acp` and profile options. Use an
existing Role filename stem if `roles/coding.json` is absent.

```json
{
  "key": "agy",
  "name": "AGY",
  "role": "coding",
  "source": "agy",
  "external_agent": { "command": "/home/alex/.local/bin/agy" },
  "session_defaults": { "model": "agy/chat" }
}
```

For a second, already authenticated account, merge a separate declaration in
`agents/agy-work.json`. `profile_dir` is the root **above** `gemini/`; optional
`home/` and `tmp/` isolate home and temporary files. `app_data_dir` is one
relative directory name. Verify access to the selected model on this account.

```json
{
  "key": "agy-work",
  "name": "AGY Work",
  "role": "coding",
  "source": "agy",
  "external_agent": {
    "command": "/home/alex/.local/bin/agy",
    "profile_dir": "/home/alex/.local/share/agy-profiles/work",
    "app_data_dir": "antigravity-cli"
  },
  "session_defaults": { "model": "agy/chat" }
}
```

To include both accounts in the panel, insert `"--profile", "work=/home/alex/.local/share/agy-profiles/work"`
before the trailing `"--"`. For an existing Agent retain its original `key`,
`source: "agy"`, model alias and storage identity. Strict recovery binds each
Host Session to its original AGY conversation. A failed resume stops the Turn;
it never creates a substitute conversation. Use `/new` for a fresh Session.

### 4. Verify the complete path

1. Start `minicore-tui --config-dir ~/.minicore/config` with your actual flags.
   Use `/reload` after edits. Success proves only that Host published the
   candidate configuration. Check for Session migration errors separately.
2. Select AGY via `/agents` and send a real Turn: “Remember the marker
   `orchid-472` and reply OK.” Wait for a completed reply.
3. In the same Session ask: “Call `find_history` with query `orchid-472` and
   report the matching prior message.” Inspect the actual Host tool call and
   successful result, not just the assistant's answer. No explicit tool list
   entry is needed for `find_history` with `supports_tools: true`.
4. Open `/usage session` and inspect recorded activity and available usage for
   those Turns. Restart with the same data root, reopen that Session and verify
   another Turn can resume it.
5. Open `/agy-quota:ui:quota` and refresh with `r`. This checks the independent
   local panel and CLI account. An open panel cannot establish backend readiness.

## Troubleshooting and trust boundary

| Symptom | Check |
| --- | --- |
| Initialization rejected | Verify the running Host version, v4 and all three `host_capabilities` above. Grants cannot add missing protocol support. |
| Duplicate `agy` ID | Stop the old static TUI or embedder. Keep one backend and a distinct `agy-quota` panel ID. |
| Executable missing or denied | Check expanded absolute paths, Unix execute permission, Windows `.exe`, and the active `--config-dir`. Check both the extension and CLI paths. |
| Authentication or model failure | Check login and model access in the selected profile. Default-account success does not validate an isolated account. |
| HTTP MCP unavailable | Verify the selected `agy acp` advertises HTTP MCP and can reach the extension's loopback Streamable HTTP bridge. Check local firewall and proxy exclusions. |
| Recovery blocked | Restore the original profile and conversation; an uncertain first creation also blocks another creation. Do not edit Session metadata to bypass recovery. |

Only run trusted executables. Host uses `env_remove` for known credential names
when starting the extension; other variables may be inherited. Before starting
`agy acp`, the extension uses `env_clear`, builds a platform/locale/proxy/TLS
allowlist plus profile settings and checks dynamic `driver.env_exclusions`
again. If exclusions change during preparation, retry with current settings.
Neither process grants nor credential filtering provide an OS sandbox.
