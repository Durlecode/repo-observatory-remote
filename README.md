# repo-observatory-remote

**Decoupled online companion for [Repo Observatory](https://github.com/Durlecode/repo-observatory): zero-write Git remote probing, targeted `fetch --prune`, and read-only GitLab/GitHub forge intelligence.**

[![CI](https://github.com/Durlecode/repo-observatory-remote/actions/workflows/ci.yml/badge.svg)](https://github.com/Durlecode/repo-observatory-remote/actions/workflows/ci.yml)
![macOS Apple Silicon](https://img.shields.io/badge/macOS-Apple%20Silicon-black)
![Windows x64](https://img.shields.io/badge/Windows-x64-0078D6)
![Linux x64 & ARM64](https://img.shields.io/badge/Linux-x64%20%26%20ARM64-E95420)
![Rust Native](https://img.shields.io/badge/Rust-Native%20CLI%20%26%20MCP-DEA584)
![MCP Ready](https://img.shields.io/badge/MCP-Ready-6b46c1)
![MIT License](https://img.shields.io/badge/MIT-License-blue)

## Why a separate companion

[Repo Observatory](https://github.com/Durlecode/repo-observatory) is strictly offline, zero-port, and read-only by construction. `repo-observatory-remote` keeps that security boundary intact while solving its only blind spot — knowing when `origin` has moved, when a merge/pull request is open or conflicted, or when CI has failed:

- **Zero coupling with the offline core.** `repo-observatory-remote` reads Repo Observatory's `settings.json` (`root`, `repoGroups`, `excludedFolders`, `pinnedRepos`) in read-only mode and writes a versioned local snapshot (`remote-snapshot.json`, `schemaVersion: 1`, mode `0600` on Unix) inside the shared application data folder. Repo Observatory v0.8.0+ reads that local file completely offline and stays identical when the companion is not installed.
- **Zero working-tree mutations.** Never runs `pull`, `checkout`, `merge`, `rebase`, `commit`, or `push`. `probe` (`git ls-remote`) and `sync` (forge APIs) perform zero writes inside `.git/`. `fetch` is always opt-in, runs non-interactively (`GIT_TERMINAL_PROMPT=0`), skips locked repositories (`.git/index.lock` / `.git/shallow.lock`), and updates remote-tracking refs only (`git fetch --prune --no-auto-gc`).
- **Built for ~100 repositories and self-hosted GitLab.** Pure-Rust `.git/config` and local ref parsing, per-host concurrency semaphores, per-host circuit breakers (instant fail-fast off VPN), OS native TLS root certificates (`rustls-tls-native-roots` for corporate CAs), nested GitLab subgroup paths, and batched GraphQL queries on both GitLab and GitHub.
- **Zero stored tokens.** Reuses `ssh-agent`, `glab`, `gh`, or an explicit per-host environment variable resolved in memory only — never written to config, cache, or logs.

## Commands

All commands read `settings.json` from Repo Observatory's AppData directory by default and support `--root <DIR>`, `--data-dir <DIR>`, `--group <GROUP>`, `--repo <REPO>`, `--host <HOST>`, `--pinned`, `--no-cache`, and `--json`:

```bash
# List detected & configured remote hosts, resolved providers, and auth readiness (no network)
repo-observatory-remote hosts

# Add a self-hosted GitLab instance or SSH alias to remote-config.json (atomic 0600 write)
repo-observatory-remote hosts add gitlab-work --provider gitlab --api-url https://gitlab.intra.example.com --auth glab

# Diagnose DNS, OS TLS trust (corporate CAs), auth, and GraphQL/REST health per host
repo-observatory-remote hosts doctor
repo-observatory-remote hosts doctor --host gitlab-work --json

# Zero-write `git ls-remote` drift detection across the workspace or one group
repo-observatory-remote probe
repo-observatory-remote probe --group core --json

# Probe first, then fetch ONLY repositories whose origin actually moved
repo-observatory-remote fetch --drifted

# Sync read-only GitLab/GitHub MR/PRs, unresolved review discussions, review state, conflicts, CI + failed jobs, remote commits, and latest release
repo-observatory-remote sync
repo-observatory-remote sync --pinned

# Combined one-shot probe + sync with fixed TTL or 3-tier adaptive smart TTL (hot=5m, warm=15m, cold=2h)
repo-observatory-remote refresh --smart
repo-observatory-remote refresh --min-age 10m
repo-observatory-remote refresh --smart --fetch-drifted

# Read cached remote-snapshot.json or transition log (remote-events.json) completely offline
repo-observatory-remote status
repo-observatory-remote status --drifted
repo-observatory-remote status --submodules-drifted
repo-observatory-remote status --open-mrs
repo-observatory-remote status --unresolved
repo-observatory-remote status --current-branch-mr
repo-observatory-remote status --ci-failed --json
repo-observatory-remote status --changes --since 24h
repo-observatory-remote events --severity warning --limit 20 --json
```

## MCP stdio server

`repo-observatory-remote mcp` exposes a strict JSON-RPC 2.0 stdio server (protocol versions `2025-03-26`, `2025-06-18`, `2025-11-25`, 1 MiB line cap, `additionalProperties: false`, `structuredContent`).

Register the installed binary (or `./bin/repo-observatory-remote` from a source checkout) with `mcp` as its only argument:

```json
{
  "mcpServers": {
    "repo-observatory-remote": {
      "command": "/opt/homebrew/bin/repo-observatory-remote",
      "args": ["mcp"]
    }
  }
}
```

On Windows (Scoop or portable ZIP):

```json
{
  "mcpServers": {
    "repo-observatory-remote": {
      "command": "C:\\Users\\<you>\\scoop\\shims\\repo-observatory-remote.exe",
      "args": ["mcp"]
    }
  }
}
```

| Tool | Network / `.git/` | Description |
| :--- | :--- | :--- |
| `remote_hosts` | None / None | List detected & configured hosts, resolved providers, and auth readiness |
| `remote_doctor` | Remote / None | End-to-end host diagnostics (DNS, OS TLS trust, auth, GraphQL/REST smoke check + hints) |
| `remote_status` | None / None | Read cached `remote-snapshot.json` locally (`onlyDrifted`, `onlySubmoduleDrifted`, `onlyOpenRequests`, `onlyUnresolved`, `onlyCurrentBranchMr`, `onlyCiFailed`) |
| `remote_changes` | None / None | Read bounded snapshot transition events from `remote-events.json` (`since`, `severity`, `limit`) |
| `remote_probe` | Remote / None | Zero-write `git ls-remote` drift check (`drifted`, `upstreamGone`, `latestTag`, and deduplicated `.gitmodules` remote drift) |
| `remote_sync` | Remote / None | Read-only GitLab/GitHub MR/PR, unresolved discussions, branch correlation, CI, remote commits, and release sync |
| `remote_refresh` | Remote / Optional | Combined probe + sync with `minAgeSeconds` or `smart` 3-tier TTL and opt-in `fetchDrifted` (default `false`) |
| `remote_fetch` | Remote / `refs/remotes/*` | Explicit `git fetch --prune --no-auto-gc` (`driftedOnly` defaults to `true`, skips locked repos) |

## Self-hosted GitLab & SSH aliases (`remote-config.json`)

`gitlab.com` and `github.com` work with zero configuration. Other remotes work automatically in Git-only mode (`probe` / `fetch`).

To map an intranet/self-hosted GitLab instance or an `~/.ssh/config` host alias, use `hosts add` (writes `remote-config.json` atomically with `0600` permissions) and verify with `hosts doctor`:

```bash
repo-observatory-remote hosts add gitlab-work \
  --provider gitlab \
  --api-url https://gitlab.intra.example.com \
  --auth glab \
  --concurrency 4

repo-observatory-remote hosts doctor --host gitlab-work
```

Config file location (inside Repo Observatory's data directory):

- **macOS:** `~/Library/Application Support/dev.durlecode.repo-observatory/remote-config.json`
- **Windows:** `%APPDATA%\dev.durlecode.repo-observatory\remote-config.json`
- **Linux:** `$XDG_DATA_HOME/dev.durlecode.repo-observatory/remote-config.json` (or `~/.local/share/...`)

```json
{
  "schemaVersion": 1,
  "defaultMaxConcurrency": 6,
  "defaultTimeoutSecs": 15,
  "circuitBreakerThreshold": 3,
  "hosts": {
    "gitlab-work": {
      "provider": "gitlab",
      "apiUrl": "https://gitlab.intra.example.com",
      "auth": { "source": "glab" },
      "maxConcurrency": 4
    }
  }
}
```

Supported `auth.source` values: `"auto"` (default), `"glab"`, `"gh"`, `"env"` (with `"envVar": "MY_GITLAB_TOKEN"`), or `"none"`. Raw tokens are never stored in `remote-config.json`.

## Install (macOS, Windows & Linux)

### macOS — Homebrew

```bash
brew tap durlecode/tap
brew install durlecode/tap/repo-observatory-remote
```

### Windows — Scoop

```powershell
scoop bucket add durlecode https://github.com/Durlecode/scoop-bucket
scoop install durlecode/repo-observatory-remote
```

### Prebuilt GitHub Releases (macOS, Windows & Linux)

Download the matching archive from [GitHub Releases](https://github.com/Durlecode/repo-observatory-remote/releases):

- **macOS (Apple Silicon):** `repo-observatory-remote-<version>-aarch64-apple-darwin.tar.gz`
- **Windows (x64):** `repo-observatory-remote-<version>-x86_64-pc-windows-msvc.zip`
- **Linux (`x86_64` & `aarch64`):** `repo-observatory-remote-<version>-x86_64-unknown-linux-gnu.tar.gz` / `repo-observatory-remote-<version>-aarch64-unknown-linux-gnu.tar.gz`
- `SHA256SUMS.txt` — unified SHA-256 checksums for all archives.

Verify both checksum and GitHub Build Provenance before running:

```bash
shasum -a 256 -c SHA256SUMS.txt --ignore-missing
gh attestation verify repo-observatory-remote-<version>-aarch64-apple-darwin.tar.gz --repo Durlecode/repo-observatory-remote
```

### Build from source

Prerequisites: Rust stable (`rustc`, `cargo`, MSRV 1.80) and `git` in `PATH`.

```bash
cargo build --release
./bin/repo-observatory-remote hosts
```

## Optional background refresh

To keep Repo Observatory v0.8.0+ fresh automatically without keeping a resident daemon in memory, schedule `repo-observatory-remote refresh --smart` (hot 5m / warm 15m / cold 2h) or `refresh --min-age 10m` every 15 minutes (zero `.git/` writes):

<details>
<summary><strong>macOS — LaunchAgent (every 15 minutes while awake)</strong></summary>

Save as `~/Library/LaunchAgents/local.repo-observatory-remote.plist` (replace `/opt/homebrew/bin/repo-observatory-remote` with your binary path and `/Users/<you>` with your home directory):

```xml
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>local.repo-observatory-remote</string>
  <key>ProgramArguments</key>
  <array>
    <string>/opt/homebrew/bin/repo-observatory-remote</string>
    <string>refresh</string>
    <string>--min-age</string>
    <string>10m</string>
  </array>
  <key>StartInterval</key>
  <integer>900</integer>
  <key>ThrottleInterval</key>
  <integer>60</integer>
  <key>RunAtLoad</key>
  <true/>
</dict>
</plist>
```

Load once with `launchctl bootstrap "gui/$(id -u)" ~/Library/LaunchAgents/local.repo-observatory-remote.plist`.

</details>

<details>
<summary><strong>Windows — Task Scheduler (every 15 minutes, current user)</strong></summary>

```powershell
$action = New-ScheduledTaskAction -Execute "repo-observatory-remote.exe" -Argument "refresh --min-age 10m"
$trigger = New-ScheduledTaskTrigger -Once -At (Get-Date) -RepetitionInterval (New-TimeSpan -Minutes 15)
Register-ScheduledTask -TaskName "RepoObservatoryRemoteRefresh" -Action $action -Trigger $trigger -Description "Refresh Repo Observatory remote-snapshot.json"
```

</details>

<details>
<summary><strong>Linux — systemd user timer (every 15 minutes)</strong></summary>

Create `~/.config/systemd/user/repo-observatory-remote.service` and `.timer`, then run `systemctl --user enable --now repo-observatory-remote.timer`:

```ini
# repo-observatory-remote.service
[Unit]
Description=Refresh Repo Observatory remote-snapshot.json

[Service]
Type=oneshot
ExecStart=%h/.local/bin/repo-observatory-remote refresh --min-age 10m
```

```ini
# repo-observatory-remote.timer
[Unit]
Description=Periodic refresh for repo-observatory-remote

[Timer]
OnBootSec=2m
OnUnitActiveSec=15m
Persistent=true

[Install]
WantedBy=timers.target
```

</details>

## Trust boundary & verification

- `repo-observatory-remote` never opens a listening port, never collects telemetry, never persists credentials, and scrubs embedded URL userinfo from every error message.
- `remote-snapshot.json` is written atomically (`0600` on Unix, with Windows rename retries) and capped at 8 MiB.
- Verify locally from source:

```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```

## License

[MIT](LICENSE)
