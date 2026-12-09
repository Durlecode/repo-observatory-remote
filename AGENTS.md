# repo-observatory-remote — Agent Guidelines

- Decoupled Rust companion for `repo-observatory` (`dev.durlecode.repo-observatory`). Keep `repo-observatory` strictly offline; all remote Git (`ls-remote`, explicit `fetch`) and forge API (GitLab/GitHub) traffic lives here.
- Never mutate a repository working tree or `HEAD` (no `pull`, `checkout`, `merge`, `rebase`, `commit`, `push`, or branch creation/deletion). `probe` and `sync` must perform zero writes inside `.git/`; `fetch` updates remote-tracking refs only (`git fetch --prune --no-auto-gc`), skips locked repositories (`.git/index.lock` / `.git/shallow.lock`), and runs non-interactively (`GIT_TERMINAL_PROMPT=0`).
- Read `settings.json` from the Repo Observatory data directory in strictly read-only mode (`root`, `excludedFolders`, `pinnedRepos`, `repoGroups`) and match Repo Observatory's stable 20-hex SHA-256 `repository_id` contract.
- Write `remote-snapshot.json` atomically (`0600` on Unix) with a versioned schema (`schemaVersion: 1`). Never persist plaintext tokens or credentials in `remote-config.json`, `remote-snapshot.json`, logs, or error messages.
- Use OS native TLS root verification (`rustls-tls-native-roots`), per-host concurrency semaphores, and per-host circuit breakers so self-hosted/intranet GitLab instances and offline/VPN-disconnected states degrade cleanly across ~100 repositories.
- Verification gates: `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `cargo test`.
