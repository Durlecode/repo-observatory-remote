use std::collections::HashMap;
use std::env;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use tokio::io::AsyncReadExt;
use tokio::process::Command;

use crate::cache::now_iso;
use crate::contracts::{FetchInfo, FetchStatus, ProbeInfo};
use crate::discovery::DiscoveredRepo;
use crate::error::sanitize_message;
use crate::remote_url::{read_local_ref_sha, read_local_remote_head_branch};

const MAX_OUTPUT_BYTES: usize = 2 * 1024 * 1024;
const LOCK_FILES: &[&str] = &[
    "index.lock",
    "shallow.lock",
    "FETCH_HEAD.lock",
    "packed-refs.lock",
    "HEAD.lock",
];

#[derive(Debug, Clone)]
pub enum GitOpFailure {
    HostConnectivity(String),
    RepoError(String),
}

impl GitOpFailure {
    pub fn message(&self) -> &str {
        match self {
            Self::HostConnectivity(m) | Self::RepoError(m) => m,
        }
    }
}

/// Checks whether any Git lock file is active in `git_dir` or `common_dir` so `fetch` never
/// collides with an active coding agent or concurrent Git operation.
pub fn has_active_git_lock(repo: &DiscoveredRepo) -> Option<&'static str> {
    LOCK_FILES.iter().copied().find(|lock| {
        repo.git_meta.git_dir.join(lock).exists() || repo.git_meta.common_dir.join(lock).exists()
    })
}

/// Executes a strictly zero-write `git ls-remote --symref --heads --tags <remote>` and compares
/// remote SHAs against local tracking refs to detect drift without mutating `.git/`.
pub async fn probe_repository(
    repo: &DiscoveredRepo,
    timeout: Duration,
) -> Result<ProbeInfo, GitOpFailure> {
    let remote_name = repo
        .git_meta
        .remote_name
        .as_deref()
        .ok_or_else(|| GitOpFailure::RepoError("Repository has no configured remote".into()))?;

    let args = [
        "-C",
        repo.path.to_str().unwrap_or("."),
        "--no-pager",
        "ls-remote",
        "--symref",
        "--heads",
        "--tags",
        remote_name,
    ];

    let output = run_git(&args, timeout).await?;
    let parsed = parse_ls_remote(&output.stdout);

    let default_branch = parsed
        .symref_head_branch
        .clone()
        .or_else(|| read_local_remote_head_branch(&repo.git_meta.common_dir, remote_name))
        .or_else(|| {
            if parsed.heads.contains_key("main") {
                Some("main".to_string())
            } else if parsed.heads.contains_key("master") {
                Some("master".to_string())
            } else {
                None
            }
        });

    let remote_head_sha = default_branch
        .as_deref()
        .and_then(|b| parsed.heads.get(b).cloned())
        .or_else(|| parsed.head_sha.clone());

    let local_tracking_sha = default_branch.as_deref().and_then(|b| {
        read_local_ref_sha(
            &repo.git_meta.common_dir,
            &format!("refs/remotes/{remote_name}/{b}"),
        )
    });

    let current_branch = repo.git_meta.current_branch.clone();
    let (current_upstream, current_remote_sha, current_local_tracking_sha, upstream_gone) = match (
        repo.git_meta.upstream_remote.as_deref(),
        repo.git_meta.upstream_branch.as_deref(),
    ) {
        (Some(up_remote), Some(up_branch)) if up_remote == remote_name => {
            let upstream_label = format!("{up_remote}/{up_branch}");
            let local_sha = read_local_ref_sha(
                &repo.git_meta.common_dir,
                &format!("refs/remotes/{up_remote}/{up_branch}"),
            );
            let remote_sha = parsed.heads.get(up_branch).cloned();
            let gone = remote_sha.is_none();
            (Some(upstream_label), remote_sha, local_sha, gone)
        }
        _ => (None, None, None, false),
    };

    let default_drifted = match (&remote_head_sha, &local_tracking_sha) {
        (Some(remote), Some(local)) => remote != local,
        (Some(_), None) => true,
        _ => false,
    };

    let current_drifted = match (&current_remote_sha, &current_local_tracking_sha) {
        (Some(remote), Some(local)) => remote != local,
        (Some(_), None) => true,
        _ => false,
    };

    Ok(ProbeInfo {
        checked_at: now_iso(),
        default_branch,
        remote_head_sha,
        local_tracking_sha,
        current_branch,
        current_upstream,
        current_remote_sha,
        current_local_tracking_sha,
        upstream_gone,
        drifted: default_drifted || current_drifted || upstream_gone,
        remote_branch_count: parsed.heads.len(),
        latest_tag: parsed.latest_tag,
        submodules: Vec::new(),
    })
}

/// Executes an explicit, non-interactive `git fetch --prune --no-auto-gc <remote>` updating only
/// remote-tracking refs. Never modifies the working tree or `HEAD`.
pub async fn fetch_repository(
    repo: &DiscoveredRepo,
    timeout: Duration,
) -> Result<FetchInfo, GitOpFailure> {
    let Some(remote_name) = repo.git_meta.remote_name.as_deref() else {
        return Ok(FetchInfo {
            fetched_at: now_iso(),
            status: FetchStatus::SkippedNoRemote,
            updated_refs: 0,
            pruned_refs: 0,
            message: Some("No configured remote".into()),
        });
    };

    if let Some(lock) = has_active_git_lock(repo) {
        return Ok(FetchInfo {
            fetched_at: now_iso(),
            status: FetchStatus::SkippedLocked,
            updated_refs: 0,
            pruned_refs: 0,
            message: Some(format!("Skipped because {lock} is active")),
        });
    }

    let args = [
        "-C",
        repo.path.to_str().unwrap_or("."),
        "--no-pager",
        "-c",
        "gc.auto=0",
        "-c",
        "fetch.recurseSubmodules=false",
        "fetch",
        "--prune",
        "--no-auto-gc",
        remote_name,
    ];

    let output = run_git(&args, timeout).await?;
    let (updated_refs, pruned_refs) = count_fetch_ref_updates(&output.stderr);
    let status = if updated_refs > 0 || pruned_refs > 0 {
        FetchStatus::Updated
    } else {
        FetchStatus::UpToDate
    };

    Ok(FetchInfo {
        fetched_at: now_iso(),
        status,
        updated_refs,
        pruned_refs,
        message: None,
    })
}

pub(crate) struct CmdOutput {
    pub(crate) stdout: String,
    pub(crate) stderr: String,
}

pub(crate) async fn run_git(args: &[&str], timeout: Duration) -> Result<CmdOutput, GitOpFailure> {
    let mut cmd = Command::new("git");
    cmd.args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_PAGER", "cat")
        .env("LC_ALL", "C");

    // Ensure SSH never blocks on interactive host-key or passphrase prompts while preserving
    // user ~/.ssh/config and ssh-agent.
    if env::var_os("GIT_SSH_COMMAND").is_none() {
        cmd.env(
            "GIT_SSH_COMMAND",
            "ssh -o BatchMode=yes -o ConnectTimeout=8",
        );
    }

    #[cfg(windows)]
    {
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        cmd.creation_flags(CREATE_NO_WINDOW);
    }

    let mut child = cmd.spawn().map_err(|e| {
        GitOpFailure::RepoError(sanitize_message(&format!("Failed to spawn git: {e}")))
    })?;

    let mut stdout = child.stdout.take();
    let mut stderr = child.stderr.take();

    let read_stdout = async {
        let mut buf = Vec::new();
        if let Some(ref mut out) = stdout {
            let mut limited = out.take(MAX_OUTPUT_BYTES as u64);
            let _ = limited.read_to_end(&mut buf).await;
        }
        buf
    };
    let read_stderr = async {
        let mut buf = Vec::new();
        if let Some(ref mut err) = stderr {
            let mut limited = err.take(256 * 1024);
            let _ = limited.read_to_end(&mut buf).await;
        }
        buf
    };

    let combined = async {
        let (out_bytes, err_bytes, status) = tokio::join!(read_stdout, read_stderr, child.wait());
        (out_bytes, err_bytes, status)
    };

    match tokio::time::timeout(timeout, combined).await {
        Ok((out_bytes, err_bytes, Ok(status))) => {
            let stdout_str = String::from_utf8_lossy(&out_bytes).into_owned();
            let stderr_str = String::from_utf8_lossy(&err_bytes).into_owned();
            if status.success() {
                Ok(CmdOutput {
                    stdout: stdout_str,
                    stderr: stderr_str,
                })
            } else {
                let msg = sanitize_message(if stderr_str.trim().is_empty() {
                    "git command exited with non-zero status"
                } else {
                    &stderr_str
                });
                if is_connectivity_error(&stderr_str) {
                    Err(GitOpFailure::HostConnectivity(msg))
                } else {
                    Err(GitOpFailure::RepoError(msg))
                }
            }
        }
        Ok((_, _, Err(err))) => Err(GitOpFailure::RepoError(sanitize_message(&format!(
            "Failed to wait for git: {err}"
        )))),
        Err(_) => {
            let _ = child.kill().await;
            Err(GitOpFailure::HostConnectivity(format!(
                "git command timed out after {}s",
                timeout.as_secs()
            )))
        }
    }
}

fn is_connectivity_error(stderr: &str) -> bool {
    let lower = stderr.to_ascii_lowercase();
    let patterns = [
        "could not resolve host",
        "could not resolve hostname",
        "connection timed out",
        "operation timed out",
        "connection refused",
        "network is unreachable",
        "no route to host",
        "connection reset by peer",
        "kex_exchange_identification",
        "banner exchange",
        "failed to connect to",
        "unable to access",
        "ssl certificate problem",
    ];
    patterns.iter().any(|p| lower.contains(p))
}

#[derive(Clone, Default)]
pub(crate) struct LsRemoteParsed {
    pub(crate) symref_head_branch: Option<String>,
    pub(crate) head_sha: Option<String>,
    pub(crate) heads: HashMap<String, String>,
    pub(crate) latest_tag: Option<String>,
}

pub(crate) fn parse_ls_remote(stdout: &str) -> LsRemoteParsed {
    let mut parsed = LsRemoteParsed::default();
    let mut tags: Vec<String> = Vec::new();

    for line in stdout.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Some(rest) = trimmed.strip_prefix("ref: ") {
            let mut parts = rest.split_whitespace();
            if let (Some(target), Some("HEAD")) = (parts.next(), parts.next()) {
                if let Some(branch) = target.strip_prefix("refs/heads/") {
                    parsed.symref_head_branch = Some(branch.to_string());
                }
            }
            continue;
        }

        let mut parts = trimmed.split_whitespace();
        let (Some(sha), Some(ref_name)) = (parts.next(), parts.next()) else {
            continue;
        };
        let sha_lower = sha.to_ascii_lowercase();
        if ref_name == "HEAD" {
            parsed.head_sha = Some(sha_lower);
        } else if let Some(branch) = ref_name.strip_prefix("refs/heads/") {
            parsed.heads.insert(branch.to_string(), sha_lower);
        } else if let Some(tag) = ref_name.strip_prefix("refs/tags/") {
            if !tag.ends_with("^{}") {
                tags.push(tag.to_string());
            }
        }
    }

    parsed.latest_tag = pick_latest_tag(&tags);
    parsed
}

type SemverKey<'a> = (u64, u64, u64, bool, &'a str);

/// Picks the highest semver-like tag when tags look like versions (e.g. `v0.7.0` > `v0.6.10`),
/// falling back to the last lexicographical tag otherwise.
fn pick_latest_tag(tags: &[String]) -> Option<String> {
    if tags.is_empty() {
        return None;
    }
    let mut best_semver: Option<(SemverKey<'_>, &str)> = None;
    for tag in tags {
        if let Some(key) = parse_semver_key(tag) {
            let candidate = (key, tag.as_str());
            let is_better = match best_semver {
                Some(cur) => candidate.0 > cur.0,
                None => true,
            };
            if is_better {
                best_semver = Some(candidate);
            }
        }
    }
    if let Some((_, tag)) = best_semver {
        return Some(tag.to_string());
    }
    tags.iter().max().cloned()
}

fn parse_semver_key(tag: &str) -> Option<SemverKey<'_>> {
    let trimmed = tag
        .strip_prefix('v')
        .or_else(|| tag.strip_prefix('V'))
        .unwrap_or(tag);
    let (core, pre) = match trimmed.split_once('-') {
        Some((c, p)) => (c, Some(p)),
        None => (trimmed, None),
    };
    let mut nums = core.split('.');
    let major: u64 = nums.next()?.parse().ok()?;
    let minor: u64 = nums.next()?.parse().ok()?;
    let patch: u64 = nums.next().unwrap_or("0").parse().ok()?;
    if nums.next().is_some() {
        return None;
    }
    // Stable releases sort above prereleases of the same major.minor.patch.
    Some((major, minor, patch, pre.is_none(), pre.unwrap_or("")))
}

fn count_fetch_ref_updates(stderr: &str) -> (usize, usize) {
    let mut updated = 0usize;
    let mut pruned = 0usize;
    for line in stderr.lines() {
        let trimmed = line.trim_start();
        if trimmed.starts_with('-') && trimmed.contains("[deleted]") {
            pruned += 1;
        } else if trimmed.starts_with('*') || trimmed.starts_with('+') || trimmed.contains(" -> ") {
            if trimmed.starts_with("From ") {
                continue;
            }
            updated += 1;
        }
    }
    (updated, pruned)
}

/// Checks if a local file path looks like an existing directory (helper for tests).
pub fn is_valid_repo_dir(path: &Path) -> bool {
    path.is_dir() && path.join(".git").exists()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_ls_remote_symref_heads_and_semver_tags() {
        let sample = "\
ref: refs/heads/main\tHEAD
1111111111111111111111111111111111111111\tHEAD
1111111111111111111111111111111111111111\trefs/heads/main
2222222222222222222222222222222222222222\trefs/heads/agent/feature
3333333333333333333333333333333333333333\trefs/tags/v0.7.0-rc.2
4444444444444444444444444444444444444444\trefs/tags/v0.7.0
4444444444444444444444444444444444444444\trefs/tags/v0.7.0^{}
5555555555555555555555555555555555555555\trefs/tags/v0.6.10
";
        let parsed = parse_ls_remote(sample);
        assert_eq!(parsed.symref_head_branch.as_deref(), Some("main"));
        assert_eq!(parsed.heads.len(), 2);
        assert_eq!(parsed.latest_tag.as_deref(), Some("v0.7.0"));
    }

    #[test]
    fn counts_fetch_updates_and_pruned_refs() {
        let stderr = "\
From gitlab.com:org/repo
   1111111..2222222  main       -> origin/main
 * [new branch]      agent/x    -> origin/agent/x
 - [deleted]         (none)     -> origin/old-branch
";
        assert_eq!(count_fetch_ref_updates(stderr), (2, 1));
    }
}
