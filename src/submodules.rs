use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::Mutex;

use crate::contracts::SubmoduleProbeInfo;
use crate::discovery::DiscoveredRepo;
use crate::error::sanitize_message;
use crate::git_remote::{parse_ls_remote, run_git, GitOpFailure, LsRemoteParsed};
use crate::remote_url::{parse_remote_url, read_local_ref_sha, resolve_git_dirs};
use crate::scheduler::HostScheduler;

const MAX_GITMODULES_BYTES: u64 = 256 * 1024;
const MAX_SUBMODULES_PER_REPO: usize = 32;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclaredSubmodule {
    pub name: String,
    pub path: String,
    pub url: String,
    pub branch: Option<String>,
}

/// In-memory cache deduplicating `git ls-remote` calls when many consumer repositories share
/// the same submodule remote URL (e.g. a white-label core library).
#[derive(Clone, Default)]
pub struct SubmoduleRemoteCache {
    inner: Arc<Mutex<HashMap<String, Result<LsRemoteParsed, String>>>>,
}

impl SubmoduleRemoteCache {
    pub fn new() -> Self {
        Self::default()
    }
}

/// Reads and parses `.gitmodules` purely in Rust. Returns empty when absent or unreadable.
pub fn read_declared_submodules(repo_path: &Path) -> Vec<DeclaredSubmodule> {
    let path = repo_path.join(".gitmodules");
    let Ok(meta) = fs::metadata(&path) else {
        return Vec::new();
    };
    if !meta.is_file() || meta.len() > MAX_GITMODULES_BYTES {
        return Vec::new();
    }
    let Ok(content) = fs::read_to_string(&path) else {
        return Vec::new();
    };
    parse_gitmodules(&content)
}

pub fn parse_gitmodules(content: &str) -> Vec<DeclaredSubmodule> {
    #[derive(Default)]
    struct Builder {
        path: Option<String>,
        url: Option<String>,
        branch: Option<String>,
    }

    let mut order: Vec<String> = Vec::new();
    let mut map: HashMap<String, Builder> = HashMap::new();
    let mut current: Option<String> = None;

    for raw_line in content.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with(';') {
            continue;
        }
        if line.starts_with('[') && line.ends_with(']') {
            let inner = line[1..line.len() - 1].trim();
            if let Some(name) = parse_submodule_header(inner) {
                if !map.contains_key(&name) {
                    order.push(name.clone());
                    map.insert(name.clone(), Builder::default());
                }
                current = Some(name);
            } else {
                current = None;
            }
            continue;
        }
        let Some(ref active) = current else {
            continue;
        };
        let Some((key, val)) = line.split_once('=') else {
            continue;
        };
        let key = key.trim().to_ascii_lowercase();
        let val = strip_quotes_and_comments(val.trim());
        if val.is_empty() {
            continue;
        }
        if let Some(entry) = map.get_mut(active) {
            match key.as_str() {
                "path" => entry.path = Some(val.replace('\\', "/")),
                "url" => entry.url = Some(val),
                "branch" => entry.branch = Some(val),
                _ => {}
            }
        }
    }

    let mut out = Vec::new();
    for name in order {
        if out.len() >= MAX_SUBMODULES_PER_REPO {
            break;
        }
        let Some(b) = map.remove(&name) else {
            continue;
        };
        let (Some(path), Some(url)) = (b.path, b.url) else {
            continue;
        };
        if !is_safe_submodule_path(&path) {
            continue;
        }
        out.push(DeclaredSubmodule {
            name,
            path,
            url,
            branch: b.branch,
        });
    }
    out
}

fn parse_submodule_header(header: &str) -> Option<String> {
    let prefix = "submodule";
    if header.len() <= prefix.len() || !header[..prefix.len()].eq_ignore_ascii_case(prefix) {
        return None;
    }
    let rest = header[prefix.len()..].trim();
    if !rest.starts_with('"') || !rest.ends_with('"') || rest.len() < 2 {
        return None;
    }
    let name = rest[1..rest.len() - 1].replace("\\\"", "\"");
    (!name.is_empty()).then_some(name)
}

fn strip_quotes_and_comments(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.starts_with('"') && trimmed.ends_with('"') && trimmed.len() >= 2 {
        return trimmed[1..trimmed.len() - 1].to_string();
    }
    let mut out = String::with_capacity(trimmed.len());
    for ch in trimmed.chars() {
        if ch == '#' || ch == ';' {
            break;
        }
        out.push(ch);
    }
    out.trim().to_string()
}

fn is_safe_submodule_path(path: &str) -> bool {
    !path.is_empty()
        && !path.starts_with('/')
        && !path.chars().any(char::is_control)
        && path
            .split('/')
            .all(|seg| !seg.is_empty() && seg != "." && seg != "..")
}

/// Resolves relative `.gitmodules` URLs (e.g. `../shared-core.git`) against the parent
/// repository's remote URL (supporting SCP SSH, `ssh://`, `https://`, and local paths).
pub fn resolve_submodule_url(
    sub_url: &str,
    parent_remote_url: Option<&str>,
    parent_repo_path: &Path,
) -> String {
    let trimmed = sub_url.trim();
    if !(trimmed.starts_with("./") || trimmed.starts_with("../")) {
        return trimmed.to_string();
    }

    let Some(parent_raw) = parent_remote_url.map(str::trim).filter(|s| !s.is_empty()) else {
        return normalize_fs_join(parent_repo_path, trimmed);
    };

    // URL with scheme (https://, http://, ssh://, git://, file://)
    for scheme in ["https://", "http://", "ssh://", "git://", "file://"] {
        if let Some(rest) = parent_raw.strip_prefix(scheme) {
            if scheme == "file://" {
                let resolved = normalize_posix_relative(rest, trimmed);
                return format!("file://{resolved}");
            }
            if let Some(slash) = rest.find('/') {
                let authority = &rest[..slash];
                let path = &rest[slash + 1..];
                let resolved_path = normalize_posix_relative(path, trimmed);
                return format!("{scheme}{authority}/{resolved_path}");
            }
            return trimmed.to_string();
        }
    }

    // Local filesystem parent remote
    if parent_raw.starts_with('/')
        || parent_raw.starts_with("./")
        || parent_raw.starts_with("../")
        || (parent_raw.len() >= 3
            && parent_raw.as_bytes()[0].is_ascii_alphabetic()
            && parent_raw.as_bytes()[1] == b':')
    {
        return normalize_fs_join(Path::new(parent_raw), trimmed);
    }

    // SCP-like syntax: [user@]host:org/sub/repo.git
    if let Some((left, path)) = parent_raw.split_once(':') {
        if !left.contains('/') {
            let resolved_path = normalize_posix_relative(path, trimmed);
            return format!("{left}:{resolved_path}");
        }
    }

    trimmed.to_string()
}

fn normalize_fs_join(base_repo: &Path, rel: &str) -> String {
    let joined = base_repo.join(rel);
    let mut out = PathBuf::new();
    for comp in joined.components() {
        match comp {
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                out.pop();
            }
            other => out.push(other.as_os_str()),
        }
    }
    out.to_string_lossy().into_owned()
}

fn normalize_posix_relative(base_path: &str, rel: &str) -> String {
    let leading_slash = base_path.starts_with('/');
    let mut parts: Vec<&str> = base_path
        .trim_matches('/')
        .split('/')
        .filter(|s| !s.is_empty())
        .collect();
    // In Git, relative submodule URLs resolve relative to the parent repository path itself
    // (`../foo.git` drops the parent repo segment to reach sibling `foo.git`).
    for seg in rel.split('/') {
        match seg {
            "" | "." => {}
            ".." => {
                parts.pop();
            }
            other => parts.push(other),
        }
    }
    let joined = parts.join("/");
    if leading_slash {
        format!("/{joined}")
    } else {
        joined
    }
}

/// Probes all `.gitmodules` entries for `repo` strictly read-only (`git ls-tree HEAD` +
/// deduplicated `git ls-remote --symref --heads <url>` protected by `HostScheduler`).
pub async fn probe_submodules_for_repo(
    repo: &DiscoveredRepo,
    scheduler: &HostScheduler,
    cache: &SubmoduleRemoteCache,
) -> Vec<SubmoduleProbeInfo> {
    let declared = read_declared_submodules(&repo.path);
    if declared.is_empty() {
        return Vec::new();
    }

    let paths: Vec<&str> = declared.iter().map(|s| s.path.as_str()).collect();
    let pinned_map = read_submodule_pinned_shas(&repo.path, &paths, Duration::from_secs(10)).await;

    let mut out = Vec::with_capacity(declared.len());
    for sub in declared {
        let resolved_url =
            resolve_submodule_url(&sub.url, repo.git_meta.remote_url.as_deref(), &repo.path);
        let display_url = sanitize_message(&resolved_url);
        let parsed_url = parse_remote_url(&resolved_url);
        let remote_host = parsed_url.as_ref().map(|p| p.host.clone());
        let pinned_sha = pinned_map.get(&sub.path).cloned();
        let local_head_sha = read_local_submodule_head(&repo.path, &sub.path);
        let local_mismatch = match (&pinned_sha, &local_head_sha) {
            (Some(pin), Some(local)) => pin != local,
            _ => false,
        };

        let remote_res =
            fetch_submodule_ls_remote(&resolved_url, remote_host.as_deref(), scheduler, cache)
                .await;

        match remote_res {
            Ok(parsed) => {
                let target_branch = match sub.branch.as_deref() {
                    Some(".") => repo
                        .git_meta
                        .current_branch
                        .clone()
                        .or_else(|| parsed.symref_head_branch.clone()),
                    Some(explicit) => Some(explicit.to_string()),
                    None => parsed.symref_head_branch.clone().or_else(|| {
                        if parsed.heads.contains_key("main") {
                            Some("main".into())
                        } else if parsed.heads.contains_key("master") {
                            Some("master".into())
                        } else {
                            None
                        }
                    }),
                };
                let remote_sha = target_branch
                    .as_deref()
                    .and_then(|b| parsed.heads.get(b).cloned())
                    .or_else(|| parsed.head_sha.clone());
                let drifted = match (&pinned_sha, &remote_sha) {
                    (Some(pin), Some(rem)) => pin != rem,
                    _ => false,
                };
                out.push(SubmoduleProbeInfo {
                    name: sub.name,
                    path: sub.path,
                    url: display_url,
                    remote_host,
                    target_branch,
                    pinned_sha,
                    local_head_sha,
                    remote_sha,
                    drifted,
                    local_mismatch,
                    error: None,
                });
            }
            Err(err) => {
                out.push(SubmoduleProbeInfo {
                    name: sub.name,
                    path: sub.path,
                    url: display_url,
                    remote_host,
                    target_branch: sub.branch,
                    pinned_sha,
                    local_head_sha,
                    remote_sha: None,
                    drifted: false,
                    local_mismatch,
                    error: Some(err),
                });
            }
        }
    }

    out
}

async fn fetch_submodule_ls_remote(
    resolved_url: &str,
    remote_host: Option<&str>,
    scheduler: &HostScheduler,
    cache: &SubmoduleRemoteCache,
) -> Result<LsRemoteParsed, String> {
    {
        let guard = cache.inner.lock().await;
        if let Some(hit) = guard.get(resolved_url) {
            return hit.clone();
        }
    }

    let timeout = if let Some(host) = remote_host {
        match scheduler.acquire(host).await {
            Ok((permit, resolved)) => {
                let t = Duration::from_secs(resolved.timeout_secs);
                let res = run_ls_remote_url(resolved_url, t).await;
                drop(permit);
                match &res {
                    Ok(_) => scheduler.record_success(host),
                    Err(GitOpFailure::HostConnectivity(msg)) => {
                        scheduler.record_connectivity_failure(host, msg);
                    }
                    Err(GitOpFailure::RepoError(_)) => scheduler.record_repo_error(host),
                }
                let final_res = res.map_err(|e| e.message().to_string());
                let mut guard = cache.inner.lock().await;
                guard.insert(resolved_url.to_string(), final_res.clone());
                return final_res;
            }
            Err(reason) => return Err(reason),
        }
    } else {
        Duration::from_secs(15)
    };

    let final_res = run_ls_remote_url(resolved_url, timeout)
        .await
        .map_err(|e| e.message().to_string());
    let mut guard = cache.inner.lock().await;
    guard.insert(resolved_url.to_string(), final_res.clone());
    final_res
}

async fn run_ls_remote_url(url: &str, timeout: Duration) -> Result<LsRemoteParsed, GitOpFailure> {
    let args = ["--no-pager", "ls-remote", "--symref", "--heads", url];
    let out = run_git(&args, timeout).await?;
    Ok(parse_ls_remote(&out.stdout))
}

async fn read_submodule_pinned_shas(
    repo_path: &Path,
    sub_paths: &[&str],
    timeout: Duration,
) -> HashMap<String, String> {
    let mut args = vec![
        "-C",
        repo_path.to_str().unwrap_or("."),
        "--no-pager",
        "ls-tree",
        "HEAD",
        "--",
    ];
    args.extend_from_slice(sub_paths);

    let Ok(out) = run_git(&args, timeout).await else {
        return HashMap::new();
    };

    let mut map = HashMap::new();
    for line in out.stdout.lines() {
        // Format: `160000 commit <sha>\t<path>`
        let Some((meta, path)) = line.split_once('\t') else {
            continue;
        };
        let mut parts = meta.split_whitespace();
        let (Some(mode), Some(kind), Some(sha)) = (parts.next(), parts.next(), parts.next()) else {
            continue;
        };
        if mode == "160000" && kind == "commit" {
            map.insert(path.trim().to_string(), sha.to_ascii_lowercase());
        }
    }
    map
}

fn read_local_submodule_head(repo_path: &Path, sub_path: &str) -> Option<String> {
    let full = repo_path.join(sub_path);
    let (git_dir, common_dir) = resolve_git_dirs(&full)?;
    let head_raw = fs::read_to_string(git_dir.join("HEAD")).ok()?;
    let line = head_raw.lines().next()?.trim();
    if let Some(target_ref) = line.strip_prefix("ref:") {
        return read_local_ref_sha(&common_dir, target_ref.trim());
    }
    if (line.len() == 40 || line.len() == 64) && line.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Some(line.to_ascii_lowercase());
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_gitmodules_with_optional_branch_and_ignores_unsafe_paths() {
        let raw = r#"
[submodule "socle"]
    path = libs/socle
    url = ../white-label-core.git
    branch = main

[submodule "ui-kit"]
    path = packages/ui
    url = https://gitlab.intra.local/org/ui-kit.git

[submodule "bad"]
    path = ../escape
    url = https://example.com/bad.git
"#;
        let parsed = parse_gitmodules(raw);
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0].name, "socle");
        assert_eq!(parsed[0].path, "libs/socle");
        assert_eq!(parsed[0].branch.as_deref(), Some("main"));
        assert_eq!(parsed[1].name, "ui-kit");
        assert_eq!(parsed[1].branch, None);
    }

    #[test]
    fn resolves_relative_submodule_urls_for_ssh_https_and_local() {
        assert_eq!(
            resolve_submodule_url(
                "../socle.git",
                Some("git@gitlab.com:acme/clients/brand-a.git"),
                Path::new("/ws/brand-a")
            ),
            "git@gitlab.com:acme/clients/socle.git"
        );
        assert_eq!(
            resolve_submodule_url(
                "../../shared/core.git",
                Some("https://gitlab.intra.local/org/bu/app.git"),
                Path::new("/ws/app")
            ),
            "https://gitlab.intra.local/org/shared/core.git"
        );
        assert_eq!(
            resolve_submodule_url(
                "https://github.com/Durlecode/other.git",
                Some("git@gitlab.com:acme/app.git"),
                Path::new("/ws/app")
            ),
            "https://github.com/Durlecode/other.git"
        );
    }
}
