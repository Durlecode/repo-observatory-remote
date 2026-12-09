use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};

use crate::contracts::{ForgeProvider, HostConfig, RemoteConfig};

const MAX_CONFIG_BYTES: u64 = 512 * 1024;
const MAX_PACKED_REFS_BYTES: u64 = 4 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedRemoteUrl {
    pub host: String,
    pub project_path: Option<String>,
    pub transport: RemoteTransport,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemoteTransport {
    Ssh,
    Https,
    Local,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedHost {
    pub host: String,
    pub provider: ForgeProvider,
    pub api_url: Option<String>,
    pub max_concurrency: usize,
    pub timeout_secs: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LocalGitMeta {
    pub git_dir: PathBuf,
    pub common_dir: PathBuf,
    pub remote_name: Option<String>,
    pub remote_url: Option<String>,
    pub current_branch: Option<String>,
    pub upstream_remote: Option<String>,
    pub upstream_branch: Option<String>,
}

/// Resolves the `.git` directory and common directory (supporting linked worktrees) without
/// spawning a git subprocess.
pub fn resolve_git_dirs(repo_path: &Path) -> Option<(PathBuf, PathBuf)> {
    let dot_git = repo_path.join(".git");
    let meta = fs::symlink_metadata(&dot_git).ok()?;
    let git_dir = if meta.is_dir() {
        dot_git
    } else if meta.is_file() {
        let content = fs::read_to_string(&dot_git).ok()?;
        let line = content.lines().next()?.trim();
        let raw_dir = line.strip_prefix("gitdir:")?.trim();
        let candidate = PathBuf::from(raw_dir);
        if candidate.is_absolute() {
            candidate
        } else {
            repo_path.join(candidate)
        }
    } else {
        return None;
    };

    let common_dir = match fs::read_to_string(git_dir.join("commondir")) {
        Ok(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                git_dir.clone()
            } else {
                let path = PathBuf::from(trimmed);
                if path.is_absolute() {
                    path
                } else {
                    git_dir.join(path)
                }
            }
        }
        Err(_) => git_dir.clone(),
    };

    Some((git_dir, common_dir))
}

/// Inspects local `.git/HEAD` and `.git/config` purely in Rust to identify the primary remote,
/// current branch, and upstream tracking branch.
pub fn read_local_git_meta(repo_path: &Path) -> Option<LocalGitMeta> {
    let (git_dir, common_dir) = resolve_git_dirs(repo_path)?;
    let current_branch = read_current_branch(&git_dir);

    let config_path = common_dir.join("config");
    let config_meta = fs::metadata(&config_path).ok()?;
    if config_meta.len() > MAX_CONFIG_BYTES {
        return Some(LocalGitMeta {
            git_dir,
            common_dir,
            current_branch,
            ..LocalGitMeta::default()
        });
    }
    let config_text = fs::read_to_string(&config_path).ok().unwrap_or_default();
    let parsed = parse_git_config(&config_text);

    let (upstream_remote, upstream_branch) = current_branch
        .as_deref()
        .and_then(|branch| parsed.branches.get(branch))
        .map(|entry| (entry.remote.clone(), entry.merge_branch.clone()))
        .unwrap_or((None, None));

    let chosen_remote = upstream_remote
        .as_deref()
        .filter(|name| parsed.remotes.contains_key(*name))
        .map(ToString::to_string)
        .or_else(|| {
            parsed
                .remotes
                .contains_key("origin")
                .then(|| "origin".to_string())
        })
        .or_else(|| parsed.remote_order.first().cloned());

    let remote_url = chosen_remote
        .as_deref()
        .and_then(|name| parsed.remotes.get(name))
        .cloned();

    Some(LocalGitMeta {
        git_dir,
        common_dir,
        remote_name: chosen_remote,
        remote_url,
        current_branch,
        upstream_remote,
        upstream_branch,
    })
}

fn read_current_branch(git_dir: &Path) -> Option<String> {
    let head = fs::read_to_string(git_dir.join("HEAD")).ok()?;
    let line = head.lines().next()?.trim();
    line.strip_prefix("ref: refs/heads/")
        .map(|b| b.trim().to_string())
        .filter(|b| !b.is_empty())
}

/// Resolves a local ref (for example `refs/remotes/origin/main` or `refs/remotes/origin/HEAD`)
/// directly from loose refs or `packed-refs` without spawning `git`.
pub fn read_local_ref_sha(common_dir: &Path, ref_name: &str) -> Option<String> {
    resolve_local_ref_recursive(common_dir, ref_name, 0)
}

fn resolve_local_ref_recursive(common_dir: &Path, ref_name: &str, depth: usize) -> Option<String> {
    if depth > 4 || !is_safe_ref_name(ref_name) {
        return None;
    }

    let loose = common_dir.join(ref_name);
    if let Ok(content) = fs::read_to_string(&loose) {
        let line = content.lines().next()?.trim();
        if let Some(target) = line.strip_prefix("ref:") {
            return resolve_local_ref_recursive(common_dir, target.trim(), depth + 1);
        }
        if is_hex_sha(line) {
            return Some(line.to_ascii_lowercase());
        }
    }

    let packed_path = common_dir.join("packed-refs");
    let packed_meta = fs::metadata(&packed_path).ok()?;
    if packed_meta.len() > MAX_PACKED_REFS_BYTES {
        return None;
    }
    let packed = fs::read_to_string(&packed_path).ok()?;
    for line in packed.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') || trimmed.starts_with('^') {
            continue;
        }
        let mut parts = trimmed.split_whitespace();
        let Some(sha) = parts.next() else {
            continue;
        };
        let Some(name) = parts.next() else {
            continue;
        };
        if name == ref_name && is_hex_sha(sha) {
            return Some(sha.to_ascii_lowercase());
        }
    }
    None
}

/// Resolves `refs/remotes/<remote>/HEAD` to the default branch name (e.g. `main`), if present.
pub fn read_local_remote_head_branch(common_dir: &Path, remote_name: &str) -> Option<String> {
    let ref_name = format!("refs/remotes/{remote_name}/HEAD");
    if !is_safe_ref_name(&ref_name) {
        return None;
    }
    let content = fs::read_to_string(common_dir.join(&ref_name)).ok()?;
    let line = content.lines().next()?.trim();
    let prefix = format!("ref: refs/remotes/{remote_name}/");
    line.strip_prefix(&prefix)
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn is_safe_ref_name(ref_name: &str) -> bool {
    !ref_name.is_empty()
        && !ref_name.starts_with('/')
        && !ref_name.contains("..")
        && !ref_name.contains('\\')
        && ref_name.starts_with("refs/")
}

fn is_hex_sha(value: &str) -> bool {
    (value.len() == 40 || value.len() == 64) && value.bytes().all(|b| b.is_ascii_hexdigit())
}

#[derive(Default)]
struct BranchConfig {
    remote: Option<String>,
    merge_branch: Option<String>,
}

#[derive(Default)]
struct ParsedGitConfig {
    remotes: HashMap<String, String>,
    remote_order: Vec<String>,
    branches: HashMap<String, BranchConfig>,
}

fn parse_git_config(content: &str) -> ParsedGitConfig {
    enum Section {
        Other,
        Remote(String),
        Branch(String),
    }

    let mut out = ParsedGitConfig::default();
    let mut section = Section::Other;

    for raw_line in content.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with(';') {
            continue;
        }
        if line.starts_with('[') && line.ends_with(']') {
            let inner = &line[1..line.len() - 1].trim();
            if let Some(name) = parse_subsection(inner, "remote") {
                section = Section::Remote(name);
            } else if let Some(name) = parse_subsection(inner, "branch") {
                section = Section::Branch(name);
            } else {
                section = Section::Other;
            }
            continue;
        }

        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        let key = key.trim().to_ascii_lowercase();
        let value = strip_inline_comment(value.trim());
        if value.is_empty() {
            continue;
        }

        match &section {
            Section::Remote(name) => {
                if key == "url" && !out.remotes.contains_key(name) {
                    out.remote_order.push(name.clone());
                    out.remotes.insert(name.clone(), value);
                }
            }
            Section::Branch(name) => {
                let entry = out.branches.entry(name.clone()).or_default();
                if key == "remote" {
                    entry.remote = Some(value);
                } else if key == "merge" {
                    let branch = value
                        .strip_prefix("refs/heads/")
                        .unwrap_or(&value)
                        .to_string();
                    entry.merge_branch = Some(branch);
                }
            }
            Section::Other => {}
        }
    }

    out
}

fn parse_subsection(header: &str, expected_section: &str) -> Option<String> {
    let rest = header
        .get(..expected_section.len())
        .filter(|prefix| prefix.eq_ignore_ascii_case(expected_section))
        .map(|_| header[expected_section.len()..].trim())?;
    if !rest.starts_with('"') || !rest.ends_with('"') || rest.len() < 2 {
        return None;
    }
    Some(rest[1..rest.len() - 1].replace("\\\"", "\""))
}

fn strip_inline_comment(value: &str) -> String {
    let trimmed = value.trim();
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

/// Parses a Git remote URL (SCP SSH, `ssh://`, `https://`, `http://`, or local path) into its
/// normalized host and project path (supporting arbitrarily nested GitLab subgroups).
pub fn parse_remote_url(raw_url: &str) -> Option<ParsedRemoteUrl> {
    let url = raw_url.trim();
    if url.is_empty() {
        return None;
    }

    if url.starts_with('/')
        || url.starts_with("./")
        || url.starts_with("../")
        || url.starts_with("file://")
    {
        return Some(ParsedRemoteUrl {
            host: "local".to_string(),
            project_path: None,
            transport: RemoteTransport::Local,
        });
    }

    // Windows drive path (e.g. C:\repos\bare.git)
    if url.len() >= 3
        && url.as_bytes()[0].is_ascii_alphabetic()
        && url.as_bytes()[1] == b':'
        && (url.as_bytes()[2] == b'\\' || url.as_bytes()[2] == b'/')
    {
        return Some(ParsedRemoteUrl {
            host: "local".to_string(),
            project_path: None,
            transport: RemoteTransport::Local,
        });
    }

    if let Some((transport, rest)) = strip_scheme(url) {
        let (authority, path_part) = match rest.find('/') {
            Some(idx) => (&rest[..idx], &rest[idx + 1..]),
            None => (rest, ""),
        };
        let host_port = authority.rsplit('@').next().unwrap_or(authority);
        let host = strip_port(host_port).to_ascii_lowercase();
        if host.is_empty() {
            return None;
        }
        return Some(ParsedRemoteUrl {
            host,
            project_path: normalize_project_path(path_part),
            transport,
        });
    }

    // SCP-like syntax: [user@]host:path/to/repo.git
    if let Some((left, path_part)) = url.split_once(':') {
        if !left.contains('/') {
            let host = left
                .rsplit('@')
                .next()
                .unwrap_or(left)
                .trim()
                .to_ascii_lowercase();
            if host.is_empty() {
                return None;
            }
            return Some(ParsedRemoteUrl {
                host,
                project_path: normalize_project_path(path_part),
                transport: RemoteTransport::Ssh,
            });
        }
    }

    None
}

fn strip_scheme(url: &str) -> Option<(RemoteTransport, &str)> {
    if let Some(rest) = url.strip_prefix("https://") {
        Some((RemoteTransport::Https, rest))
    } else if let Some(rest) = url.strip_prefix("http://") {
        Some((RemoteTransport::Https, rest))
    } else if let Some(rest) = url.strip_prefix("ssh://") {
        Some((RemoteTransport::Ssh, rest))
    } else if let Some(rest) = url.strip_prefix("git://") {
        Some((RemoteTransport::Ssh, rest))
    } else {
        None
    }
}

fn strip_port(host_port: &str) -> &str {
    if host_port.starts_with('[') {
        if let Some(end) = host_port.find(']') {
            return &host_port[..=end];
        }
        return host_port;
    }
    host_port.split(':').next().unwrap_or(host_port)
}

fn normalize_project_path(raw: &str) -> Option<String> {
    let trimmed = raw
        .split(['?', '#'])
        .next()
        .unwrap_or(raw)
        .trim_matches('/');
    let without_git = trimmed
        .strip_suffix(".git")
        .unwrap_or(trimmed)
        .trim_matches('/');
    if without_git.is_empty() || !without_git.contains('/') {
        return None;
    }
    Some(without_git.to_string())
}

/// Resolves provider, API base URL, concurrency, and timeout for a given host using defaults plus
/// any optional user override from `remote-config.json`.
pub fn resolve_host(host: &str, config: &RemoteConfig) -> ResolvedHost {
    let host_lower = host.to_ascii_lowercase();
    let override_cfg: Option<&HostConfig> = config.hosts.get(&host_lower).or_else(|| {
        config
            .hosts
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(&host_lower))
            .map(|(_, v)| v)
    });

    let provider = override_cfg
        .and_then(|c| c.provider)
        .unwrap_or_else(|| default_provider_for_host(&host_lower));

    let api_url = override_cfg
        .and_then(|c| c.api_url.clone())
        .map(|u| u.trim_end_matches('/').to_string())
        .or_else(|| default_api_url(&host_lower, provider));

    let max_concurrency = override_cfg
        .and_then(|c| c.max_concurrency)
        .unwrap_or(config.default_max_concurrency)
        .clamp(1, 32);

    let timeout_secs = override_cfg
        .and_then(|c| c.timeout_secs)
        .unwrap_or(config.default_timeout_secs)
        .clamp(3, 120);

    ResolvedHost {
        host: host_lower,
        provider,
        api_url,
        max_concurrency,
        timeout_secs,
    }
}

fn default_provider_for_host(host: &str) -> ForgeProvider {
    if host == "gitlab.com" {
        ForgeProvider::GitLab
    } else if host == "github.com" {
        ForgeProvider::GitHub
    } else {
        ForgeProvider::Git
    }
}

fn default_api_url(host: &str, provider: ForgeProvider) -> Option<String> {
    if host == "local" {
        return None;
    }
    match provider {
        ForgeProvider::GitLab => Some(format!("https://{host}")),
        ForgeProvider::GitHub => {
            if host == "github.com" {
                Some("https://api.github.com".to_string())
            } else {
                Some(format!("https://{host}/api"))
            }
        }
        ForgeProvider::Git => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_gitlab_nested_subgroups_ssh_and_https() {
        let ssh = parse_remote_url("git@gitlab.com:org/division/team/service.git").unwrap();
        assert_eq!(ssh.host, "gitlab.com");
        assert_eq!(
            ssh.project_path.as_deref(),
            Some("org/division/team/service")
        );
        assert_eq!(ssh.transport, RemoteTransport::Ssh);

        let ssh_url = parse_remote_url("ssh://git@gitlab.intra.local:2222/bu/app.git").unwrap();
        assert_eq!(ssh_url.host, "gitlab.intra.local");
        assert_eq!(ssh_url.project_path.as_deref(), Some("bu/app"));
        assert_eq!(ssh_url.transport, RemoteTransport::Ssh);

        let https =
            parse_remote_url("https://user:secret@github.com/Durlecode/repo-observatory.git")
                .unwrap();
        assert_eq!(https.host, "github.com");
        assert_eq!(
            https.project_path.as_deref(),
            Some("Durlecode/repo-observatory")
        );
        assert_eq!(https.transport, RemoteTransport::Https);
    }

    #[test]
    fn resolves_ssh_alias_to_configured_self_hosted_gitlab() {
        let mut cfg = RemoteConfig::default();
        cfg.hosts.insert(
            "gitlab-work".to_string(),
            HostConfig {
                provider: Some(ForgeProvider::GitLab),
                api_url: Some("https://gitlab.intra.example.com/".to_string()),
                max_concurrency: Some(4),
                ..HostConfig::default()
            },
        );

        let resolved = resolve_host("gitlab-work", &cfg);
        assert_eq!(resolved.provider, ForgeProvider::GitLab);
        assert_eq!(
            resolved.api_url.as_deref(),
            Some("https://gitlab.intra.example.com")
        );
        assert_eq!(resolved.max_concurrency, 4);
    }

    #[test]
    fn parses_git_config_remotes_and_upstream() {
        let raw = r#"
[remote "origin"]
    url = git@gitlab.com:acme/platform/api.git
    fetch = +refs/heads/*:refs/remotes/origin/*
[branch "agent/sync"]
    remote = origin
    merge = refs/heads/agent/sync
"#;
        let parsed = parse_git_config(raw);
        assert_eq!(
            parsed.remotes.get("origin").map(String::as_str),
            Some("git@gitlab.com:acme/platform/api.git")
        );
        let branch = parsed.branches.get("agent/sync").unwrap();
        assert_eq!(branch.remote.as_deref(), Some("origin"));
        assert_eq!(branch.merge_branch.as_deref(), Some("agent/sync"));
    }
}
