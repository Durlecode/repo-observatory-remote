use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use chrono::Utc;

use serde::Serialize;

use crate::contracts::{
    HostConfig, HostHealth, RemoteConfig, RemoteSnapshot, RepoRemoteSnapshot, SCHEMA_VERSION,
};
use crate::discovery::paths_equal;
use crate::error::AppError;

pub const REMOTE_CONFIG_FILE: &str = "remote-config.json";
pub const REMOTE_SNAPSHOT_FILE: &str = "remote-snapshot.json";

const MAX_CONFIG_BYTES: u64 = 256 * 1024;
const MAX_SNAPSHOT_BYTES: u64 = 8 * 1024 * 1024;

pub fn now_iso() -> String {
    Utc::now().format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string()
}

pub fn load_remote_config(data_dir: &Path) -> Result<RemoteConfig, AppError> {
    let path = data_dir.join(REMOTE_CONFIG_FILE);
    let Ok(meta) = fs::metadata(&path) else {
        return Ok(RemoteConfig::default());
    };
    if meta.len() > MAX_CONFIG_BYTES {
        return Err(AppError::Config(
            "remote-config.json exceeds maximum size (256 KiB)".into(),
        ));
    }
    let raw = fs::read_to_string(&path)
        .map_err(|e| AppError::io("Failed to read remote-config.json", e))?;
    let cfg: RemoteConfig = serde_json::from_str(&raw)
        .map_err(|e| AppError::Config(format!("Invalid remote-config.json: {e}")))?;
    if cfg.schema_version != SCHEMA_VERSION {
        return Err(AppError::Config(format!(
            "Unsupported remote-config.json schemaVersion {}",
            cfg.schema_version
        )));
    }
    validate_remote_config(&cfg)?;
    Ok(cfg)
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct HostMutationReport {
    pub action: String,
    pub host: String,
    pub config_path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub host_config: Option<HostConfig>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
}

pub fn validate_host_key(raw: &str) -> Result<String, AppError> {
    let trimmed = raw.trim().to_ascii_lowercase();
    if trimmed.is_empty()
        || trimmed.len() > 253
        || trimmed.chars().any(|c| {
            c.is_control() || c.is_whitespace() || matches!(c, '/' | '\\' | ':' | '@' | '?' | '#')
        })
    {
        return Err(AppError::Usage(format!(
            "Invalid host name '{raw}' (expected a hostname or SSH alias without scheme, port, or path)"
        )));
    }
    Ok(trimmed)
}

pub fn validate_env_var_name(raw: &str) -> Result<String, AppError> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.len() > 128
        || !trimmed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_')
        || trimmed.as_bytes()[0].is_ascii_digit()
    {
        return Err(AppError::Usage(format!(
            "Invalid environment variable name '{raw}' (expected ASCII letters, digits, and '_')"
        )));
    }
    Ok(trimmed.to_string())
}

pub fn validate_remote_config(cfg: &RemoteConfig) -> Result<(), AppError> {
    for (host, entry) in &cfg.hosts {
        let _ = validate_host_key(host)
            .map_err(|_| AppError::Config("Invalid host key in remote-config.json".into()))?;
        if let Some(url) = entry.api_url.as_deref() {
            validate_api_url(host, url)?;
        }
        if let Some(env_var) = entry.auth.as_ref().and_then(|a| a.env_var.as_deref()) {
            let _ = validate_env_var_name(env_var).map_err(|_| {
                AppError::Config(format!("Host '{host}' auth.envVar is not a valid env var"))
            })?;
        }
        if let Some(conc) = entry.max_concurrency {
            if !(1..=32).contains(&conc) {
                return Err(AppError::Config(format!(
                    "Host '{host}' maxConcurrency must be between 1 and 32"
                )));
            }
        }
        if let Some(timeout) = entry.timeout_secs {
            if !(3..=120).contains(&timeout) {
                return Err(AppError::Config(format!(
                    "Host '{host}' timeoutSecs must be between 3 and 120"
                )));
            }
        }
    }
    Ok(())
}

pub fn validate_api_url(host: &str, url: &str) -> Result<String, AppError> {
    let trimmed = url.trim().trim_end_matches('/');
    if !(trimmed.starts_with("https://") || trimmed.starts_with("http://")) {
        return Err(AppError::Config(format!(
            "Host '{host}' apiUrl must start with https:// or http://"
        )));
    }
    if trimmed.contains('@') || trimmed.chars().any(char::is_control) {
        return Err(AppError::Config(format!(
            "Host '{host}' apiUrl must not embed credentials or control characters"
        )));
    }
    let after_scheme = trimmed
        .strip_prefix("https://")
        .or_else(|| trimmed.strip_prefix("http://"))
        .unwrap_or("");
    let authority = after_scheme.split('/').next().unwrap_or("");
    if authority.is_empty() {
        return Err(AppError::Config(format!(
            "Host '{host}' apiUrl is missing a hostname"
        )));
    }
    Ok(trimmed.to_string())
}

pub fn save_remote_config_atomic(data_dir: &Path, cfg: &RemoteConfig) -> Result<PathBuf, AppError> {
    validate_remote_config(cfg)?;
    write_json_atomic(data_dir, REMOTE_CONFIG_FILE, cfg)
}

/// Inserts or updates a host entry in `remote-config.json` atomically (`0600` on Unix).
pub fn upsert_host_config(
    data_dir: &Path,
    raw_host: &str,
    mut entry: HostConfig,
) -> Result<HostMutationReport, AppError> {
    let host = validate_host_key(raw_host)?;
    if let Some(raw_url) = entry.api_url.take() {
        entry.api_url = Some(validate_api_url(&host, &raw_url)?);
    }
    if let Some(ref mut auth) = entry.auth {
        if let Some(raw_env) = auth.env_var.take() {
            auth.env_var = Some(validate_env_var_name(&raw_env)?);
        }
    }
    if let Some(conc) = entry.max_concurrency {
        if !(1..=32).contains(&conc) {
            return Err(AppError::Usage(
                "--concurrency must be between 1 and 32".into(),
            ));
        }
    }
    if let Some(timeout) = entry.timeout_secs {
        if !(3..=120).contains(&timeout) {
            return Err(AppError::Usage(
                "--timeout must be between 3 and 120 seconds".into(),
            ));
        }
    }

    let mut cfg = load_remote_config(data_dir)?;
    let existing_key = cfg
        .hosts
        .keys()
        .find(|k| k.eq_ignore_ascii_case(&host))
        .cloned();
    let action = if let Some(old_key) = existing_key {
        if old_key != host {
            cfg.hosts.remove(&old_key);
        }
        "updated"
    } else {
        "added"
    };

    let mut warnings = Vec::new();
    if !host.contains('.') && entry.api_url.is_none() {
        warnings.push(format!(
            "Host '{host}' looks like an SSH alias without a domain; pass --api-url https://<forge-host> if API calls target a different hostname."
        ));
    }
    if let Some(url) = entry.api_url.as_deref() {
        if url.starts_with("http://") {
            warnings.push(
                "Using plain http:// apiUrl — prefer https:// whenever possible to protect bearer tokens in transit."
                    .into(),
            );
        }
    }

    cfg.hosts.insert(host.clone(), entry.clone());
    let path = save_remote_config_atomic(data_dir, &cfg)?;
    Ok(HostMutationReport {
        action: action.into(),
        host,
        config_path: path.to_string_lossy().into_owned(),
        host_config: Some(entry),
        warnings,
    })
}

/// Removes a configured host from `remote-config.json` atomically.
pub fn remove_host_config(data_dir: &Path, raw_host: &str) -> Result<HostMutationReport, AppError> {
    let host = validate_host_key(raw_host)?;
    let mut cfg = load_remote_config(data_dir)?;
    let existing_key = cfg
        .hosts
        .keys()
        .find(|k| k.eq_ignore_ascii_case(&host))
        .cloned()
        .ok_or_else(|| {
            AppError::NotFound(format!(
                "Host '{host}' is not configured in {REMOTE_CONFIG_FILE}"
            ))
        })?;
    cfg.hosts.remove(&existing_key);
    let path = save_remote_config_atomic(data_dir, &cfg)?;
    Ok(HostMutationReport {
        action: "removed".into(),
        host: existing_key,
        config_path: path.to_string_lossy().into_owned(),
        host_config: None,
        warnings: Vec::new(),
    })
}

pub fn load_snapshot(data_dir: &Path) -> Option<RemoteSnapshot> {
    let path = data_dir.join(REMOTE_SNAPSHOT_FILE);
    let meta = fs::metadata(&path).ok()?;
    if meta.len() > MAX_SNAPSHOT_BYTES {
        return None;
    }
    let raw = fs::read_to_string(&path).ok()?;
    let snap: RemoteSnapshot = serde_json::from_str(&raw).ok()?;
    if snap.schema_version != SCHEMA_VERSION {
        return None;
    }
    Some(snap)
}

/// Merges partial updates into `remote-snapshot.json` (preserving unrelated cached repositories
/// for the same root), appends any detected state transitions into `remote-events.json`, and
/// persists both atomically with `0600` permissions on Unix.
pub fn merge_and_save_snapshot(
    data_dir: &Path,
    root: &Path,
    host_updates: impl IntoIterator<Item = (String, HostHealth)>,
    repo_updates: impl IntoIterator<Item = RepoRemoteSnapshot>,
) -> Result<(RemoteSnapshot, PathBuf, Vec<crate::events::RemoteEvent>), AppError> {
    let root_str = root.to_string_lossy().into_owned();
    let now = now_iso();
    let updates: Vec<RepoRemoteSnapshot> = repo_updates.into_iter().collect();

    let previous_same_root = load_snapshot(data_dir).filter(|existing| {
        existing
            .root
            .as_deref()
            .is_some_and(|stored| paths_equal(Path::new(stored), root))
    });

    let new_events = crate::events::detect_transitions(previous_same_root.as_ref(), &updates, &now);

    let mut snapshot = previous_same_root
        .unwrap_or_else(|| RemoteSnapshot::empty(Some(root_str.clone()), now.clone()));

    snapshot.generated_at = now.clone();
    snapshot.root = Some(root_str);

    for (host, health) in host_updates {
        snapshot.hosts.insert(host, health);
    }

    for update in updates {
        let entry = snapshot
            .repositories
            .entry(update.repository_id.clone())
            .or_insert_with(|| update.clone());
        entry.name = update.name;
        entry.relative_path = update.relative_path;
        entry.remote_name = update.remote_name;
        entry.remote_host = update.remote_host;
        entry.provider = update.provider;
        entry.project_path = update.project_path;
        if update.probe.is_some() {
            entry.probe = update.probe;
        }
        if update.fetch.is_some() {
            entry.fetch = update.fetch;
        }
        if update.forge.is_some() {
            entry.forge = update.forge;
        }
        entry.error = update.error;
    }

    let path = save_snapshot_atomic(data_dir, &snapshot)?;
    crate::events::append_and_save_events(data_dir, root, &now, &new_events)?;
    Ok((snapshot, path, new_events))
}

pub fn save_snapshot_atomic(
    data_dir: &Path,
    snapshot: &RemoteSnapshot,
) -> Result<PathBuf, AppError> {
    write_json_atomic(data_dir, REMOTE_SNAPSHOT_FILE, snapshot)
}

pub(crate) fn write_json_atomic<T: Serialize>(
    data_dir: &Path,
    filename: &str,
    payload: &T,
) -> Result<PathBuf, AppError> {
    fs::create_dir_all(data_dir).map_err(|e| AppError::io("Failed to create data directory", e))?;
    let target = data_dir.join(filename);
    let bytes = serde_json::to_vec_pretty(payload)
        .map_err(|e| AppError::Io(format!("Failed to serialize {filename}: {e}")))?;

    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let temporary = data_dir.join(format!(".{filename}.{}.{stamp}.tmp", std::process::id()));

    let write_res: io::Result<()> = (|| {
        let mut options = fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&temporary)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        drop(file);
        rename_replacing(&temporary, &target)?;
        Ok(())
    })();

    if let Err(err) = write_res {
        let _ = fs::remove_file(&temporary);
        return Err(AppError::io(&format!("Failed to persist {filename}"), err));
    }
    Ok(target)
}

fn rename_replacing(from: &Path, to: &Path) -> io::Result<()> {
    #[cfg(windows)]
    {
        // On Windows, a concurrent reader (Repo Observatory) or antivirus scan can briefly cause
        // AccessDenied / sharing violations during atomic replacement. Retry a few times cleanly.
        for attempt in 0..5 {
            match fs::rename(from, to) {
                Ok(()) => return Ok(()),
                Err(error)
                    if attempt < 4
                        && matches!(
                            error.kind(),
                            io::ErrorKind::PermissionDenied | io::ErrorKind::AlreadyExists
                        ) =>
                {
                    std::thread::sleep(std::time::Duration::from_millis(15 * (attempt as u64 + 1)));
                }
                Err(error) => return Err(error),
            }
        }
    }
    fs::rename(from, to)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contracts::{ForgeProvider, ProbeInfo};

    #[test]
    fn merges_partial_updates_without_erasing_other_repos() {
        let dir = tempfile::tempdir().unwrap();
        let root = Path::new("/tmp/fake-root");

        let repo_a = RepoRemoteSnapshot {
            repository_id: "aaaaaaaaaaaaaaaaaaaa".into(),
            name: "alpha".into(),
            relative_path: "alpha".into(),
            remote_name: Some("origin".into()),
            remote_host: Some("gitlab.com".into()),
            provider: ForgeProvider::GitLab,
            project_path: Some("org/alpha".into()),
            probe: Some(ProbeInfo {
                checked_at: "2026-12-08T20:00:00.000Z".into(),
                default_branch: Some("main".into()),
                remote_head_sha: Some("1111111111111111111111111111111111111111".into()),
                local_tracking_sha: Some("1111111111111111111111111111111111111111".into()),
                current_branch: Some("main".into()),
                current_upstream: Some("origin/main".into()),
                current_remote_sha: Some("1111111111111111111111111111111111111111".into()),
                current_local_tracking_sha: Some("1111111111111111111111111111111111111111".into()),
                upstream_gone: false,
                drifted: false,
                remote_branch_count: 1,
                latest_tag: None,
                submodules: Vec::new(),
            }),
            fetch: None,
            forge: None,
            error: None,
        };

        merge_and_save_snapshot(dir.path(), root, [], [repo_a]).unwrap();

        let repo_b = RepoRemoteSnapshot {
            repository_id: "bbbbbbbbbbbbbbbbbbbb".into(),
            name: "beta".into(),
            relative_path: "beta".into(),
            remote_name: Some("origin".into()),
            remote_host: Some("github.com".into()),
            provider: ForgeProvider::GitHub,
            project_path: Some("org/beta".into()),
            probe: None,
            fetch: None,
            forge: None,
            error: None,
        };

        let (merged, _, _) = merge_and_save_snapshot(dir.path(), root, [], [repo_b]).unwrap();
        assert_eq!(merged.repositories.len(), 2);
        assert!(merged.repositories.contains_key("aaaaaaaaaaaaaaaaaaaa"));
        assert!(merged.repositories.contains_key("bbbbbbbbbbbbbbbbbbbb"));
    }

    #[test]
    fn host_config_upsert_update_and_remove_persist_atomically() {
        use crate::contracts::{AuthSource, HostAuthConfig};

        let dir = tempfile::tempdir().unwrap();

        let added = upsert_host_config(
            dir.path(),
            "GitLab-Work",
            HostConfig {
                provider: Some(ForgeProvider::GitLab),
                api_url: Some("https://gitlab.intra.example.com/".into()),
                auth: Some(HostAuthConfig {
                    source: AuthSource::Auto,
                    env_var: Some("WORK_GL_TOKEN".into()),
                }),
                max_concurrency: Some(4),
                timeout_secs: Some(20),
            },
        )
        .unwrap();
        assert_eq!(added.action, "added");
        assert_eq!(added.host, "gitlab-work");
        assert!(added.warnings.is_empty());

        let loaded = load_remote_config(dir.path()).unwrap();
        let entry = loaded.hosts.get("gitlab-work").unwrap();
        assert_eq!(entry.provider, Some(ForgeProvider::GitLab));
        assert_eq!(
            entry.api_url.as_deref(),
            Some("https://gitlab.intra.example.com")
        );
        assert_eq!(entry.max_concurrency, Some(4));

        // Updating preserves case-insensitive uniqueness and warns if alias has no apiUrl.
        let updated = upsert_host_config(
            dir.path(),
            "gitlab-work",
            HostConfig {
                provider: Some(ForgeProvider::GitLab),
                api_url: None,
                ..HostConfig::default()
            },
        )
        .unwrap();
        assert_eq!(updated.action, "updated");
        assert_eq!(updated.warnings.len(), 1);

        // Rejects embedded credentials in apiUrl.
        let bad = upsert_host_config(
            dir.path(),
            "bad-host",
            HostConfig {
                provider: Some(ForgeProvider::GitLab),
                api_url: Some("https://user:pass@gitlab.intra.example.com".into()),
                ..HostConfig::default()
            },
        );
        assert!(bad.is_err());

        // Remove succeeds once, then returns NotFound.
        let removed = remove_host_config(dir.path(), "GITLAB-WORK").unwrap();
        assert_eq!(removed.action, "removed");
        assert!(remove_host_config(dir.path(), "gitlab-work").is_err());
    }
}
