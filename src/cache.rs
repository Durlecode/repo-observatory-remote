use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use chrono::Utc;

use crate::contracts::{
    HostHealth, RemoteConfig, RemoteSnapshot, RepoRemoteSnapshot, SCHEMA_VERSION,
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

fn validate_remote_config(cfg: &RemoteConfig) -> Result<(), AppError> {
    for (host, entry) in &cfg.hosts {
        if host.trim().is_empty() || host.chars().any(char::is_control) {
            return Err(AppError::Config(
                "Invalid host key in remote-config.json".into(),
            ));
        }
        if let Some(url) = entry.api_url.as_deref() {
            if !(url.starts_with("https://") || url.starts_with("http://")) {
                return Err(AppError::Config(format!(
                    "Host '{host}' apiUrl must start with https:// or http://"
                )));
            }
            if url.contains('@') {
                return Err(AppError::Config(format!(
                    "Host '{host}' apiUrl must not embed credentials"
                )));
            }
        }
    }
    Ok(())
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
/// for the same root) and persists atomically with 0600 permissions on Unix.
pub fn merge_and_save_snapshot(
    data_dir: &Path,
    root: &Path,
    host_updates: impl IntoIterator<Item = (String, HostHealth)>,
    repo_updates: impl IntoIterator<Item = RepoRemoteSnapshot>,
) -> Result<(RemoteSnapshot, PathBuf), AppError> {
    let root_str = root.to_string_lossy().into_owned();
    let now = now_iso();

    let mut snapshot = match load_snapshot(data_dir) {
        Some(existing)
            if existing
                .root
                .as_deref()
                .is_some_and(|stored| paths_equal(Path::new(stored), root)) =>
        {
            existing
        }
        _ => RemoteSnapshot::empty(Some(root_str.clone()), now.clone()),
    };

    snapshot.generated_at = now;
    snapshot.root = Some(root_str);

    for (host, health) in host_updates {
        snapshot.hosts.insert(host, health);
    }

    for update in repo_updates {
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
    Ok((snapshot, path))
}

pub fn save_snapshot_atomic(
    data_dir: &Path,
    snapshot: &RemoteSnapshot,
) -> Result<PathBuf, AppError> {
    fs::create_dir_all(data_dir).map_err(|e| AppError::io("Failed to create data directory", e))?;
    let target = data_dir.join(REMOTE_SNAPSHOT_FILE);
    let bytes = serde_json::to_vec_pretty(snapshot)
        .map_err(|e| AppError::Io(format!("Failed to serialize remote-snapshot.json: {e}")))?;

    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let temporary = data_dir.join(format!(
        ".{REMOTE_SNAPSHOT_FILE}.{}.{stamp}.tmp",
        std::process::id()
    ));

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
        return Err(AppError::io("Failed to persist remote-snapshot.json", err));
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

        let (merged, _) = merge_and_save_snapshot(dir.path(), root, [], [repo_b]).unwrap();
        assert_eq!(merged.repositories.len(), 2);
        assert!(merged.repositories.contains_key("aaaaaaaaaaaaaaaaaaaa"));
        assert!(merged.repositories.contains_key("bbbbbbbbbbbbbbbbbbbb"));
    }
}
