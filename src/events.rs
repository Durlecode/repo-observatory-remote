use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::Path;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::cache::write_json_atomic;
use crate::contracts::{CiState, RemoteSnapshot, RepoRemoteSnapshot, SCHEMA_VERSION};
use crate::discovery::{paths_equal, WorkspaceContext};
use crate::error::AppError;
use crate::forge::short_sha;

pub const REMOTE_EVENTS_FILE: &str = "remote-events.json";
pub const MAX_STORED_EVENTS: usize = 200;
const MAX_EVENTS_BYTES: u64 = 1024 * 1024;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "camelCase")]
pub enum EventSeverity {
    Info,
    Warning,
    Critical,
}

impl EventSeverity {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Info => "info",
            Self::Warning => "warning",
            Self::Critical => "critical",
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum RemoteEventKind {
    DriftDetected,
    DriftResolved,
    UpstreamGone,
    SubmoduleDrifted,
    CiFailed,
    CiFailureChanged,
    CiRecovered,
    MergeRequestOpened,
    MergeRequestClosed,
    MergeRequestConflicts,
    MergeRequestUnresolvedIncreased,
    ReleasePublished,
}

impl RemoteEventKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::DriftDetected => "driftDetected",
            Self::DriftResolved => "driftResolved",
            Self::UpstreamGone => "upstreamGone",
            Self::SubmoduleDrifted => "submoduleDrifted",
            Self::CiFailed => "ciFailed",
            Self::CiFailureChanged => "ciFailureChanged",
            Self::CiRecovered => "ciRecovered",
            Self::MergeRequestOpened => "mergeRequestOpened",
            Self::MergeRequestClosed => "mergeRequestClosed",
            Self::MergeRequestConflicts => "mergeRequestConflicts",
            Self::MergeRequestUnresolvedIncreased => "mergeRequestUnresolvedIncreased",
            Self::ReleasePublished => "releasePublished",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct RemoteEvent {
    pub id: String,
    pub detected_at: String,
    pub kind: RemoteEventKind,
    pub severity: EventSeverity,
    pub repository_id: String,
    pub repository_name: String,
    pub relative_path: String,
    pub summary: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub details: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct RemoteEventsLog {
    pub schema_version: u32,
    pub updated_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub root: Option<String>,
    #[serde(default)]
    pub events: Vec<RemoteEvent>,
}

impl RemoteEventsLog {
    pub fn empty(root: Option<String>, updated_at: String) -> Self {
        Self {
            schema_version: SCHEMA_VERSION,
            updated_at,
            root,
            events: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct ChangesFilter {
    pub since: Option<Duration>,
    pub min_severity: Option<EventSeverity>,
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChangesReport {
    pub root: String,
    pub log_present: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<String>,
    pub total: usize,
    pub critical: usize,
    pub warning: usize,
    pub info: usize,
    pub events: Vec<RemoteEvent>,
}

/// Parses a lookback duration such as `15m`, `2h`, `7d`, or bare seconds (`3600`), capped at 30d.
pub fn parse_lookback_duration(raw: &str) -> Result<Duration, AppError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(AppError::Usage("Duration cannot be empty".into()));
    }
    let (num_part, multiplier) = if let Some(v) = trimmed.strip_suffix('s') {
        (v, 1u64)
    } else if let Some(v) = trimmed.strip_suffix('m') {
        (v, 60u64)
    } else if let Some(v) = trimmed.strip_suffix('h') {
        (v, 3600u64)
    } else if let Some(v) = trimmed.strip_suffix('d') {
        (v, 86_400u64)
    } else {
        (trimmed, 1u64)
    };
    let count: u64 = num_part.parse().map_err(|_| {
        AppError::Usage(format!(
            "Invalid duration '{trimmed}' (expected e.g. 15m, 2h, 7d)"
        ))
    })?;
    let secs = count.saturating_mul(multiplier);
    if secs > 30 * 86_400 {
        return Err(AppError::Usage(
            "Lookback duration cannot exceed 30d".into(),
        ));
    }
    Ok(Duration::from_secs(secs))
}

pub fn parse_severity(raw: &str) -> Result<EventSeverity, AppError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "info" => Ok(EventSeverity::Info),
        "warning" | "warn" => Ok(EventSeverity::Warning),
        "critical" | "crit" => Ok(EventSeverity::Critical),
        _ => Err(AppError::Usage(format!(
            "Invalid severity '{raw}' (expected info, warning, or critical)"
        ))),
    }
}

/// Detects meaningful state transitions between `previous` and `incoming` repository updates.
///
/// Cold-cache invariant: when `previous` is `None` or a repository has no prior cached record,
/// zero events are emitted so first runs never flood the journal with initial-state noise.
pub fn detect_transitions(
    previous: Option<&RemoteSnapshot>,
    incoming: &[RepoRemoteSnapshot],
    detected_at: &str,
) -> Vec<RemoteEvent> {
    let Some(prev_snap) = previous else {
        return Vec::new();
    };

    let mut events = Vec::new();
    for next in incoming {
        let Some(prev) = prev_snap.repositories.get(&next.repository_id) else {
            continue;
        };

        if let (Some(prev_probe), Some(next_probe)) = (prev.probe.as_ref(), next.probe.as_ref()) {
            // Drift transitions (or remote HEAD moving further ahead while already drifted).
            if !prev_probe.drifted && next_probe.drifted {
                let branch = next_probe.default_branch.as_deref().unwrap_or("default");
                let summary = match (
                    next_probe.local_tracking_sha.as_deref(),
                    next_probe.remote_head_sha.as_deref(),
                ) {
                    (Some(local), Some(remote)) if local != remote => format!(
                        "Origin moved ahead on {branch} ({} -> {})",
                        short_sha(local),
                        short_sha(remote)
                    ),
                    _ => format!("Remote drift detected on {branch}"),
                };
                events.push(make_event(
                    detected_at,
                    RemoteEventKind::DriftDetected,
                    EventSeverity::Warning,
                    next,
                    summary,
                    Some(json!({
                        "branch": branch,
                        "localSha": next_probe.local_tracking_sha,
                        "remoteSha": next_probe.remote_head_sha,
                    })),
                ));
            } else if prev_probe.drifted && !next_probe.drifted {
                let branch = next_probe.default_branch.as_deref().unwrap_or("default");
                events.push(make_event(
                    detected_at,
                    RemoteEventKind::DriftResolved,
                    EventSeverity::Info,
                    next,
                    format!("Remote drift resolved on {branch}"),
                    Some(json!({ "branch": branch })),
                ));
            } else if prev_probe.drifted
                && next_probe.drifted
                && prev_probe.remote_head_sha.is_some()
                && next_probe.remote_head_sha.is_some()
                && prev_probe.remote_head_sha != next_probe.remote_head_sha
            {
                let branch = next_probe.default_branch.as_deref().unwrap_or("default");
                let old_sha = prev_probe.remote_head_sha.as_deref().unwrap_or("");
                let new_sha = next_probe.remote_head_sha.as_deref().unwrap_or("");
                events.push(make_event(
                    detected_at,
                    RemoteEventKind::DriftDetected,
                    EventSeverity::Warning,
                    next,
                    format!(
                        "Origin advanced further on {branch} ({} -> {})",
                        short_sha(old_sha),
                        short_sha(new_sha)
                    ),
                    Some(json!({
                        "branch": branch,
                        "previousRemoteSha": old_sha,
                        "remoteSha": new_sha,
                    })),
                ));
            }

            if !prev_probe.upstream_gone && next_probe.upstream_gone {
                let upstream = next_probe
                    .current_upstream
                    .as_deref()
                    .unwrap_or("upstream branch");
                events.push(make_event(
                    detected_at,
                    RemoteEventKind::UpstreamGone,
                    EventSeverity::Warning,
                    next,
                    format!("Tracked upstream branch '{upstream}' disappeared on remote"),
                    Some(json!({ "upstream": upstream })),
                ));
            }

            // Submodule drift transitions
            let prev_subs: HashMap<&str, _> = prev_probe
                .submodules
                .iter()
                .map(|s| (s.path.as_str(), s))
                .collect();
            for sub in &next_probe.submodules {
                if !sub.drifted {
                    continue;
                }
                let prev_sub = prev_subs.get(sub.path.as_str());
                let became_drifted = match prev_sub {
                    Some(p) => {
                        !p.drifted || (p.remote_sha != sub.remote_sha && sub.remote_sha.is_some())
                    }
                    None => !prev_probe.submodules.is_empty(),
                };
                if became_drifted {
                    let pin = sub
                        .pinned_sha
                        .as_deref()
                        .map(short_sha)
                        .unwrap_or_else(|| "-".into());
                    let rem = sub
                        .remote_sha
                        .as_deref()
                        .map(short_sha)
                        .unwrap_or_else(|| "-".into());
                    events.push(make_event(
                        detected_at,
                        RemoteEventKind::SubmoduleDrifted,
                        EventSeverity::Warning,
                        next,
                        format!(
                            "Submodule '{}' remote moved ahead ({pin} -> {rem})",
                            sub.path
                        ),
                        Some(json!({
                            "submodulePath": sub.path,
                            "targetBranch": sub.target_branch,
                            "pinnedSha": sub.pinned_sha,
                            "remoteSha": sub.remote_sha,
                        })),
                    ));
                }
            }
        }

        if let (Some(prev_forge), Some(next_forge)) = (prev.forge.as_ref(), next.forge.as_ref()) {
            // Default-branch CI transitions
            let prev_ci = prev_forge.default_branch_ci.as_ref();
            let next_ci = next_forge.default_branch_ci.as_ref();
            let prev_status = prev_ci.map(|c| c.status);
            let next_status = next_ci.map(|c| c.status);

            let prev_jobs = normalize_job_set(prev_ci.map(|c| c.failed_jobs.as_slice()));
            let next_jobs = normalize_job_set(next_ci.map(|c| c.failed_jobs.as_slice()));
            let failure_jobs_changed = prev_status == Some(CiState::Failed)
                && next_status == Some(CiState::Failed)
                && !prev_jobs.is_empty()
                && !next_jobs.is_empty()
                && prev_jobs != next_jobs;

            if failure_jobs_changed {
                let branch = next_forge.default_branch.as_deref().unwrap_or("default");
                let prev_set: HashSet<&str> = prev_jobs.iter().map(String::as_str).collect();
                let next_set: HashSet<&str> = next_jobs.iter().map(String::as_str).collect();
                let removed: Vec<&str> = prev_jobs
                    .iter()
                    .map(String::as_str)
                    .filter(|job| !next_set.contains(*job))
                    .collect();
                let added: Vec<&str> = next_jobs
                    .iter()
                    .map(String::as_str)
                    .filter(|job| !prev_set.contains(*job))
                    .collect();
                let mut parts = Vec::new();
                if !removed.is_empty() {
                    parts.push(format!("-{}", removed.join(", -")));
                }
                if !added.is_empty() {
                    parts.push(format!("+{}", added.join(", +")));
                }
                events.push(make_event(
                    detected_at,
                    RemoteEventKind::CiFailureChanged,
                    EventSeverity::Critical,
                    next,
                    format!(
                        "Default-branch CI failure changed on {branch} ({})",
                        parts.join(", ")
                    ),
                    Some(json!({
                        "branch": branch,
                        "sha": next_ci.and_then(|c| c.sha.clone()),
                        "previousFailedJobs": prev_jobs,
                        "failedJobs": next_jobs,
                        "url": next_ci.and_then(|c| c.url.clone()),
                    })),
                ));
            } else if next_status == Some(CiState::Failed)
                && (prev_status != Some(CiState::Failed)
                    || (prev_ci.and_then(|c| c.sha.as_deref())
                        != next_ci.and_then(|c| c.sha.as_deref())
                        && next_ci.and_then(|c| c.sha.as_deref()).is_some()))
            {
                let branch = next_forge.default_branch.as_deref().unwrap_or("default");
                let failed_jobs = next_ci.map(|c| c.failed_jobs.clone()).unwrap_or_default();
                let jobs_suffix = if failed_jobs.is_empty() {
                    String::new()
                } else {
                    format!(" ({})", failed_jobs.join(", "))
                };
                events.push(make_event(
                    detected_at,
                    RemoteEventKind::CiFailed,
                    EventSeverity::Critical,
                    next,
                    format!("Default-branch CI failed on {branch}{jobs_suffix}"),
                    Some(json!({
                        "branch": branch,
                        "sha": next_ci.and_then(|c| c.sha.clone()),
                        "failedJobs": failed_jobs,
                        "url": next_ci.and_then(|c| c.url.clone()),
                    })),
                ));
            } else if prev_status == Some(CiState::Failed) && next_status == Some(CiState::Success)
            {
                let branch = next_forge.default_branch.as_deref().unwrap_or("default");
                events.push(make_event(
                    detected_at,
                    RemoteEventKind::CiRecovered,
                    EventSeverity::Info,
                    next,
                    format!("Default-branch CI recovered on {branch}"),
                    Some(json!({
                        "branch": branch,
                        "sha": next_ci.and_then(|c| c.sha.clone()),
                    })),
                ));
            }

            // Open MR/PR transitions
            let prev_mrs: HashMap<u64, _> = prev_forge
                .open_requests
                .iter()
                .map(|m| (m.number, m))
                .collect();
            let next_mrs: HashMap<u64, _> = next_forge
                .open_requests
                .iter()
                .map(|m| (m.number, m))
                .collect();

            for mr in &next_forge.open_requests {
                match prev_mrs.get(&mr.number) {
                    None => {
                        events.push(make_event(
                            detected_at,
                            RemoteEventKind::MergeRequestOpened,
                            EventSeverity::Info,
                            next,
                            format!(
                                "!{} opened: {} ({} -> {})",
                                mr.number, mr.title, mr.source_branch, mr.target_branch
                            ),
                            Some(json!({
                                "number": mr.number,
                                "sourceBranch": mr.source_branch,
                                "targetBranch": mr.target_branch,
                                "draft": mr.draft,
                                "url": mr.url,
                            })),
                        ));
                    }
                    Some(old) => {
                        if !old.has_conflicts && mr.has_conflicts {
                            events.push(make_event(
                                detected_at,
                                RemoteEventKind::MergeRequestConflicts,
                                EventSeverity::Critical,
                                next,
                                format!(
                                    "!{} now has merge conflicts ({})",
                                    mr.number, mr.source_branch
                                ),
                                Some(json!({
                                    "number": mr.number,
                                    "sourceBranch": mr.source_branch,
                                    "url": mr.url,
                                })),
                            ));
                        }
                        if let (Some(old_u), Some(new_u)) =
                            (old.unresolved_discussions, mr.unresolved_discussions)
                        {
                            if new_u > old_u {
                                events.push(make_event(
                                    detected_at,
                                    RemoteEventKind::MergeRequestUnresolvedIncreased,
                                    EventSeverity::Warning,
                                    next,
                                    format!(
                                        "!{} has new unresolved discussions ({old_u} -> {new_u})",
                                        mr.number
                                    ),
                                    Some(json!({
                                        "number": mr.number,
                                        "previousUnresolved": old_u,
                                        "unresolvedDiscussions": new_u,
                                        "url": mr.url,
                                    })),
                                ));
                            }
                        }
                    }
                }
            }

            for old_mr in &prev_forge.open_requests {
                if !next_mrs.contains_key(&old_mr.number) {
                    events.push(make_event(
                        detected_at,
                        RemoteEventKind::MergeRequestClosed,
                        EventSeverity::Info,
                        next,
                        format!(
                            "!{} closed or merged: {} ({})",
                            old_mr.number, old_mr.title, old_mr.source_branch
                        ),
                        Some(json!({
                            "number": old_mr.number,
                            "sourceBranch": old_mr.source_branch,
                            "url": old_mr.url,
                        })),
                    ));
                }
            }

            // Release transitions
            let prev_tag = prev_forge.latest_release.as_ref().map(|r| r.tag.as_str());
            if let Some(rel) = next_forge.latest_release.as_ref() {
                if prev_tag != Some(rel.tag.as_str()) {
                    events.push(make_event(
                        detected_at,
                        RemoteEventKind::ReleasePublished,
                        EventSeverity::Info,
                        next,
                        format!("New release published: {}", rel.tag),
                        Some(json!({
                            "tag": rel.tag,
                            "previousTag": prev_tag,
                            "url": rel.url,
                        })),
                    ));
                }
            }
        }
    }

    events
}

fn normalize_job_set(jobs: Option<&[String]>) -> Vec<String> {
    let Some(jobs) = jobs else {
        return Vec::new();
    };
    let mut normalized: Vec<String> = jobs
        .iter()
        .map(|job| job.trim())
        .filter(|job| !job.is_empty())
        .map(ToString::to_string)
        .collect();
    normalized.sort();
    normalized.dedup();
    normalized
}

fn make_event(
    detected_at: &str,
    kind: RemoteEventKind,
    severity: EventSeverity,
    repo: &RepoRemoteSnapshot,
    summary: String,
    details: Option<Value>,
) -> RemoteEvent {
    let mut hasher = Sha256::new();
    hasher.update(detected_at.as_bytes());
    hasher.update(b"|");
    hasher.update(kind.as_str().as_bytes());
    hasher.update(b"|");
    hasher.update(repo.repository_id.as_bytes());
    hasher.update(b"|");
    hasher.update(summary.as_bytes());
    let digest = hasher.finalize();
    let mut id = String::with_capacity(16);
    for byte in &digest[..8] {
        use std::fmt::Write as _;
        let _ = write!(&mut id, "{byte:02x}");
    }

    RemoteEvent {
        id,
        detected_at: detected_at.to_string(),
        kind,
        severity,
        repository_id: repo.repository_id.clone(),
        repository_name: repo.name.clone(),
        relative_path: repo.relative_path.clone(),
        summary,
        details,
    }
}

pub fn load_events_log(data_dir: &Path) -> Option<RemoteEventsLog> {
    let path = data_dir.join(REMOTE_EVENTS_FILE);
    let meta = fs::metadata(&path).ok()?;
    if meta.len() > MAX_EVENTS_BYTES {
        return None;
    }
    let raw = fs::read_to_string(&path).ok()?;
    let log: RemoteEventsLog = serde_json::from_str(&raw).ok()?;
    if log.schema_version != SCHEMA_VERSION {
        return None;
    }
    Some(log)
}

/// Prepends newly detected transition events into `remote-events.json` (newest first, capped at
/// `MAX_STORED_EVENTS`, atomic `0600` write on Unix). Does nothing when `new_events` is empty.
pub fn append_and_save_events(
    data_dir: &Path,
    root: &Path,
    updated_at: &str,
    new_events: &[RemoteEvent],
) -> Result<(), AppError> {
    if new_events.is_empty() {
        return Ok(());
    }
    let root_str = root.to_string_lossy().into_owned();
    let mut log = match load_events_log(data_dir) {
        Some(existing)
            if existing
                .root
                .as_deref()
                .is_some_and(|stored| paths_equal(Path::new(stored), root)) =>
        {
            existing
        }
        _ => RemoteEventsLog::empty(Some(root_str.clone()), updated_at.to_string()),
    };

    log.updated_at = updated_at.to_string();
    log.root = Some(root_str);

    // Prepend newest events so readers see most recent changes first.
    let mut combined =
        Vec::with_capacity((new_events.len() + log.events.len()).min(MAX_STORED_EVENTS));
    for ev in new_events {
        combined.push(ev.clone());
    }
    for ev in log.events {
        if combined.len() >= MAX_STORED_EVENTS {
            break;
        }
        combined.push(ev);
    }
    combined.truncate(MAX_STORED_EVENTS);
    log.events = combined;

    let _ = write_json_atomic(data_dir, REMOTE_EVENTS_FILE, &log)?;
    Ok(())
}

/// Reads filtered transition events for the selected repositories in `ctx` strictly offline.
pub fn read_changes(ctx: &WorkspaceContext, filter: &ChangesFilter) -> ChangesReport {
    let root_str = ctx.root.to_string_lossy().into_owned();
    let cached = load_events_log(&ctx.data_dir).filter(|log| {
        log.root
            .as_deref()
            .is_some_and(|stored| paths_equal(Path::new(stored), &ctx.root))
    });

    let Some(log) = cached else {
        return ChangesReport {
            root: root_str,
            log_present: false,
            updated_at: None,
            total: 0,
            critical: 0,
            warning: 0,
            info: 0,
            events: Vec::new(),
        };
    };

    let allowed_ids: HashSet<&str> = ctx.repositories.iter().map(|r| r.id.as_str()).collect();
    let now = Utc::now();
    let limit = filter.limit.unwrap_or(50).clamp(1, MAX_STORED_EVENTS);

    let mut events = Vec::new();
    for ev in log.events {
        if !allowed_ids.contains(ev.repository_id.as_str()) {
            continue;
        }
        if let Some(min_sev) = filter.min_severity {
            if ev.severity < min_sev {
                continue;
            }
        }
        if let Some(since) = filter.since {
            let Ok(parsed) = DateTime::parse_from_rfc3339(&ev.detected_at) else {
                continue;
            };
            let age = now.signed_duration_since(parsed.with_timezone(&Utc));
            match age.to_std() {
                Ok(elapsed) if elapsed <= since => {}
                _ => continue,
            }
        }
        events.push(ev);
        if events.len() >= limit {
            break;
        }
    }

    let critical = events
        .iter()
        .filter(|e| e.severity == EventSeverity::Critical)
        .count();
    let warning = events
        .iter()
        .filter(|e| e.severity == EventSeverity::Warning)
        .count();
    let info = events
        .iter()
        .filter(|e| e.severity == EventSeverity::Info)
        .count();

    ChangesReport {
        root: root_str,
        log_present: true,
        updated_at: Some(log.updated_at),
        total: events.len(),
        critical,
        warning,
        info,
        events,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contracts::{
        CiStatusInfo, ForgeInfo, ForgeProvider, OpenMergeRequest, ProbeInfo, RemoteReleaseInfo,
        ReviewState, SubmoduleProbeInfo,
    };

    fn sample_repo(id: &str) -> RepoRemoteSnapshot {
        RepoRemoteSnapshot {
            repository_id: id.into(),
            name: "alpha".into(),
            relative_path: "alpha".into(),
            remote_name: Some("origin".into()),
            remote_host: Some("gitlab.com".into()),
            provider: ForgeProvider::GitLab,
            project_path: Some("org/alpha".into()),
            probe: Some(ProbeInfo {
                checked_at: "2026-12-10T10:00:00Z".into(),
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
                latest_tag: Some("v1.0.0".into()),
                submodules: vec![SubmoduleProbeInfo {
                    name: "core".into(),
                    path: "libs/core".into(),
                    url: "git@gitlab.com:org/core.git".into(),
                    remote_host: Some("gitlab.com".into()),
                    target_branch: Some("main".into()),
                    pinned_sha: Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into()),
                    local_head_sha: Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into()),
                    remote_sha: Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into()),
                    drifted: false,
                    local_mismatch: false,
                    error: None,
                }],
            }),
            fetch: None,
            forge: Some(ForgeInfo {
                synced_at: "2026-12-10T10:00:00Z".into(),
                web_url: None,
                default_branch: Some("main".into()),
                open_requests: vec![OpenMergeRequest {
                    number: 10,
                    title: "feat: api".into(),
                    source_branch: "agent/api".into(),
                    target_branch: "main".into(),
                    author: Some("dev".into()),
                    draft: false,
                    review_state: ReviewState::Pending,
                    has_conflicts: false,
                    ci_status: CiState::Success,
                    unresolved_discussions: Some(0),
                    is_current_branch: false,
                    is_agent_branch: true,
                    updated_at: None,
                    url: None,
                }],
                default_branch_ci: Some(CiStatusInfo {
                    status: CiState::Success,
                    sha: Some("11111111".into()),
                    updated_at: None,
                    url: None,
                    failed_jobs: Vec::new(),
                }),
                latest_remote_commits: Vec::new(),
                latest_release: Some(RemoteReleaseInfo {
                    tag: "v1.0.0".into(),
                    name: None,
                    published_at: None,
                    url: None,
                }),
                etag: None,
            }),
            error: None,
        }
    }

    #[test]
    fn cold_cache_emits_zero_events() {
        let incoming = vec![sample_repo("aaaaaaaaaaaaaaaaaaaa")];
        let events = detect_transitions(None, &incoming, "2026-12-10T10:05:00Z");
        assert!(events.is_empty());
    }

    #[test]
    fn detects_drift_ci_mr_submodule_and_release_transitions() {
        let mut prev_snap =
            RemoteSnapshot::empty(Some("/tmp/ws".into()), "2026-12-10T10:00:00Z".into());
        prev_snap.repositories.insert(
            "aaaaaaaaaaaaaaaaaaaa".into(),
            sample_repo("aaaaaaaaaaaaaaaaaaaa"),
        );

        let mut next = sample_repo("aaaaaaaaaaaaaaaaaaaa");
        let probe = next.probe.as_mut().unwrap();
        probe.drifted = true;
        probe.remote_head_sha = Some("2222222222222222222222222222222222222222".into());
        probe.submodules[0].drifted = true;
        probe.submodules[0].remote_sha = Some("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".into());

        let forge = next.forge.as_mut().unwrap();
        forge.default_branch_ci.as_mut().unwrap().status = CiState::Failed;
        forge.default_branch_ci.as_mut().unwrap().failed_jobs = vec!["unit-tests".into()];
        forge.open_requests[0].has_conflicts = true;
        forge.open_requests[0].unresolved_discussions = Some(2);
        forge.open_requests.push(OpenMergeRequest {
            number: 11,
            title: "fix: hotfix".into(),
            source_branch: "fix/hotfix".into(),
            target_branch: "main".into(),
            author: Some("dev".into()),
            draft: false,
            review_state: ReviewState::Pending,
            has_conflicts: false,
            ci_status: CiState::Running,
            unresolved_discussions: Some(0),
            is_current_branch: false,
            is_agent_branch: false,
            updated_at: None,
            url: None,
        });
        forge.latest_release.as_mut().unwrap().tag = "v1.1.0".into();

        let events = detect_transitions(Some(&prev_snap), &[next], "2026-12-10T10:10:00Z");
        let kinds: Vec<RemoteEventKind> = events.iter().map(|e| e.kind).collect();

        assert!(kinds.contains(&RemoteEventKind::DriftDetected));
        assert!(kinds.contains(&RemoteEventKind::SubmoduleDrifted));
        assert!(kinds.contains(&RemoteEventKind::CiFailed));
        assert!(kinds.contains(&RemoteEventKind::MergeRequestConflicts));
        assert!(kinds.contains(&RemoteEventKind::MergeRequestUnresolvedIncreased));
        assert!(kinds.contains(&RemoteEventKind::MergeRequestOpened));
        assert!(kinds.contains(&RemoteEventKind::ReleasePublished));
    }

    #[test]
    fn event_log_caps_at_max_stored_events() {
        let dir = tempfile::tempdir().unwrap();
        let root = Path::new("/tmp/ws-cap");
        let repo = sample_repo("aaaaaaaaaaaaaaaaaaaa");
        let batch: Vec<RemoteEvent> = (0..220)
            .map(|i| {
                make_event(
                    "2026-12-10T10:00:00Z",
                    RemoteEventKind::DriftDetected,
                    EventSeverity::Warning,
                    &repo,
                    format!("event #{i}"),
                    None,
                )
            })
            .collect();

        append_and_save_events(dir.path(), root, "2026-12-10T10:00:00Z", &batch).unwrap();
        let loaded = load_events_log(dir.path()).unwrap();
        assert_eq!(loaded.events.len(), MAX_STORED_EVENTS);
        assert_eq!(loaded.events[0].summary, "event #0");
    }

    #[test]
    fn detects_ci_failure_job_set_shift_behind_steady_red_ci() {
        let mut prev_repo = sample_repo("aaaaaaaaaaaaaaaaaaaa");
        let prev_ci = prev_repo
            .forge
            .as_mut()
            .unwrap()
            .default_branch_ci
            .as_mut()
            .unwrap();
        prev_ci.status = CiState::Failed;
        prev_ci.failed_jobs = vec!["integration-postgres".into()];

        let mut prev_snap =
            RemoteSnapshot::empty(Some("/tmp/ws".into()), "2026-12-10T10:00:00Z".into());
        prev_snap
            .repositories
            .insert("aaaaaaaaaaaaaaaaaaaa".into(), prev_repo);

        // Same failed job set on same SHA emits no duplicate event.
        let mut same_next = sample_repo("aaaaaaaaaaaaaaaaaaaa");
        let same_ci = same_next
            .forge
            .as_mut()
            .unwrap()
            .default_branch_ci
            .as_mut()
            .unwrap();
        same_ci.status = CiState::Failed;
        same_ci.failed_jobs = vec!["integration-postgres".into()];
        let same_events =
            detect_transitions(Some(&prev_snap), &[same_next], "2026-12-10T10:05:00Z");
        assert!(same_events.is_empty());

        // Different failed job set while staying red emits `CiFailureChanged`.
        let mut shifted_next = sample_repo("aaaaaaaaaaaaaaaaaaaa");
        let shifted_ci = shifted_next
            .forge
            .as_mut()
            .unwrap()
            .default_branch_ci
            .as_mut()
            .unwrap();
        shifted_ci.status = CiState::Failed;
        shifted_ci.failed_jobs = vec!["typescript-check".into()];
        let shifted_events =
            detect_transitions(Some(&prev_snap), &[shifted_next], "2026-12-10T10:15:00Z");
        assert_eq!(shifted_events.len(), 1);
        assert_eq!(shifted_events[0].kind, RemoteEventKind::CiFailureChanged);
        assert_eq!(shifted_events[0].severity, EventSeverity::Critical);
        assert!(shifted_events[0].summary.contains("-integration-postgres"));
        assert!(shifted_events[0].summary.contains("+typescript-check"));
        let details = shifted_events[0].details.as_ref().unwrap();
        assert_eq!(
            details["previousFailedJobs"],
            json!(["integration-postgres"])
        );
        assert_eq!(details["failedJobs"], json!(["typescript-check"]));
    }
}
