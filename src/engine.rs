use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tokio::task::JoinSet;

use crate::auth::AuthResolver;
use crate::cache::{load_snapshot, merge_and_save_snapshot, now_iso};
use crate::contracts::{
    CiState, FetchInfo, FetchStatus, ForgeProvider, HostHealth, HostSummary, RemoteConfig,
    RepoRemoteSnapshot,
};
use crate::discovery::{paths_equal, DiscoveredRepo, WorkspaceContext};
use crate::error::AppError;
use crate::events::RemoteEvent;
use crate::forge::github::sync_github_batch;
use crate::forge::gitlab::sync_gitlab_batch;
use crate::forge::{build_http_client, ForgeCallError, ForgeSyncOutcome, ForgeTarget};
use crate::git_remote::{fetch_repository, probe_repository, GitOpFailure};
use crate::scheduler::HostScheduler;
use crate::submodules::{probe_submodules_for_repo, SubmoduleRemoteCache};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostsReport {
    pub root: String,
    pub total_repositories: usize,
    pub without_remote: usize,
    pub hosts: Vec<HostSummary>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProbeReport {
    pub root: String,
    pub checked_at: String,
    pub total: usize,
    pub probed: usize,
    pub drifted: usize,
    pub upstream_gone: usize,
    pub submodules_drifted: usize,
    pub skipped_no_remote: usize,
    pub errors: usize,
    pub hosts: BTreeMap<String, HostHealth>,
    pub repositories: Vec<RepoRemoteSnapshot>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub new_events: Vec<RemoteEvent>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FetchReport {
    pub root: String,
    pub fetched_at: String,
    pub drifted_only: bool,
    pub total: usize,
    pub updated: usize,
    pub up_to_date: usize,
    pub skipped_locked: usize,
    pub skipped_no_remote: usize,
    pub skipped_unreachable: usize,
    pub failed: usize,
    pub hosts: BTreeMap<String, HostHealth>,
    pub repositories: Vec<RepoRemoteSnapshot>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SyncReport {
    pub root: String,
    pub synced_at: String,
    pub total: usize,
    pub synced: usize,
    pub not_modified: usize,
    pub skipped_non_forge: usize,
    pub open_requests_total: usize,
    pub unresolved_discussions_total: u64,
    pub ci_failed_total: usize,
    pub errors: usize,
    pub hosts: BTreeMap<String, HostHealth>,
    pub repositories: Vec<RepoRemoteSnapshot>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub new_events: Vec<RemoteEvent>,
}

#[derive(Debug, Clone, Default)]
pub struct StatusFilter {
    pub only_drifted: bool,
    pub only_open_mrs: bool,
    pub only_ci_failed: bool,
    pub only_unresolved: bool,
    pub only_current_branch_mr: bool,
    pub only_submodule_drifted: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StatusReport {
    pub root: String,
    pub snapshot_present: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub generated_at: Option<String>,
    pub total: usize,
    pub drifted: usize,
    pub submodules_drifted: usize,
    pub open_requests_total: usize,
    pub unresolved_discussions_total: u64,
    pub current_branch_requests: usize,
    pub agent_branch_requests: usize,
    pub ci_failed_total: usize,
    pub hosts: BTreeMap<String, HostHealth>,
    pub repositories: Vec<RepoRemoteSnapshot>,
}

pub async fn list_hosts(ctx: &WorkspaceContext, config: &RemoteConfig) -> HostsReport {
    let auth_resolver = AuthResolver::new(config.clone());
    let scheduler = HostScheduler::new(config.clone());
    let mut counts: BTreeMap<String, usize> = BTreeMap::new();
    let mut without_remote = 0usize;

    for repo in &ctx.repositories {
        match repo.remote_host.as_deref() {
            Some(host) => *counts.entry(host.to_ascii_lowercase()).or_insert(0) += 1,
            None => without_remote += 1,
        }
    }
    for configured_host in config.hosts.keys() {
        counts
            .entry(configured_host.to_ascii_lowercase())
            .or_insert(0);
    }

    let mut hosts = Vec::with_capacity(counts.len());
    for (host, repo_count) in counts {
        let resolved = scheduler.resolved_host(&host);
        let auth = auth_resolver.resolve(&host).await;
        let auth_available = resolved.provider == ForgeProvider::Git || auth.token.is_some();
        let configured = config.hosts.keys().any(|k| k.eq_ignore_ascii_case(&host));
        hosts.push(HostSummary {
            host,
            provider: resolved.provider,
            api_url: resolved.api_url,
            repo_count,
            auth_available,
            auth_source: auth.source_label,
            max_concurrency: resolved.max_concurrency,
            configured,
        });
    }

    HostsReport {
        root: ctx.root.to_string_lossy().into_owned(),
        total_repositories: ctx.repositories.len(),
        without_remote,
        hosts,
        warnings: ctx.warnings.clone(),
    }
}

pub async fn run_probe(
    ctx: &WorkspaceContext,
    config: &RemoteConfig,
    persist: bool,
) -> Result<ProbeReport, AppError> {
    let scheduler = HostScheduler::new(config.clone());
    let sub_cache = SubmoduleRemoteCache::new();
    let checked_at = now_iso();
    let mut set = JoinSet::new();

    for (idx, repo) in ctx.repositories.iter().cloned().enumerate() {
        let sched = scheduler.clone();
        let sc = sub_cache.clone();
        set.spawn(async move {
            let snap = probe_one(&repo, &sched, &sc).await;
            (idx, snap)
        });
    }

    let mut ordered: Vec<(usize, RepoRemoteSnapshot)> = Vec::with_capacity(ctx.repositories.len());
    while let Some(joined) = set.join_next().await {
        if let Ok(item) = joined {
            ordered.push(item);
        }
    }
    ordered.sort_by_key(|(idx, _)| *idx);
    let repositories: Vec<RepoRemoteSnapshot> = ordered.into_iter().map(|(_, s)| s).collect();

    let hosts = scheduler.host_health_snapshot();
    let new_events = if persist {
        let (_, _, events) = merge_and_save_snapshot(
            &ctx.data_dir,
            &ctx.root,
            hosts.clone(),
            repositories.clone(),
        )?;
        events
    } else {
        Vec::new()
    };

    let mut probed = 0usize;
    let mut drifted = 0usize;
    let mut upstream_gone = 0usize;
    let mut submodules_drifted = 0usize;
    let mut skipped_no_remote = 0usize;
    let mut errors = 0usize;

    for repo in &repositories {
        if repo.remote_host.is_none() {
            skipped_no_remote += 1;
        } else if let Some(ref p) = repo.probe {
            probed += 1;
            if p.drifted {
                drifted += 1;
            }
            if p.upstream_gone {
                upstream_gone += 1;
            }
            submodules_drifted += p.submodules.iter().filter(|s| s.drifted).count();
        } else if repo.error.is_some() {
            errors += 1;
        }
    }

    Ok(ProbeReport {
        root: ctx.root.to_string_lossy().into_owned(),
        checked_at,
        total: repositories.len(),
        probed,
        drifted,
        upstream_gone,
        submodules_drifted,
        skipped_no_remote,
        errors,
        hosts,
        repositories,
        new_events,
    })
}

async fn probe_one(
    repo: &DiscoveredRepo,
    scheduler: &HostScheduler,
    sub_cache: &SubmoduleRemoteCache,
) -> RepoRemoteSnapshot {
    let mut snap = base_snapshot(repo);
    let Some(host) = repo.remote_host.as_deref() else {
        return snap;
    };

    let (permit, resolved) = match scheduler.acquire(host).await {
        Ok(pair) => pair,
        Err(reason) => {
            snap.error = Some(reason);
            return snap;
        }
    };

    let timeout = Duration::from_secs(resolved.timeout_secs);
    let result = probe_repository(repo, timeout).await;
    drop(permit);

    match result {
        Ok(mut info) => {
            scheduler.record_success(host);
            info.submodules = probe_submodules_for_repo(repo, scheduler, sub_cache).await;
            snap.probe = Some(info);
        }
        Err(GitOpFailure::HostConnectivity(msg)) => {
            scheduler.record_connectivity_failure(host, &msg);
            snap.error = Some(msg);
        }
        Err(GitOpFailure::RepoError(msg)) => {
            scheduler.record_repo_error(host);
            snap.error = Some(msg);
        }
    }
    snap
}

pub async fn run_fetch(
    ctx: &WorkspaceContext,
    config: &RemoteConfig,
    drifted_only: bool,
    persist: bool,
) -> Result<FetchReport, AppError> {
    let fetched_at = now_iso();
    let mut probe_map: HashMap<String, RepoRemoteSnapshot> = HashMap::new();
    let targets: Vec<DiscoveredRepo> = if drifted_only {
        let probe = run_probe(ctx, config, persist).await?;
        let mut drifted_ids = std::collections::HashSet::new();
        for item in probe.repositories {
            if item.probe.as_ref().is_some_and(|p| p.drifted) {
                drifted_ids.insert(item.repository_id.clone());
            }
            probe_map.insert(item.repository_id.clone(), item);
        }
        ctx.repositories
            .iter()
            .filter(|r| drifted_ids.contains(&r.id))
            .cloned()
            .collect()
    } else {
        ctx.repositories.clone()
    };

    let scheduler = HostScheduler::new(config.clone());
    let mut set = JoinSet::new();

    for (idx, repo) in targets.iter().cloned().enumerate() {
        let sched = scheduler.clone();
        let existing_probe = probe_map.get(&repo.id).and_then(|s| s.probe.clone());
        set.spawn(async move {
            let mut snap = fetch_one(&repo, &sched).await;
            if let Some(p) = existing_probe {
                snap.probe = Some(p);
            }
            (idx, snap)
        });
    }

    let mut ordered: Vec<(usize, RepoRemoteSnapshot)> = Vec::with_capacity(targets.len());
    while let Some(joined) = set.join_next().await {
        if let Ok(item) = joined {
            ordered.push(item);
        }
    }
    ordered.sort_by_key(|(idx, _)| *idx);
    let repositories: Vec<RepoRemoteSnapshot> = ordered.into_iter().map(|(_, s)| s).collect();

    let hosts = scheduler.host_health_snapshot();
    if persist && !repositories.is_empty() {
        let _ = merge_and_save_snapshot(
            &ctx.data_dir,
            &ctx.root,
            hosts.clone(),
            repositories.clone(),
        )?;
    }

    let mut updated = 0usize;
    let mut up_to_date = 0usize;
    let mut skipped_locked = 0usize;
    let mut skipped_no_remote = 0usize;
    let mut skipped_unreachable = 0usize;
    let mut failed = 0usize;

    for repo in &repositories {
        match repo.fetch.as_ref().map(|f| f.status) {
            Some(FetchStatus::Updated) => updated += 1,
            Some(FetchStatus::UpToDate) => up_to_date += 1,
            Some(FetchStatus::SkippedLocked) => skipped_locked += 1,
            Some(FetchStatus::SkippedNoRemote) => skipped_no_remote += 1,
            Some(FetchStatus::SkippedUnreachable) => skipped_unreachable += 1,
            Some(FetchStatus::Failed) | None => failed += 1,
        }
    }

    Ok(FetchReport {
        root: ctx.root.to_string_lossy().into_owned(),
        fetched_at,
        drifted_only,
        total: repositories.len(),
        updated,
        up_to_date,
        skipped_locked,
        skipped_no_remote,
        skipped_unreachable,
        failed,
        hosts,
        repositories,
    })
}

async fn fetch_one(repo: &DiscoveredRepo, scheduler: &HostScheduler) -> RepoRemoteSnapshot {
    let mut snap = base_snapshot(repo);
    let Some(host) = repo.remote_host.as_deref() else {
        snap.fetch = Some(FetchInfo {
            fetched_at: now_iso(),
            status: FetchStatus::SkippedNoRemote,
            updated_refs: 0,
            pruned_refs: 0,
            message: Some("No configured remote".into()),
        });
        return snap;
    };

    let (permit, resolved) = match scheduler.acquire(host).await {
        Ok(pair) => pair,
        Err(reason) => {
            snap.fetch = Some(FetchInfo {
                fetched_at: now_iso(),
                status: FetchStatus::SkippedUnreachable,
                updated_refs: 0,
                pruned_refs: 0,
                message: Some(reason.clone()),
            });
            snap.error = Some(reason);
            return snap;
        }
    };

    // Fetch may transfer packfiles; allow at least 2x probe timeout (min 30s).
    let timeout = Duration::from_secs(resolved.timeout_secs.saturating_mul(2).max(30));
    let result = fetch_repository(repo, timeout).await;
    drop(permit);

    match result {
        Ok(info) => {
            scheduler.record_success(host);
            snap.fetch = Some(info);
        }
        Err(GitOpFailure::HostConnectivity(msg)) => {
            scheduler.record_connectivity_failure(host, &msg);
            snap.fetch = Some(FetchInfo {
                fetched_at: now_iso(),
                status: FetchStatus::Failed,
                updated_refs: 0,
                pruned_refs: 0,
                message: Some(msg.clone()),
            });
            snap.error = Some(msg);
        }
        Err(GitOpFailure::RepoError(msg)) => {
            scheduler.record_repo_error(host);
            snap.fetch = Some(FetchInfo {
                fetched_at: now_iso(),
                status: FetchStatus::Failed,
                updated_refs: 0,
                pruned_refs: 0,
                message: Some(msg.clone()),
            });
            snap.error = Some(msg);
        }
    }

    snap
}

pub async fn run_sync(
    ctx: &WorkspaceContext,
    config: &RemoteConfig,
    persist: bool,
) -> Result<SyncReport, AppError> {
    let synced_at = now_iso();
    let scheduler = HostScheduler::new(config.clone());
    let auth_resolver = AuthResolver::new(config.clone());
    let existing_snap = load_snapshot(&ctx.data_dir);

    let mut by_host: BTreeMap<String, Vec<DiscoveredRepo>> = BTreeMap::new();
    let mut non_forge: Vec<RepoRemoteSnapshot> = Vec::new();

    for repo in &ctx.repositories {
        match (
            repo.remote_host.as_deref(),
            repo.provider,
            repo.api_url.as_deref(),
            repo.project_path.as_deref(),
        ) {
            (Some(host), ForgeProvider::GitLab | ForgeProvider::GitHub, Some(_), Some(_)) => {
                by_host
                    .entry(host.to_string())
                    .or_default()
                    .push(repo.clone());
            }
            _ => {
                non_forge.push(base_snapshot(repo));
            }
        }
    }

    let mut result_map: HashMap<String, RepoRemoteSnapshot> = HashMap::new();
    for item in non_forge {
        result_map.insert(item.repository_id.clone(), item);
    }

    let mut synced = 0usize;
    let mut not_modified = 0usize;
    let mut errors = 0usize;

    for (host, host_repos) in by_host {
        let resolved = scheduler.resolved_host(&host);
        let Some(api_url) = resolved.api_url.as_deref() else {
            for r in host_repos {
                result_map.insert(r.id.clone(), base_snapshot(&r));
            }
            continue;
        };

        let auth = auth_resolver.resolve(&host).await;
        let Some(token) = auth.token else {
            let reason = format!(
                "No {} authentication available for {} ({})",
                resolved.provider.as_str(),
                host,
                auth.source_label
            );
            scheduler.record_auth_failure(&host, &reason);
            for r in host_repos {
                let mut snap = base_snapshot(&r);
                snap.error = Some(reason.clone());
                errors += 1;
                result_map.insert(r.id.clone(), snap);
            }
            continue;
        };

        let client = build_http_client(Duration::from_secs(resolved.timeout_secs))?;
        let targets: Vec<ForgeTarget> = host_repos
            .iter()
            .map(|r| {
                let previous_etag = existing_snap
                    .as_ref()
                    .and_then(|s| s.repositories.get(&r.id))
                    .and_then(|s| s.forge.as_ref())
                    .and_then(|f| f.etag.clone());
                ForgeTarget {
                    repository_id: r.id.clone(),
                    project_path: r.project_path.clone().unwrap_or_default(),
                    default_branch_hint: r.git_meta.current_branch.clone(),
                    current_branch: r.git_meta.current_branch.clone(),
                    previous_etag,
                }
            })
            .collect();

        let outcomes = match resolved.provider {
            ForgeProvider::GitLab => sync_gitlab_batch(&client, api_url, &token, &targets).await,
            ForgeProvider::GitHub => sync_github_batch(&client, api_url, &token, &targets).await,
            ForgeProvider::Git => HashMap::new(),
        };

        let mut any_success = false;
        for r in host_repos {
            let mut snap = base_snapshot(&r);
            match outcomes.get(&r.id) {
                Some(ForgeSyncOutcome::Updated(info)) => {
                    any_success = true;
                    synced += 1;
                    snap.forge = Some((**info).clone());
                }
                Some(ForgeSyncOutcome::NotModified) => {
                    any_success = true;
                    not_modified += 1;
                    if let Some(prev) = existing_snap
                        .as_ref()
                        .and_then(|s| s.repositories.get(&r.id))
                        .and_then(|s| s.forge.clone())
                    {
                        snap.forge = Some(prev);
                    }
                }
                Some(ForgeSyncOutcome::Error(err)) => {
                    errors += 1;
                    match err {
                        ForgeCallError::Auth(m) => scheduler.record_auth_failure(&host, m),
                        ForgeCallError::Connectivity(m) | ForgeCallError::RateLimit(m) => {
                            scheduler.record_connectivity_failure(&host, m)
                        }
                        ForgeCallError::Repo(_) => scheduler.record_repo_error(&host),
                    }
                    snap.error = Some(err.message().to_string());
                }
                None => {
                    errors += 1;
                    snap.error = Some("No forge response received for repository".into());
                }
            }
            result_map.insert(r.id.clone(), snap);
        }
        if any_success {
            scheduler.record_success(&host);
        }
    }

    let mut repositories = Vec::with_capacity(ctx.repositories.len());
    for repo in &ctx.repositories {
        if let Some(snap) = result_map.remove(&repo.id) {
            repositories.push(snap);
        }
    }

    let hosts = scheduler.host_health_snapshot();
    let new_events = if persist {
        let (_, _, events) = merge_and_save_snapshot(
            &ctx.data_dir,
            &ctx.root,
            hosts.clone(),
            repositories.clone(),
        )?;
        events
    } else {
        Vec::new()
    };

    let skipped_non_forge = repositories
        .iter()
        .filter(|r| r.provider == ForgeProvider::Git)
        .count();
    let open_requests_total: usize = repositories
        .iter()
        .filter_map(|r| r.forge.as_ref())
        .map(|f| f.open_requests.len())
        .sum();
    let unresolved_discussions_total: u64 = repositories
        .iter()
        .filter_map(|r| r.forge.as_ref())
        .flat_map(|f| f.open_requests.iter())
        .filter_map(|mr| mr.unresolved_discussions)
        .sum();
    let ci_failed_total = repositories
        .iter()
        .filter(|r| {
            r.forge
                .as_ref()
                .and_then(|f| f.default_branch_ci.as_ref())
                .is_some_and(|ci| ci.status == CiState::Failed)
        })
        .count();

    Ok(SyncReport {
        root: ctx.root.to_string_lossy().into_owned(),
        synced_at,
        total: repositories.len(),
        synced,
        not_modified,
        skipped_non_forge,
        open_requests_total,
        unresolved_discussions_total,
        ci_failed_total,
        errors,
        hosts,
        repositories,
        new_events,
    })
}

pub fn read_status(ctx: &WorkspaceContext, filter: &StatusFilter) -> StatusReport {
    let root_str = ctx.root.to_string_lossy().into_owned();
    let cached = load_snapshot(&ctx.data_dir).filter(|snap| {
        snap.root
            .as_deref()
            .is_some_and(|stored| paths_equal(Path::new(stored), &ctx.root))
    });

    let Some(snapshot) = cached else {
        return StatusReport {
            root: root_str,
            snapshot_present: false,
            generated_at: None,
            total: 0,
            drifted: 0,
            submodules_drifted: 0,
            open_requests_total: 0,
            unresolved_discussions_total: 0,
            current_branch_requests: 0,
            agent_branch_requests: 0,
            ci_failed_total: 0,
            hosts: BTreeMap::new(),
            repositories: Vec::new(),
        };
    };

    let mut repositories = Vec::new();
    for repo in &ctx.repositories {
        let Some(cached_entry) = snapshot.repositories.get(&repo.id) else {
            continue;
        };
        let mut entry = cached_entry.clone();
        // Refresh branch correlation against live local HEAD so branch switches are reflected
        // immediately even before the next network sync.
        if let Some(ref mut forge) = entry.forge {
            for mr in &mut forge.open_requests {
                mr.is_current_branch = repo
                    .git_meta
                    .current_branch
                    .as_deref()
                    .is_some_and(|b| b == mr.source_branch);
                mr.is_agent_branch = mr.source_branch.starts_with("agent/");
            }
        }
        if filter.only_drifted && !entry.probe.as_ref().is_some_and(|p| p.drifted) {
            continue;
        }
        if filter.only_open_mrs
            && !entry
                .forge
                .as_ref()
                .is_some_and(|f| !f.open_requests.is_empty())
        {
            continue;
        }
        if filter.only_ci_failed
            && !entry
                .forge
                .as_ref()
                .and_then(|f| f.default_branch_ci.as_ref())
                .is_some_and(|ci| ci.status == CiState::Failed)
        {
            continue;
        }
        if filter.only_unresolved
            && !entry.forge.as_ref().is_some_and(|f| {
                f.open_requests
                    .iter()
                    .any(|mr| mr.unresolved_discussions.unwrap_or(0) > 0)
            })
        {
            continue;
        }
        if filter.only_current_branch_mr
            && !entry
                .forge
                .as_ref()
                .is_some_and(|f| f.open_requests.iter().any(|mr| mr.is_current_branch))
        {
            continue;
        }
        if filter.only_submodule_drifted
            && !entry
                .probe
                .as_ref()
                .is_some_and(|p| p.submodules.iter().any(|s| s.drifted))
        {
            continue;
        }
        repositories.push(entry);
    }

    let drifted = repositories
        .iter()
        .filter(|r| r.probe.as_ref().is_some_and(|p| p.drifted))
        .count();
    let submodules_drifted: usize = repositories
        .iter()
        .filter_map(|r| r.probe.as_ref())
        .flat_map(|p| p.submodules.iter())
        .filter(|s| s.drifted)
        .count();
    let open_requests_total: usize = repositories
        .iter()
        .filter_map(|r| r.forge.as_ref())
        .map(|f| f.open_requests.len())
        .sum();
    let unresolved_discussions_total: u64 = repositories
        .iter()
        .filter_map(|r| r.forge.as_ref())
        .flat_map(|f| f.open_requests.iter())
        .filter_map(|mr| mr.unresolved_discussions)
        .sum();
    let current_branch_requests = repositories
        .iter()
        .filter(|r| {
            r.forge
                .as_ref()
                .is_some_and(|f| f.open_requests.iter().any(|mr| mr.is_current_branch))
        })
        .count();
    let agent_branch_requests = repositories
        .iter()
        .filter_map(|r| r.forge.as_ref())
        .flat_map(|f| f.open_requests.iter())
        .filter(|mr| mr.is_agent_branch)
        .count();
    let ci_failed_total = repositories
        .iter()
        .filter(|r| {
            r.forge
                .as_ref()
                .and_then(|f| f.default_branch_ci.as_ref())
                .is_some_and(|ci| ci.status == CiState::Failed)
        })
        .count();

    StatusReport {
        root: root_str,
        snapshot_present: true,
        generated_at: Some(snapshot.generated_at),
        total: repositories.len(),
        drifted,
        submodules_drifted,
        open_requests_total,
        unresolved_discussions_total,
        current_branch_requests,
        agent_branch_requests,
        ci_failed_total,
        hosts: snapshot.hosts,
        repositories,
    }
}

pub const SMART_HOT_TTL: Duration = Duration::from_secs(5 * 60);
pub const SMART_WARM_TTL: Duration = Duration::from_secs(15 * 60);
pub const SMART_COLD_TTL: Duration = Duration::from_secs(2 * 3600);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefreshPolicy {
    Fixed(Duration),
    Smart,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum RefreshTier {
    Hot,
    Warm,
    Cold,
}

impl RefreshTier {
    pub fn ttl(self) -> Duration {
        match self {
            Self::Hot => SMART_HOT_TTL,
            Self::Warm => SMART_WARM_TTL,
            Self::Cold => SMART_COLD_TTL,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TierStats {
    pub ttl_secs: u64,
    pub total: usize,
    pub probed: usize,
    pub synced: usize,
    pub skipped_fresh_probe: usize,
    pub skipped_fresh_sync: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct RefreshTierSummary {
    pub hot: TierStats,
    pub warm: TierStats,
    pub cold: TierStats,
}

impl RefreshTierSummary {
    fn new() -> Self {
        Self {
            hot: TierStats {
                ttl_secs: SMART_HOT_TTL.as_secs(),
                ..TierStats::default()
            },
            warm: TierStats {
                ttl_secs: SMART_WARM_TTL.as_secs(),
                ..TierStats::default()
            },
            cold: TierStats {
                ttl_secs: SMART_COLD_TTL.as_secs(),
                ..TierStats::default()
            },
        }
    }

    fn slot_mut(&mut self, tier: RefreshTier) -> &mut TierStats {
        match tier {
            RefreshTier::Hot => &mut self.hot,
            RefreshTier::Warm => &mut self.warm,
            RefreshTier::Cold => &mut self.cold,
        }
    }
}

/// Classifies a repository into `Hot` (5m), `Warm` (15m), or `Cold` (2h) for `refresh --smart`.
pub fn classify_refresh_tier(
    repo: &DiscoveredRepo,
    cached: Option<&RepoRemoteSnapshot>,
) -> RefreshTier {
    if repo.pinned || repo.in_any_group {
        return RefreshTier::Hot;
    }
    if repo
        .git_meta
        .current_branch
        .as_deref()
        .is_some_and(|b| b.starts_with("agent/"))
    {
        return RefreshTier::Warm;
    }
    if let Some(prev) = cached {
        if prev
            .probe
            .as_ref()
            .is_some_and(|p| p.drifted || p.upstream_gone || p.submodules.iter().any(|s| s.drifted))
        {
            return RefreshTier::Warm;
        }
        if let Some(ref forge) = prev.forge {
            if !forge.open_requests.is_empty() {
                return RefreshTier::Warm;
            }
            if forge.default_branch_ci.as_ref().is_some_and(|ci| {
                matches!(
                    ci.status,
                    CiState::Failed | CiState::Running | CiState::Pending
                )
            }) {
                return RefreshTier::Warm;
            }
        }
    }
    RefreshTier::Cold
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RefreshReport {
    pub root: String,
    pub refreshed_at: String,
    pub smart: bool,
    pub min_age_secs: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tiers: Option<RefreshTierSummary>,
    pub fetch_drifted: bool,
    pub total: usize,
    pub skipped_fresh_probe: usize,
    pub skipped_fresh_sync: usize,
    pub probe: ProbeReport,
    pub sync: SyncReport,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fetch: Option<FetchReport>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub new_events: Vec<RemoteEvent>,
}

/// Parses a human duration such as `30s`, `10m`, `1h`, or bare seconds (`600`), capped at 24h.
pub fn parse_duration_spec(raw: &str) -> Result<Duration, AppError> {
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
    } else {
        (trimmed, 1u64)
    };
    let count: u64 = num_part.parse().map_err(|_| {
        AppError::Usage(format!(
            "Invalid duration '{trimmed}' (expected e.g. 30s, 10m, 1h)"
        ))
    })?;
    let secs = count.saturating_mul(multiplier);
    if secs > 86_400 {
        return Err(AppError::Usage(
            "Duration cannot exceed 24h (86400s)".into(),
        ));
    }
    Ok(Duration::from_secs(secs))
}

fn is_timestamp_fresh(iso: Option<&str>, min_age: Duration, now: DateTime<Utc>) -> bool {
    if min_age.is_zero() {
        return false;
    }
    let Some(raw) = iso else {
        return false;
    };
    let Ok(parsed) = DateTime::parse_from_rfc3339(raw) else {
        return false;
    };
    let age = now.signed_duration_since(parsed.with_timezone(&Utc));
    match age.to_std() {
        Ok(elapsed) => elapsed < min_age,
        Err(_) => false,
    }
}

/// Combined one-shot refresh for interactive use or background schedulers (LaunchAgent / cron):
/// 1. Runs zero-write `probe` on repositories whose cached probe is older than their effective TTL;
/// 2. Runs read-only forge `sync` on repositories whose cached forge data is older than their TTL;
/// 3. Optionally runs explicit `fetch --prune` on drifted repositories when `fetch_drifted` is true.
pub async fn run_refresh(
    ctx: &WorkspaceContext,
    config: &RemoteConfig,
    policy: RefreshPolicy,
    fetch_drifted: bool,
    persist: bool,
) -> Result<RefreshReport, AppError> {
    let refreshed_at = now_iso();
    let now_utc = Utc::now();
    let root_str = ctx.root.to_string_lossy().into_owned();
    let cached = load_snapshot(&ctx.data_dir).filter(|snap| {
        snap.root
            .as_deref()
            .is_some_and(|stored| paths_equal(Path::new(stored), &ctx.root))
    });

    let smart = matches!(policy, RefreshPolicy::Smart);
    let mut tier_summary = smart.then(RefreshTierSummary::new);
    let mut probe_repos = Vec::new();
    let mut sync_repos = Vec::new();
    let mut skipped_fresh_probe = 0usize;
    let mut skipped_fresh_sync = 0usize;

    for repo in &ctx.repositories {
        let prev = cached
            .as_ref()
            .and_then(|snap| snap.repositories.get(&repo.id));

        let (effective_ttl, tier) = match policy {
            RefreshPolicy::Fixed(d) => (d, None),
            RefreshPolicy::Smart => {
                let t = classify_refresh_tier(repo, prev);
                (t.ttl(), Some(t))
            }
        };
        if let (Some(summary), Some(t)) = (tier_summary.as_mut(), tier) {
            summary.slot_mut(t).total += 1;
        }

        let has_remote = repo.remote_host.is_some();
        let probe_ts = prev
            .and_then(|r| r.probe.as_ref())
            .map(|p| p.checked_at.as_str());
        if has_remote && is_timestamp_fresh(probe_ts, effective_ttl, now_utc) {
            skipped_fresh_probe += 1;
            if let (Some(summary), Some(t)) = (tier_summary.as_mut(), tier) {
                summary.slot_mut(t).skipped_fresh_probe += 1;
            }
        } else if has_remote {
            probe_repos.push(repo.clone());
            if let (Some(summary), Some(t)) = (tier_summary.as_mut(), tier) {
                summary.slot_mut(t).probed += 1;
            }
        }

        let is_forge = matches!(repo.provider, ForgeProvider::GitLab | ForgeProvider::GitHub)
            && repo.project_path.is_some();
        let sync_ts = prev
            .and_then(|r| r.forge.as_ref())
            .map(|f| f.synced_at.as_str());
        if is_forge && is_timestamp_fresh(sync_ts, effective_ttl, now_utc) {
            skipped_fresh_sync += 1;
            if let (Some(summary), Some(t)) = (tier_summary.as_mut(), tier) {
                summary.slot_mut(t).skipped_fresh_sync += 1;
            }
        } else if is_forge {
            sync_repos.push(repo.clone());
            if let (Some(summary), Some(t)) = (tier_summary.as_mut(), tier) {
                summary.slot_mut(t).synced += 1;
            }
        }
    }

    let probe_ctx = WorkspaceContext {
        repositories: probe_repos,
        ..ctx.clone()
    };
    let probe = if probe_ctx.repositories.is_empty() {
        ProbeReport {
            root: root_str.clone(),
            checked_at: refreshed_at.clone(),
            total: 0,
            probed: 0,
            drifted: 0,
            upstream_gone: 0,
            submodules_drifted: 0,
            skipped_no_remote: 0,
            errors: 0,
            hosts: BTreeMap::new(),
            repositories: Vec::new(),
            new_events: Vec::new(),
        }
    } else {
        run_probe(&probe_ctx, config, persist).await?
    };

    let sync_ctx = WorkspaceContext {
        repositories: sync_repos,
        ..ctx.clone()
    };
    let sync = if sync_ctx.repositories.is_empty() {
        SyncReport {
            root: root_str.clone(),
            synced_at: refreshed_at.clone(),
            total: 0,
            synced: 0,
            not_modified: 0,
            skipped_non_forge: 0,
            open_requests_total: 0,
            unresolved_discussions_total: 0,
            ci_failed_total: 0,
            errors: 0,
            hosts: BTreeMap::new(),
            repositories: Vec::new(),
            new_events: Vec::new(),
        }
    } else {
        run_sync(&sync_ctx, config, persist).await?
    };

    let fetch = if fetch_drifted {
        let mut drifted_ids = std::collections::HashSet::new();
        for item in &probe.repositories {
            if item.probe.as_ref().is_some_and(|p| p.drifted) {
                drifted_ids.insert(item.repository_id.clone());
            }
        }
        if let Some(ref snap) = cached {
            for repo in &ctx.repositories {
                let freshly_probed = probe
                    .repositories
                    .iter()
                    .any(|p| p.repository_id == repo.id);
                if !freshly_probed
                    && snap
                        .repositories
                        .get(&repo.id)
                        .and_then(|r| r.probe.as_ref())
                        .is_some_and(|p| p.drifted)
                {
                    drifted_ids.insert(repo.id.clone());
                }
            }
        }
        let fetch_targets: Vec<DiscoveredRepo> = ctx
            .repositories
            .iter()
            .filter(|r| drifted_ids.contains(&r.id))
            .cloned()
            .collect();
        let fetch_ctx = WorkspaceContext {
            repositories: fetch_targets,
            ..ctx.clone()
        };
        Some(run_fetch(&fetch_ctx, config, false, persist).await?)
    } else {
        None
    };

    let min_age_secs = match policy {
        RefreshPolicy::Fixed(d) => d.as_secs(),
        RefreshPolicy::Smart => SMART_HOT_TTL.as_secs(),
    };

    let mut new_events = probe.new_events.clone();
    new_events.extend(sync.new_events.iter().cloned());

    Ok(RefreshReport {
        root: root_str,
        refreshed_at,
        smart,
        min_age_secs,
        tiers: tier_summary,
        fetch_drifted,
        total: ctx.repositories.len(),
        skipped_fresh_probe,
        skipped_fresh_sync,
        probe,
        sync,
        fetch,
        new_events,
    })
}

fn base_snapshot(repo: &DiscoveredRepo) -> RepoRemoteSnapshot {
    RepoRemoteSnapshot {
        repository_id: repo.id.clone(),
        name: repo.name.clone(),
        relative_path: repo.relative_path.clone(),
        remote_name: repo.git_meta.remote_name.clone(),
        remote_host: repo.remote_host.clone(),
        provider: repo.provider,
        project_path: repo.project_path.clone(),
        probe: None,
        fetch: None,
        forge: None,
        error: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_human_duration_specs() {
        assert_eq!(parse_duration_spec("0").unwrap(), Duration::from_secs(0));
        assert_eq!(parse_duration_spec("45s").unwrap(), Duration::from_secs(45));
        assert_eq!(
            parse_duration_spec("10m").unwrap(),
            Duration::from_secs(600)
        );
        assert_eq!(
            parse_duration_spec("2h").unwrap(),
            Duration::from_secs(7200)
        );
        assert!(parse_duration_spec("48h").is_err());
        assert!(parse_duration_spec("abc").is_err());
    }

    #[test]
    fn classifies_smart_refresh_tiers_correctly() {
        use std::path::PathBuf;

        use crate::contracts::{CiStatusInfo, ForgeInfo, OpenMergeRequest, ProbeInfo, ReviewState};
        use crate::remote_url::LocalGitMeta;

        fn dummy_repo(pinned: bool, in_any_group: bool, branch: Option<&str>) -> DiscoveredRepo {
            DiscoveredRepo {
                id: "0123456789abcdef0123".into(),
                name: "demo".into(),
                path: PathBuf::from("/tmp/demo"),
                relative_path: "demo".into(),
                pinned,
                in_any_group,
                git_meta: LocalGitMeta {
                    current_branch: branch.map(String::from),
                    ..LocalGitMeta::default()
                },
                remote_host: Some("gitlab.com".into()),
                provider: ForgeProvider::GitLab,
                api_url: Some("https://gitlab.com".into()),
                project_path: Some("org/demo".into()),
            }
        }

        // Pinned or grouped -> Hot (5m)
        assert_eq!(
            classify_refresh_tier(&dummy_repo(true, false, Some("main")), None),
            RefreshTier::Hot
        );
        assert_eq!(
            classify_refresh_tier(&dummy_repo(false, true, Some("main")), None),
            RefreshTier::Hot
        );

        // Dormant repo on main without signals -> Cold (2h)
        assert_eq!(
            classify_refresh_tier(&dummy_repo(false, false, Some("main")), None),
            RefreshTier::Cold
        );

        // Active agent/* branch -> Warm (15m)
        assert_eq!(
            classify_refresh_tier(&dummy_repo(false, false, Some("agent/feature")), None),
            RefreshTier::Warm
        );

        // Drifted cached probe -> Warm
        let drifted_snap = RepoRemoteSnapshot {
            probe: Some(ProbeInfo {
                checked_at: "2026-12-10T10:00:00Z".into(),
                default_branch: Some("main".into()),
                remote_head_sha: None,
                local_tracking_sha: None,
                current_branch: Some("main".into()),
                current_upstream: None,
                current_remote_sha: None,
                current_local_tracking_sha: None,
                upstream_gone: false,
                drifted: true,
                remote_branch_count: 1,
                latest_tag: None,
                submodules: Vec::new(),
            }),
            ..base_snapshot(&dummy_repo(false, false, Some("main")))
        };
        assert_eq!(
            classify_refresh_tier(&dummy_repo(false, false, Some("main")), Some(&drifted_snap)),
            RefreshTier::Warm
        );

        // Open MR/PR or failed CI -> Warm
        let open_mr_snap = RepoRemoteSnapshot {
            forge: Some(ForgeInfo {
                synced_at: "2026-12-10T10:00:00Z".into(),
                web_url: None,
                default_branch: Some("main".into()),
                open_requests: vec![OpenMergeRequest {
                    number: 1,
                    title: "feat".into(),
                    source_branch: "feat".into(),
                    target_branch: "main".into(),
                    author: None,
                    draft: false,
                    review_state: ReviewState::Pending,
                    has_conflicts: false,
                    ci_status: CiState::Success,
                    unresolved_discussions: Some(0),
                    is_current_branch: false,
                    is_agent_branch: false,
                    updated_at: None,
                    url: None,
                }],
                default_branch_ci: Some(CiStatusInfo {
                    status: CiState::Success,
                    sha: None,
                    updated_at: None,
                    url: None,
                    failed_jobs: Vec::new(),
                }),
                latest_remote_commits: Vec::new(),
                latest_release: None,
                etag: None,
            }),
            ..base_snapshot(&dummy_repo(false, false, Some("main")))
        };
        assert_eq!(
            classify_refresh_tier(&dummy_repo(false, false, Some("main")), Some(&open_mr_snap)),
            RefreshTier::Warm
        );
    }
}
