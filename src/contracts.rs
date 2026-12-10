use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

pub const SCHEMA_VERSION: u32 = 1;
pub const APP_IDENTIFIER: &str = "dev.durlecode.repo-observatory";

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", default)]
pub struct ObservatorySettings {
    pub root: Option<String>,
    pub excluded_folders: Vec<String>,
    pub pinned_repos: Vec<String>,
    pub repo_groups: Vec<RepoGroup>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct RepoGroup {
    pub id: String,
    pub name: String,
    pub root: String,
    #[serde(default)]
    pub repos: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

#[derive(
    Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord, Hash,
)]
#[serde(rename_all = "lowercase")]
pub enum ForgeProvider {
    GitLab,
    GitHub,
    #[default]
    Git,
}

impl ForgeProvider {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::GitLab => "gitlab",
            Self::GitHub => "github",
            Self::Git => "git",
        }
    }
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum AuthSource {
    #[default]
    Auto,
    Glab,
    Gh,
    Env,
    None,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", default)]
pub struct HostAuthConfig {
    pub source: AuthSource,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub env_var: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", default)]
pub struct HostConfig {
    pub provider: Option<ForgeProvider>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub api_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auth: Option<HostAuthConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_concurrency: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout_secs: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", default)]
pub struct RemoteConfig {
    pub schema_version: u32,
    pub default_max_concurrency: usize,
    pub default_timeout_secs: u64,
    pub circuit_breaker_threshold: u32,
    pub hosts: BTreeMap<String, HostConfig>,
}

impl Default for RemoteConfig {
    fn default() -> Self {
        Self {
            schema_version: SCHEMA_VERSION,
            default_max_concurrency: 6,
            default_timeout_secs: 15,
            circuit_breaker_threshold: 3,
            hosts: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum HostStatus {
    Ok,
    Degraded,
    Unreachable,
    AuthMissing,
    Skipped,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct HostHealth {
    pub provider: ForgeProvider,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub api_url: Option<String>,
    pub status: HostStatus,
    pub checked_at: String,
    pub consecutive_failures: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct RemoteSnapshot {
    pub schema_version: u32,
    pub generated_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub root: Option<String>,
    #[serde(default)]
    pub hosts: BTreeMap<String, HostHealth>,
    #[serde(default)]
    pub repositories: BTreeMap<String, RepoRemoteSnapshot>,
}

impl RemoteSnapshot {
    pub fn empty(root: Option<String>, generated_at: String) -> Self {
        Self {
            schema_version: SCHEMA_VERSION,
            generated_at,
            root,
            hosts: BTreeMap::new(),
            repositories: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct RepoRemoteSnapshot {
    pub repository_id: String,
    pub name: String,
    pub relative_path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub remote_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub remote_host: Option<String>,
    pub provider: ForgeProvider,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project_path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub probe: Option<ProbeInfo>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fetch: Option<FetchInfo>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub forge: Option<ForgeInfo>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SubmoduleProbeInfo {
    pub name: String,
    pub path: String,
    pub url: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub remote_host: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_branch: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pinned_sha: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub local_head_sha: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub remote_sha: Option<String>,
    pub drifted: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub local_mismatch: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ProbeInfo {
    pub checked_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default_branch: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub remote_head_sha: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub local_tracking_sha: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub current_branch: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub current_upstream: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub current_remote_sha: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub current_local_tracking_sha: Option<String>,
    pub upstream_gone: bool,
    pub drifted: bool,
    pub remote_branch_count: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub latest_tag: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub submodules: Vec<SubmoduleProbeInfo>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum FetchStatus {
    Updated,
    UpToDate,
    SkippedLocked,
    SkippedNoRemote,
    SkippedUnreachable,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct FetchInfo {
    pub fetched_at: String,
    pub status: FetchStatus,
    pub updated_refs: usize,
    pub pruned_refs: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum CiState {
    Success,
    Failed,
    Running,
    Pending,
    Canceled,
    None,
    #[default]
    Unknown,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum ReviewState {
    Approved,
    ChangesRequested,
    Pending,
    #[default]
    Unknown,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct OpenMergeRequest {
    pub number: u64,
    pub title: String,
    pub source_branch: String,
    pub target_branch: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub author: Option<String>,
    pub draft: bool,
    pub review_state: ReviewState,
    pub has_conflicts: bool,
    pub ci_status: CiState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unresolved_discussions: Option<u64>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub is_current_branch: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub is_agent_branch: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct CiStatusInfo {
    pub status: CiState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sha: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub failed_jobs: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct RemoteCommitInfo {
    pub sha: String,
    pub short_sha: String,
    pub subject: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub author: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub committed_at: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct RemoteReleaseInfo {
    pub tag: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub published_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ForgeInfo {
    pub synced_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub web_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default_branch: Option<String>,
    #[serde(default)]
    pub open_requests: Vec<OpenMergeRequest>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default_branch_ci: Option<CiStatusInfo>,
    #[serde(default)]
    pub latest_remote_commits: Vec<RemoteCommitInfo>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub latest_release: Option<RemoteReleaseInfo>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub etag: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct HostSummary {
    pub host: String,
    pub provider: ForgeProvider,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub api_url: Option<String>,
    pub repo_count: usize,
    pub auth_available: bool,
    pub auth_source: String,
    pub max_concurrency: usize,
    #[serde(default)]
    pub configured: bool,
}
