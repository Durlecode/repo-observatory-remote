use std::collections::HashMap;
use std::time::Duration;

use reqwest::Client;
use serde::Deserialize;
use serde_json::{json, Value};

use crate::auth::SecretToken;
use crate::cache::now_iso;
use crate::contracts::{
    CiState, CiStatusInfo, ForgeInfo, ForgeProvider, OpenMergeRequest, RemoteCommitInfo,
    RemoteReleaseInfo, ReviewState,
};
use crate::forge::{
    classify_http_status, classify_reqwest_error, percent_encode_path, short_sha, truncate_subject,
    ForgeCallError, ForgeSyncOutcome, ForgeTarget,
};

const GRAPHQL_BATCH_SIZE: usize = 3;
const MAX_RATE_LIMIT_RETRIES: usize = 2;

/// Syncs a batch of GitLab projects against a single GitLab host (cloud or self-hosted).
/// Uses GraphQL batching for MRs, pipelines, latest default-branch commit, and releases (avoiding
/// N+1 REST bursts across 30–100+ repos), with Retry-After backoff on 429 and automatic REST
/// fallback if GraphQL is unavailable on an older server.
pub async fn sync_gitlab_batch(
    client: &Client,
    api_base: &str,
    token: &SecretToken,
    targets: &[ForgeTarget],
) -> HashMap<String, ForgeSyncOutcome> {
    let mut results = HashMap::with_capacity(targets.len());
    let base = api_base.trim_end_matches('/');
    let fetch_rest_history = targets.len() == 1;

    for (chunk_idx, chunk) in targets.chunks(GRAPHQL_BATCH_SIZE).enumerate() {
        if chunk_idx > 0 {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        match fetch_gitlab_graphql_chunk_with_retry(client, base, token, chunk).await {
            Ok((mut chunk_map, pending_discussions)) => {
                if !pending_discussions.is_empty() {
                    enrich_gitlab_unresolved_discussions(
                        client,
                        base,
                        token,
                        &pending_discussions,
                        &mut chunk_map,
                    )
                    .await;
                }
                // For single-repo syncs, enrich with up to 5 commits via REST. Multi-repo batch
                // syncs rely on GraphQL `tree { lastCommit }` to avoid N+1 rate-limit bursts.
                if fetch_rest_history {
                    for target in chunk {
                        if let Some(ForgeSyncOutcome::Updated(ref mut info)) =
                            chunk_map.get_mut(&target.repository_id)
                        {
                            if let Ok(commits) =
                                fetch_gitlab_commits_rest(client, base, token, &target.project_path)
                                    .await
                            {
                                if !commits.is_empty() {
                                    info.latest_remote_commits = commits;
                                }
                            }
                        }
                    }
                }
                results.extend(chunk_map);
            }
            Err(ForgeCallError::Auth(msg)) => {
                for target in chunk {
                    results.insert(
                        target.repository_id.clone(),
                        ForgeSyncOutcome::Error(ForgeCallError::Auth(msg.clone())),
                    );
                }
                break;
            }
            Err(ForgeCallError::Connectivity(msg)) => {
                for target in chunk {
                    results.insert(
                        target.repository_id.clone(),
                        ForgeSyncOutcome::Error(ForgeCallError::Connectivity(msg.clone())),
                    );
                }
                break;
            }
            Err(ForgeCallError::RateLimit(msg)) => {
                for target in chunk {
                    results.insert(
                        target.repository_id.clone(),
                        ForgeSyncOutcome::Error(ForgeCallError::RateLimit(msg.clone())),
                    );
                }
                break;
            }
            Err(ForgeCallError::Repo(_)) => {
                // GraphQL schema mismatch or disabled GraphQL on older self-hosted GitLab:
                // gracefully fall back to REST v4 per project.
                for target in chunk {
                    let outcome = sync_gitlab_project_rest(client, base, token, target).await;
                    results.insert(target.repository_id.clone(), outcome);
                }
            }
        }
    }

    results
}

struct PendingMrDiscussion {
    repository_id: String,
    project_path: String,
    mr_number: u64,
}

type GitLabChunkResult = (HashMap<String, ForgeSyncOutcome>, Vec<PendingMrDiscussion>);

async fn fetch_gitlab_graphql_chunk_with_retry(
    client: &Client,
    api_base: &str,
    token: &SecretToken,
    chunk: &[ForgeTarget],
) -> Result<GitLabChunkResult, ForgeCallError> {
    let mut attempt = 0usize;
    loop {
        match fetch_gitlab_graphql_chunk(client, api_base, token, chunk).await {
            Ok(pair) => return Ok(pair),
            Err((ForgeCallError::RateLimit(_), retry_after))
                if attempt < MAX_RATE_LIMIT_RETRIES =>
            {
                attempt += 1;
                let wait = retry_after.unwrap_or_else(|| Duration::from_secs(2 * attempt as u64));
                tokio::time::sleep(wait.min(Duration::from_secs(10))).await;
            }
            Err((err, _)) => return Err(err),
        }
    }
}

async fn fetch_gitlab_graphql_chunk(
    client: &Client,
    api_base: &str,
    token: &SecretToken,
    chunk: &[ForgeTarget],
) -> Result<GitLabChunkResult, (ForgeCallError, Option<Duration>)> {
    let mut query = String::from("query {\n");
    for (idx, target) in chunk.iter().enumerate() {
        let escaped_path =
            serde_json::to_string(&target.project_path).unwrap_or_else(|_| "\"\"".to_string());
        query.push_str(&format!(
            r#"  p{idx}: project(fullPath: {escaped_path}) {{
    webUrl
    repository {{
      rootRef
      tree {{
        lastCommit {{
          sha
          title
          authorName
          committedDate
        }}
      }}
    }}
    mergeRequests(state: opened, first: 5) {{
      nodes {{
        iid
        title
        sourceBranch
        targetBranch
        draft
        conflicts
        approved
        detailedMergeStatus
        userDiscussionsCount
        updatedAt
        webUrl
        author {{ username }}
        headPipeline {{ status }}
      }}
    }}
    pipelines(first: 2) {{
      nodes {{
        sha
        ref
        status
        updatedAt
        path
        jobs(first: 5, statuses: [FAILED]) {{
          nodes {{ name }}
        }}
      }}
    }}
    releases(first: 1) {{
      nodes {{
        tagName
        name
        releasedAt
        links {{ selfUrl }}
      }}
    }}
  }}
"#
        ));
    }
    query.push('}');

    let url = format!("{api_base}/api/graphql");
    let resp = client
        .post(&url)
        .bearer_auth(token.expose())
        .json(&json!({ "query": query }))
        .send()
        .await
        .map_err(|e| (classify_reqwest_error(&e, ForgeProvider::GitLab), None))?;

    if !resp.status().is_success() {
        let retry_after = resp
            .headers()
            .get("retry-after")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<u64>().ok())
            .map(Duration::from_secs);
        return Err((
            classify_http_status(resp.status(), ForgeProvider::GitLab),
            retry_after,
        ));
    }

    let body: Value = resp.json().await.map_err(|_| {
        (
            ForgeCallError::Repo("Invalid JSON from GitLab GraphQL".into()),
            None,
        )
    })?;

    let data = body.get("data").and_then(Value::as_object);
    if data.is_none() {
        return Err((
            ForgeCallError::Repo("GitLab GraphQL returned no data object".into()),
            None,
        ));
    }
    let data = data.expect("checked above");
    let now = now_iso();
    let mut out = HashMap::with_capacity(chunk.len());
    let mut pending_discussions = Vec::new();

    for (idx, target) in chunk.iter().enumerate() {
        let alias = format!("p{idx}");
        let Some(proj_val) = data.get(&alias) else {
            out.insert(
                target.repository_id.clone(),
                ForgeSyncOutcome::Error(ForgeCallError::Repo(
                    "Missing GraphQL project alias".into(),
                )),
            );
            continue;
        };
        if proj_val.is_null() {
            out.insert(
                target.repository_id.clone(),
                ForgeSyncOutcome::Error(ForgeCallError::Repo(
                    "GitLab project not found or inaccessible".into(),
                )),
            );
            continue;
        }
        let Ok(proj) = serde_json::from_value::<GlGqlProject>(proj_val.clone()) else {
            out.insert(
                target.repository_id.clone(),
                ForgeSyncOutcome::Error(ForgeCallError::Repo(
                    "Unexpected GitLab GraphQL project payload".into(),
                )),
            );
            continue;
        };

        let default_branch = proj
            .repository
            .as_ref()
            .and_then(|r| r.root_ref.clone())
            .or_else(|| target.default_branch_hint.clone());

        let open_requests = proj
            .merge_requests
            .map(|c| {
                c.nodes
                    .into_iter()
                    .map(|mr| {
                        let number = mr.iid.parse::<u64>().unwrap_or(0);
                        let is_current_branch = target
                            .current_branch
                            .as_deref()
                            .is_some_and(|b| b == mr.source_branch);
                        let is_agent_branch = mr.source_branch.starts_with("agent/");
                        let unresolved_discussions = match mr.user_discussions_count {
                            Some(0) => Some(0),
                            Some(_) => {
                                if number > 0 {
                                    pending_discussions.push(PendingMrDiscussion {
                                        repository_id: target.repository_id.clone(),
                                        project_path: target.project_path.clone(),
                                        mr_number: number,
                                    });
                                }
                                None
                            }
                            None => {
                                if mr.detailed_merge_status.as_deref().is_some_and(|s| {
                                    s.eq_ignore_ascii_case("discussions_not_resolved")
                                }) && number > 0
                                {
                                    pending_discussions.push(PendingMrDiscussion {
                                        repository_id: target.repository_id.clone(),
                                        project_path: target.project_path.clone(),
                                        mr_number: number,
                                    });
                                }
                                None
                            }
                        };
                        OpenMergeRequest {
                            number,
                            title: truncate_subject(&mr.title),
                            source_branch: mr.source_branch,
                            target_branch: mr.target_branch,
                            author: mr.author.map(|a| a.username),
                            draft: mr.draft,
                            review_state: map_gitlab_review(
                                mr.approved,
                                mr.detailed_merge_status.as_deref(),
                            ),
                            has_conflicts: mr.conflicts,
                            ci_status: mr
                                .head_pipeline
                                .as_ref()
                                .map(|p| map_gitlab_ci(&p.status))
                                .unwrap_or(CiState::None),
                            unresolved_discussions,
                            is_current_branch,
                            is_agent_branch,
                            updated_at: mr.updated_at,
                            url: mr.web_url,
                        }
                    })
                    .collect()
            })
            .unwrap_or_default();

        let default_branch_ci = proj.pipelines.and_then(|c| {
            let chosen = default_branch
                .as_deref()
                .and_then(|db| c.nodes.iter().find(|p| p.git_ref.as_deref() == Some(db)))
                .or_else(|| c.nodes.first())?;
            let failed_jobs = chosen
                .jobs
                .as_ref()
                .map(|j| j.nodes.iter().map(|n| n.name.clone()).collect())
                .unwrap_or_default();
            let pipeline_url = chosen.path.as_deref().map(|p| {
                if p.starts_with("http://") || p.starts_with("https://") {
                    p.to_string()
                } else {
                    format!("{api_base}{p}")
                }
            });
            Some(CiStatusInfo {
                status: map_gitlab_ci(&chosen.status),
                sha: chosen.sha.clone(),
                updated_at: chosen.updated_at.clone(),
                url: pipeline_url,
                failed_jobs,
            })
        });

        let latest_release = proj.releases.and_then(|r| {
            let rel = r.nodes.into_iter().next()?;
            Some(RemoteReleaseInfo {
                tag: rel.tag_name,
                name: rel.name,
                published_at: rel.released_at,
                url: rel.links.and_then(|l| l.self_url),
            })
        });

        let latest_remote_commits: Vec<RemoteCommitInfo> = proj
            .repository
            .as_ref()
            .and_then(|r| r.tree.as_ref())
            .and_then(|t| t.last_commit.as_ref())
            .map(|c| {
                vec![RemoteCommitInfo {
                    short_sha: short_sha(&c.sha),
                    sha: c.sha.clone(),
                    subject: truncate_subject(&c.title),
                    author: c.author_name.clone(),
                    committed_at: c.committed_date.clone(),
                }]
            })
            .unwrap_or_default();

        out.insert(
            target.repository_id.clone(),
            ForgeSyncOutcome::Updated(Box::new(ForgeInfo {
                synced_at: now.clone(),
                web_url: proj.web_url,
                default_branch,
                open_requests,
                default_branch_ci,
                latest_remote_commits,
                latest_release,
                etag: None,
            })),
        );
    }

    Ok((out, pending_discussions))
}

/// Fetches exact unresolved resolvable-discussion counts ONLY for open MRs that actually have
/// discussions (`userDiscussionsCount > 0`), keeping the main 3-repo batch query well below
/// GitLab.com's GraphQL complexity cap.
async fn enrich_gitlab_unresolved_discussions(
    client: &Client,
    api_base: &str,
    token: &SecretToken,
    pending: &[PendingMrDiscussion],
    outcomes: &mut HashMap<String, ForgeSyncOutcome>,
) {
    let url = format!("{api_base}/api/graphql");
    for batch in pending.chunks(5) {
        let mut query = String::from("query {\n");
        for (idx, item) in batch.iter().enumerate() {
            let path_q =
                serde_json::to_string(&item.project_path).unwrap_or_else(|_| "\"\"".into());
            let iid_q = serde_json::to_string(&item.mr_number.to_string())
                .unwrap_or_else(|_| "\"\"".into());
            query.push_str(&format!(
                r#"  m{idx}: project(fullPath: {path_q}) {{
    mergeRequest(iid: {iid_q}) {{
      discussions(first: 50) {{
        nodes {{
          resolvable
          resolved
        }}
      }}
    }}
  }}
"#
            ));
        }
        query.push('}');

        let Ok(resp) = client
            .post(&url)
            .bearer_auth(token.expose())
            .json(&json!({ "query": query }))
            .send()
            .await
        else {
            continue;
        };
        if !resp.status().is_success() {
            continue;
        }
        let Ok(body) = resp.json::<Value>().await else {
            continue;
        };
        let Some(data) = body.get("data").and_then(Value::as_object) else {
            continue;
        };

        for (idx, item) in batch.iter().enumerate() {
            let alias = format!("m{idx}");
            let Some(nodes) = data
                .get(&alias)
                .and_then(|p| p.get("mergeRequest"))
                .and_then(|m| m.get("discussions"))
                .and_then(|d| d.get("nodes"))
                .and_then(Value::as_array)
            else {
                continue;
            };
            let unresolved = nodes
                .iter()
                .filter(|d| {
                    d.get("resolvable")
                        .and_then(Value::as_bool)
                        .unwrap_or(false)
                        && !d.get("resolved").and_then(Value::as_bool).unwrap_or(false)
                })
                .count() as u64;
            if let Some(ForgeSyncOutcome::Updated(ref mut info)) =
                outcomes.get_mut(&item.repository_id)
            {
                if let Some(mr) = info
                    .open_requests
                    .iter_mut()
                    .find(|m| m.number == item.mr_number)
                {
                    mr.unresolved_discussions = Some(unresolved);
                }
            }
        }
    }
}

async fn fetch_gitlab_commits_rest(
    client: &Client,
    api_base: &str,
    token: &SecretToken,
    project_path: &str,
) -> Result<Vec<RemoteCommitInfo>, ForgeCallError> {
    let encoded = percent_encode_path(project_path);
    let url = format!("{api_base}/api/v4/projects/{encoded}/repository/commits?per_page=5");
    let resp = client
        .get(&url)
        .bearer_auth(token.expose())
        .send()
        .await
        .map_err(|e| classify_reqwest_error(&e, ForgeProvider::GitLab))?;
    if !resp.status().is_success() {
        return Err(classify_http_status(resp.status(), ForgeProvider::GitLab));
    }
    let commits: Vec<GlRestCommit> = resp
        .json()
        .await
        .map_err(|_| ForgeCallError::Repo("Invalid GitLab commits JSON".into()))?;
    Ok(commits
        .into_iter()
        .map(|c| RemoteCommitInfo {
            short_sha: c.short_id.unwrap_or_else(|| short_sha(&c.id)),
            sha: c.id,
            subject: truncate_subject(&c.title),
            author: c.author_name,
            committed_at: c.committed_date,
        })
        .collect())
}

async fn sync_gitlab_project_rest(
    client: &Client,
    api_base: &str,
    token: &SecretToken,
    target: &ForgeTarget,
) -> ForgeSyncOutcome {
    let encoded = percent_encode_path(&target.project_path);
    let proj_url = format!("{api_base}/api/v4/projects/{encoded}");
    let mut req = client.get(&proj_url).bearer_auth(token.expose());
    if let Some(etag) = target.previous_etag.as_deref() {
        req = req.header("If-None-Match", etag);
    }
    let resp = match req.send().await {
        Ok(r) => r,
        Err(e) => {
            return ForgeSyncOutcome::Error(classify_reqwest_error(&e, ForgeProvider::GitLab))
        }
    };
    if resp.status() == reqwest::StatusCode::NOT_MODIFIED {
        return ForgeSyncOutcome::NotModified;
    }
    if !resp.status().is_success() {
        return ForgeSyncOutcome::Error(classify_http_status(resp.status(), ForgeProvider::GitLab));
    }
    let etag = resp
        .headers()
        .get("etag")
        .and_then(|v| v.to_str().ok())
        .map(ToString::to_string);
    let project: GlRestProject = match resp.json().await {
        Ok(p) => p,
        Err(_) => {
            return ForgeSyncOutcome::Error(ForgeCallError::Repo(
                "Invalid GitLab project JSON".into(),
            ))
        }
    };

    let mrs_url =
        format!("{api_base}/api/v4/projects/{encoded}/merge_requests?state=opened&per_page=10");
    let open_requests = match client
        .get(&mrs_url)
        .bearer_auth(token.expose())
        .send()
        .await
    {
        Ok(r) if r.status().is_success() => r
            .json::<Vec<GlRestMr>>()
            .await
            .unwrap_or_default()
            .into_iter()
            .map(|mr| {
                let is_current_branch = target
                    .current_branch
                    .as_deref()
                    .is_some_and(|b| b == mr.source_branch);
                let is_agent_branch = mr.source_branch.starts_with("agent/");
                let unresolved_discussions = if mr.blocking_discussions_resolved == Some(true)
                    || mr.user_notes_count == Some(0)
                {
                    Some(0)
                } else {
                    None
                };
                OpenMergeRequest {
                    number: mr.iid,
                    title: truncate_subject(&mr.title),
                    source_branch: mr.source_branch,
                    target_branch: mr.target_branch,
                    author: mr.author.map(|a| a.username),
                    draft: mr.draft.unwrap_or(false),
                    review_state: ReviewState::Unknown,
                    has_conflicts: mr.has_conflicts.unwrap_or(false),
                    ci_status: CiState::Unknown,
                    unresolved_discussions,
                    is_current_branch,
                    is_agent_branch,
                    updated_at: mr.updated_at,
                    url: mr.web_url,
                }
            })
            .collect(),
        _ => Vec::new(),
    };

    let pipelines_url = format!("{api_base}/api/v4/projects/{encoded}/pipelines?per_page=5");
    let default_branch_ci = match client
        .get(&pipelines_url)
        .bearer_auth(token.expose())
        .send()
        .await
    {
        Ok(r) if r.status().is_success() => r
            .json::<Vec<GlRestPipeline>>()
            .await
            .unwrap_or_default()
            .into_iter()
            .find(|p| {
                project.default_branch.as_deref().is_none()
                    || p.git_ref.as_deref() == project.default_branch.as_deref()
            })
            .map(|p| CiStatusInfo {
                status: map_gitlab_ci(&p.status),
                sha: p.sha,
                updated_at: p.updated_at,
                url: p.web_url,
                failed_jobs: Vec::new(),
            }),
        _ => None,
    };

    let latest_remote_commits =
        fetch_gitlab_commits_rest(client, api_base, token, &target.project_path)
            .await
            .unwrap_or_default();

    ForgeSyncOutcome::Updated(Box::new(ForgeInfo {
        synced_at: now_iso(),
        web_url: project.web_url,
        default_branch: project.default_branch,
        open_requests,
        default_branch_ci,
        latest_remote_commits,
        latest_release: None,
        etag,
    }))
}

fn map_gitlab_ci(raw: &str) -> CiState {
    match raw.to_ascii_lowercase().as_str() {
        "success" => CiState::Success,
        "failed" => CiState::Failed,
        "running" => CiState::Running,
        "pending" | "created" | "waiting_for_resource" | "preparing" | "manual" | "scheduled" => {
            CiState::Pending
        }
        "canceled" | "skipped" => CiState::Canceled,
        _ => CiState::Unknown,
    }
}

fn map_gitlab_review(approved: bool, detailed_status: Option<&str>) -> ReviewState {
    if approved {
        return ReviewState::Approved;
    }
    match detailed_status.unwrap_or("").to_ascii_lowercase().as_str() {
        "requested_changes" => ReviewState::ChangesRequested,
        "not_approved" | "discussions_not_resolved" | "mergeable" => ReviewState::Pending,
        _ => ReviewState::Unknown,
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GlGqlProject {
    web_url: Option<String>,
    repository: Option<GlGqlRepo>,
    merge_requests: Option<GlGqlNodes<GlGqlMr>>,
    pipelines: Option<GlGqlNodes<GlGqlPipeline>>,
    releases: Option<GlGqlNodes<GlGqlRelease>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GlGqlRepo {
    root_ref: Option<String>,
    tree: Option<GlGqlTree>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GlGqlTree {
    last_commit: Option<GlGqlCommit>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GlGqlCommit {
    sha: String,
    title: String,
    author_name: Option<String>,
    committed_date: Option<String>,
}

#[derive(Deserialize)]
struct GlGqlNodes<T> {
    #[serde(default = "Vec::new")]
    nodes: Vec<T>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GlGqlMr {
    iid: String,
    title: String,
    source_branch: String,
    target_branch: String,
    #[serde(default)]
    draft: bool,
    #[serde(default)]
    conflicts: bool,
    #[serde(default)]
    approved: bool,
    detailed_merge_status: Option<String>,
    user_discussions_count: Option<u64>,
    updated_at: Option<String>,
    web_url: Option<String>,
    author: Option<GlAuthor>,
    head_pipeline: Option<GlGqlHeadPipeline>,
}

#[derive(Deserialize)]
struct GlAuthor {
    username: String,
}

#[derive(Deserialize)]
struct GlGqlHeadPipeline {
    status: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GlGqlPipeline {
    sha: Option<String>,
    #[serde(rename = "ref")]
    git_ref: Option<String>,
    status: String,
    updated_at: Option<String>,
    path: Option<String>,
    jobs: Option<GlGqlNodes<GlGqlJob>>,
}

#[derive(Deserialize)]
struct GlGqlJob {
    name: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GlGqlRelease {
    tag_name: String,
    name: Option<String>,
    released_at: Option<String>,
    links: Option<GlGqlReleaseLinks>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GlGqlReleaseLinks {
    self_url: Option<String>,
}

#[derive(Deserialize)]
struct GlRestProject {
    web_url: Option<String>,
    default_branch: Option<String>,
}

#[derive(Deserialize)]
struct GlRestMr {
    iid: u64,
    title: String,
    source_branch: String,
    target_branch: String,
    draft: Option<bool>,
    has_conflicts: Option<bool>,
    blocking_discussions_resolved: Option<bool>,
    user_notes_count: Option<u64>,
    updated_at: Option<String>,
    web_url: Option<String>,
    author: Option<GlAuthor>,
}

#[derive(Deserialize)]
struct GlRestPipeline {
    sha: Option<String>,
    #[serde(rename = "ref")]
    git_ref: Option<String>,
    status: String,
    updated_at: Option<String>,
    web_url: Option<String>,
}

#[derive(Deserialize)]
struct GlRestCommit {
    id: String,
    short_id: Option<String>,
    title: String,
    author_name: Option<String>,
    committed_date: Option<String>,
}
