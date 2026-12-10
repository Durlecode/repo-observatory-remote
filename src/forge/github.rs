use std::collections::HashMap;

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
    classify_http_status, classify_reqwest_error, short_sha, truncate_subject, ForgeCallError,
    ForgeSyncOutcome, ForgeTarget,
};

const GRAPHQL_BATCH_SIZE: usize = 10;

/// Syncs a batch of GitHub repositories in minimal GraphQL round-trips (up to 10 repos per
/// query), fetching open PRs, review decisions, mergeability, default-branch CI + failed checks,
/// last 5 remote commits, and latest release.
pub async fn sync_github_batch(
    client: &Client,
    api_base: &str,
    token: &SecretToken,
    targets: &[ForgeTarget],
) -> HashMap<String, ForgeSyncOutcome> {
    let mut results = HashMap::with_capacity(targets.len());
    let base = api_base.trim_end_matches('/');

    for chunk in targets.chunks(GRAPHQL_BATCH_SIZE) {
        match fetch_github_graphql_chunk(client, base, token, chunk).await {
            Ok(chunk_map) => results.extend(chunk_map),
            Err(err) => {
                for target in chunk {
                    results.insert(
                        target.repository_id.clone(),
                        ForgeSyncOutcome::Error(err.clone()),
                    );
                }
                if matches!(
                    err,
                    ForgeCallError::Auth(_)
                        | ForgeCallError::Connectivity(_)
                        | ForgeCallError::RateLimit(_)
                ) {
                    break;
                }
            }
        }
    }

    results
}

async fn fetch_github_graphql_chunk(
    client: &Client,
    api_base: &str,
    token: &SecretToken,
    chunk: &[ForgeTarget],
) -> Result<HashMap<String, ForgeSyncOutcome>, ForgeCallError> {
    let mut query = String::from("query {\n");
    let mut valid_aliases: Vec<(usize, &ForgeTarget)> = Vec::new();
    let mut out = HashMap::with_capacity(chunk.len());

    for (idx, target) in chunk.iter().enumerate() {
        let Some((owner, name)) = target.project_path.split_once('/') else {
            out.insert(
                target.repository_id.clone(),
                ForgeSyncOutcome::Error(ForgeCallError::Repo(
                    "Invalid GitHub owner/repo path".into(),
                )),
            );
            continue;
        };
        if name.contains('/') {
            out.insert(
                target.repository_id.clone(),
                ForgeSyncOutcome::Error(ForgeCallError::Repo(
                    "Invalid GitHub owner/repo path".into(),
                )),
            );
            continue;
        }
        let owner_q = serde_json::to_string(owner).unwrap_or_else(|_| "\"\"".into());
        let name_q = serde_json::to_string(name).unwrap_or_else(|_| "\"\"".into());
        valid_aliases.push((idx, target));
        query.push_str(&format!(
            r#"  r{idx}: repository(owner: {owner_q}, name: {name_q}) {{
    url
    defaultBranchRef {{
      name
      target {{
        ... on Commit {{
          oid
          history(first: 5) {{
            nodes {{
              oid
              messageHeadline
              committedDate
              author {{
                name
                user {{ login }}
              }}
            }}
          }}
          statusCheckRollup {{
            state
            contexts(first: 20) {{
              nodes {{
                __typename
                ... on CheckRun {{ name conclusion status }}
                ... on StatusContext {{ context state }}
              }}
            }}
          }}
        }}
      }}
    }}
    pullRequests(states: OPEN, first: 10, orderBy: {{ field: UPDATED_AT, direction: DESC }}) {{
      nodes {{
        number
        title
        headRefName
        baseRefName
        isDraft
        reviewDecision
        mergeable
        updatedAt
        url
        author {{ login }}
        reviewThreads(first: 25) {{
          nodes {{
            isResolved
          }}
        }}
        commits(last: 1) {{
          nodes {{
            commit {{
              statusCheckRollup {{ state }}
            }}
          }}
        }}
      }}
    }}
    latestRelease {{
      tagName
      name
      publishedAt
      url
    }}
  }}
"#
        ));
    }
    query.push('}');

    if valid_aliases.is_empty() {
        return Ok(out);
    }

    let url = format!("{api_base}/graphql");
    let resp = client
        .post(&url)
        .bearer_auth(token.expose())
        .header("Accept", "application/vnd.github+json")
        .header("X-GitHub-Api-Version", "2022-11-28")
        .json(&json!({ "query": query }))
        .send()
        .await
        .map_err(|e| classify_reqwest_error(&e, ForgeProvider::GitHub))?;

    if !resp.status().is_success() {
        return Err(classify_http_status(resp.status(), ForgeProvider::GitHub));
    }

    let body: Value = resp
        .json()
        .await
        .map_err(|_| ForgeCallError::Repo("Invalid JSON from GitHub GraphQL".into()))?;

    let Some(data) = body.get("data").and_then(Value::as_object) else {
        return Err(ForgeCallError::Repo(
            "GitHub GraphQL returned no data object".into(),
        ));
    };

    let now = now_iso();
    for (idx, target) in valid_aliases {
        let alias = format!("r{idx}");
        let Some(repo_val) = data.get(&alias) else {
            out.insert(
                target.repository_id.clone(),
                ForgeSyncOutcome::Error(ForgeCallError::Repo(
                    "Missing GitHub GraphQL alias".into(),
                )),
            );
            continue;
        };
        if repo_val.is_null() {
            out.insert(
                target.repository_id.clone(),
                ForgeSyncOutcome::Error(ForgeCallError::Repo(
                    "GitHub repository not found or inaccessible".into(),
                )),
            );
            continue;
        }
        let Ok(repo) = serde_json::from_value::<GhRepo>(repo_val.clone()) else {
            out.insert(
                target.repository_id.clone(),
                ForgeSyncOutcome::Error(ForgeCallError::Repo(
                    "Unexpected GitHub GraphQL payload".into(),
                )),
            );
            continue;
        };

        let default_branch = repo
            .default_branch_ref
            .as_ref()
            .map(|b| b.name.clone())
            .or_else(|| target.default_branch_hint.clone());

        let (default_branch_ci, latest_remote_commits) =
            match repo.default_branch_ref.and_then(|b| b.target) {
                Some(commit) => {
                    let ci = commit.status_check_rollup.map(|rollup| {
                        let failed_jobs = rollup
                            .contexts
                            .map(|c| {
                                c.nodes
                                    .into_iter()
                                    .filter_map(|node| node.failed_name())
                                    .collect()
                            })
                            .unwrap_or_default();
                        CiStatusInfo {
                            status: map_github_ci(&rollup.state),
                            sha: commit.oid.clone(),
                            updated_at: None,
                            url: None,
                            failed_jobs,
                        }
                    });
                    let commits = commit
                        .history
                        .map(|h| {
                            h.nodes
                                .into_iter()
                                .map(|c| {
                                    let author = c.author.as_ref().and_then(|a| {
                                        a.user
                                            .as_ref()
                                            .map(|u| u.login.clone())
                                            .or_else(|| a.name.clone())
                                    });
                                    RemoteCommitInfo {
                                        short_sha: short_sha(&c.oid),
                                        sha: c.oid,
                                        subject: truncate_subject(&c.message_headline),
                                        author,
                                        committed_at: c.committed_date,
                                    }
                                })
                                .collect()
                        })
                        .unwrap_or_default();
                    (ci, commits)
                }
                None => (None, Vec::new()),
            };

        let open_requests = repo
            .pull_requests
            .map(|prs| {
                prs.nodes
                    .into_iter()
                    .map(|pr| {
                        let ci_status = pr
                            .commits
                            .and_then(|c| c.nodes.into_iter().next())
                            .and_then(|n| n.commit.status_check_rollup)
                            .map(|r| map_github_ci(&r.state))
                            .unwrap_or(CiState::None);
                        let unresolved_discussions = pr.review_threads.map(|rt| {
                            rt.nodes.into_iter().filter(|t| !t.is_resolved).count() as u64
                        });
                        let is_current_branch = target
                            .current_branch
                            .as_deref()
                            .is_some_and(|b| b == pr.head_ref_name);
                        let is_agent_branch = pr.head_ref_name.starts_with("agent/");
                        OpenMergeRequest {
                            number: pr.number,
                            title: truncate_subject(&pr.title),
                            source_branch: pr.head_ref_name,
                            target_branch: pr.base_ref_name,
                            author: pr.author.map(|a| a.login),
                            draft: pr.is_draft,
                            review_state: map_github_review(pr.review_decision.as_deref()),
                            has_conflicts: pr.mergeable.as_deref() == Some("CONFLICTING"),
                            ci_status,
                            unresolved_discussions,
                            is_current_branch,
                            is_agent_branch,
                            updated_at: pr.updated_at,
                            url: pr.url,
                        }
                    })
                    .collect()
            })
            .unwrap_or_default();

        let latest_release = repo.latest_release.map(|rel| RemoteReleaseInfo {
            tag: rel.tag_name,
            name: rel.name,
            published_at: rel.published_at,
            url: rel.url,
        });

        out.insert(
            target.repository_id.clone(),
            ForgeSyncOutcome::Updated(Box::new(ForgeInfo {
                synced_at: now.clone(),
                web_url: repo.url,
                default_branch,
                open_requests,
                default_branch_ci,
                latest_remote_commits,
                latest_release,
                etag: None,
            })),
        );
    }

    Ok(out)
}

fn map_github_ci(raw: &str) -> CiState {
    match raw.to_ascii_uppercase().as_str() {
        "SUCCESS" => CiState::Success,
        "FAILURE" | "ERROR" => CiState::Failed,
        "PENDING" | "EXPECTED" => CiState::Pending,
        _ => CiState::Unknown,
    }
}

fn map_github_review(raw: Option<&str>) -> ReviewState {
    match raw.unwrap_or("").to_ascii_uppercase().as_str() {
        "APPROVED" => ReviewState::Approved,
        "CHANGES_REQUESTED" => ReviewState::ChangesRequested,
        "REVIEW_REQUIRED" => ReviewState::Pending,
        _ => ReviewState::Unknown,
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GhRepo {
    url: Option<String>,
    default_branch_ref: Option<GhBranchRef>,
    pull_requests: Option<GhNodes<GhPr>>,
    latest_release: Option<GhRelease>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GhBranchRef {
    name: String,
    target: Option<GhCommitTarget>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GhCommitTarget {
    oid: Option<String>,
    history: Option<GhNodes<GhCommitNode>>,
    status_check_rollup: Option<GhRollup>,
}

#[derive(Deserialize)]
struct GhNodes<T> {
    #[serde(default = "Vec::new")]
    nodes: Vec<T>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GhCommitNode {
    oid: String,
    message_headline: String,
    committed_date: Option<String>,
    author: Option<GhCommitAuthor>,
}

#[derive(Deserialize)]
struct GhCommitAuthor {
    name: Option<String>,
    user: Option<GhLogin>,
}

#[derive(Deserialize)]
struct GhLogin {
    login: String,
}

#[derive(Deserialize)]
struct GhRollup {
    state: String,
    contexts: Option<GhNodes<GhCheckContext>>,
}

#[derive(Deserialize)]
struct GhCheckContext {
    #[serde(rename = "__typename")]
    kind: Option<String>,
    name: Option<String>,
    conclusion: Option<String>,
    context: Option<String>,
    state: Option<String>,
}

impl GhCheckContext {
    fn failed_name(&self) -> Option<String> {
        match self.kind.as_deref() {
            Some("CheckRun") => {
                let bad = matches!(
                    self.conclusion.as_deref(),
                    Some("FAILURE" | "TIMED_OUT" | "ACTION_REQUIRED" | "STARTUP_FAILURE")
                );
                bad.then(|| self.name.clone()).flatten()
            }
            Some("StatusContext") => {
                let bad = matches!(self.state.as_deref(), Some("FAILURE" | "ERROR"));
                bad.then(|| self.context.clone()).flatten()
            }
            _ => None,
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GhPr {
    number: u64,
    title: String,
    head_ref_name: String,
    base_ref_name: String,
    #[serde(default)]
    is_draft: bool,
    review_decision: Option<String>,
    mergeable: Option<String>,
    updated_at: Option<String>,
    url: Option<String>,
    author: Option<GhLogin>,
    review_threads: Option<GhNodes<GhReviewThread>>,
    commits: Option<GhNodes<GhPrCommitWrapper>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GhReviewThread {
    #[serde(default)]
    is_resolved: bool,
}

#[derive(Deserialize)]
struct GhPrCommitWrapper {
    commit: GhPrCommitInner,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GhPrCommitInner {
    status_check_rollup: Option<GhRollupStateOnly>,
}

#[derive(Deserialize)]
struct GhRollupStateOnly {
    state: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GhRelease {
    tag_name: String,
    name: Option<String>,
    published_at: Option<String>,
    url: Option<String>,
}
