use std::sync::Arc;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use repo_observatory_remote::auth::SecretToken;
use repo_observatory_remote::contracts::{CiState, ReviewState};
use repo_observatory_remote::forge::github::sync_github_batch;
use repo_observatory_remote::forge::gitlab::sync_gitlab_batch;
use repo_observatory_remote::forge::{
    build_http_client, ForgeCallError, ForgeSyncOutcome, ForgeTarget,
};

async fn spawn_mock_server<F>(handler: F) -> String
where
    F: Fn(&str, &str) -> (u16, String) + Send + Sync + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handler = Arc::new(handler);

    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let h = Arc::clone(&handler);
            tokio::spawn(async move {
                let mut buf = vec![0u8; 64 * 1024];
                let n = socket.read(&mut buf).await.unwrap_or(0);
                if n == 0 {
                    return;
                }
                let raw = String::from_utf8_lossy(&buf[..n]);
                let first_line = raw.lines().next().unwrap_or("");
                let mut parts = first_line.split_whitespace();
                let method = parts.next().unwrap_or("GET");
                let path = parts.next().unwrap_or("/");
                let (status, body) = h(method, path);
                let reason = match status {
                    200 => "OK",
                    401 => "Unauthorized",
                    404 => "Not Found",
                    _ => "Error",
                };
                let resp = format!(
                    "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = socket.write_all(resp.as_bytes()).await;
            });
        }
    });

    format!("http://{addr}")
}

#[tokio::test]
async fn gitlab_graphql_batch_and_commits_enrichment_parses_nested_subgroups() {
    let base_url = spawn_mock_server(|method, path| {
        if method == "POST" && path == "/api/graphql" {
            let body = r#"{
              "data": {
                "p0": {
                  "webUrl": "https://gitlab.intra.local/org/bu/service-a",
                  "repository": { "rootRef": "main" },
                  "mergeRequests": {
                    "nodes": [
                      {
                        "iid": "17",
                        "title": "feat: add metrics",
                        "sourceBranch": "agent/metrics",
                        "targetBranch": "main",
                        "draft": false,
                        "conflicts": true,
                        "approved": true,
                        "detailedMergeStatus": "mergeable",
                        "updatedAt": "2026-12-08T19:00:00Z",
                        "webUrl": "https://gitlab.intra.local/org/bu/service-a/-/merge_requests/17",
                        "author": { "username": "maintainer" },
                        "headPipeline": { "status": "FAILED" }
                      }
                    ]
                  },
                  "pipelines": {
                    "nodes": [
                      {
                        "sha": "abcdef1234567890",
                        "ref": "main",
                        "status": "FAILED",
                        "updatedAt": "2026-12-08T19:30:00Z",
                        "path": "/org/bu/service-a/-/pipelines/99",
                        "jobs": { "nodes": [{ "name": "cargo-test" }] }
                      }
                    ]
                  },
                  "releases": {
                    "nodes": [
                      {
                        "tagName": "v1.4.0",
                        "name": "Release 1.4.0",
                        "releasedAt": "2026-12-01T10:00:00Z",
                        "links": { "selfUrl": "https://gitlab.intra.local/org/bu/service-a/-/releases/v1.4.0" }
                      }
                    ]
                  }
                }
              }
            }"#;
            (200, body.to_string())
        } else if method == "GET" && path.contains("/repository/commits") {
            let body = r#"[
              {
                "id": "abcdef1234567890abcdef1234567890abcdef12",
                "short_id": "abcdef12",
                "title": "fix: handle timeout",
                "author_name": "Maintainer",
                "committed_date": "2026-12-08T18:00:00Z"
              }
            ]"#;
            (200, body.to_string())
        } else {
            (404, "{}".to_string())
        }
    })
    .await;

    let client = build_http_client(std::time::Duration::from_secs(5)).unwrap();
    let token = SecretToken::new("fake-token".into()).unwrap();
    let targets = vec![ForgeTarget {
        repository_id: "0123456789abcdef0123".into(),
        project_path: "org/bu/service-a".into(),
        default_branch_hint: Some("main".into()),
        previous_etag: None,
    }];

    let map = sync_gitlab_batch(&client, &base_url, &token, &targets).await;
    let outcome = map.get("0123456789abcdef0123").unwrap();
    let ForgeSyncOutcome::Updated(info) = outcome else {
        panic!("expected Updated, got {outcome:?}");
    };

    assert_eq!(info.default_branch.as_deref(), Some("main"));
    assert_eq!(info.open_requests.len(), 1);
    assert_eq!(info.open_requests[0].number, 17);
    assert_eq!(info.open_requests[0].review_state, ReviewState::Approved);
    assert!(info.open_requests[0].has_conflicts);
    assert_eq!(info.open_requests[0].ci_status, CiState::Failed);

    let ci = info.default_branch_ci.as_ref().unwrap();
    assert_eq!(ci.status, CiState::Failed);
    assert_eq!(ci.failed_jobs, vec!["cargo-test".to_string()]);
    assert_eq!(info.latest_remote_commits.len(), 1);
    assert_eq!(info.latest_remote_commits[0].short_sha, "abcdef12");
    assert_eq!(info.latest_release.as_ref().unwrap().tag, "v1.4.0");
}

#[tokio::test]
async fn github_graphql_batch_parses_prs_ci_commits_and_release() {
    let base_url = spawn_mock_server(|method, path| {
        if method == "POST" && path == "/graphql" {
            let body = r#"{
              "data": {
                "r0": {
                  "url": "https://github.com/Durlecode/repo-observatory",
                  "defaultBranchRef": {
                    "name": "main",
                    "target": {
                      "oid": "a5c9aeb1234567890",
                      "history": {
                        "nodes": [
                          {
                            "oid": "a5c9aeb1234567890",
                            "messageHeadline": "chore(release): prepare v0.7.0",
                            "committedDate": "2026-12-08T18:00:00Z",
                            "author": { "name": "Maintainer", "user": { "login": "acme-bot" } }
                          }
                        ]
                      },
                      "statusCheckRollup": {
                        "state": "SUCCESS",
                        "contexts": { "nodes": [] }
                      }
                    }
                  },
                  "pullRequests": {
                    "nodes": [
                      {
                        "number": 25,
                        "title": "feat: remote cache reader",
                        "headRefName": "agent/remote-ui",
                        "baseRefName": "main",
                        "isDraft": true,
                        "reviewDecision": "REVIEW_REQUIRED",
                        "mergeable": "MERGEABLE",
                        "updatedAt": "2026-12-08T20:00:00Z",
                        "url": "https://github.com/Durlecode/repo-observatory/pull/25",
                        "author": { "login": "acme-bot" },
                        "commits": {
                          "nodes": [
                            { "commit": { "statusCheckRollup": { "state": "PENDING" } } }
                          ]
                        }
                      }
                    ]
                  },
                  "latestRelease": {
                    "tagName": "v0.7.0",
                    "name": "v0.7.0",
                    "publishedAt": "2026-12-08T18:10:00Z",
                    "url": "https://github.com/Durlecode/repo-observatory/releases/tag/v0.7.0"
                  }
                }
              }
            }"#;
            (200, body.to_string())
        } else {
            (404, "{}".to_string())
        }
    })
    .await;

    let client = build_http_client(std::time::Duration::from_secs(5)).unwrap();
    let token = SecretToken::new("ghp_fake".into()).unwrap();
    let targets = vec![ForgeTarget {
        repository_id: "fedcba9876543210fedc".into(),
        project_path: "Durlecode/repo-observatory".into(),
        default_branch_hint: Some("main".into()),
        previous_etag: None,
    }];

    let map = sync_github_batch(&client, &base_url, &token, &targets).await;
    let ForgeSyncOutcome::Updated(info) = map.get("fedcba9876543210fedc").unwrap() else {
        panic!("expected Updated");
    };
    assert_eq!(info.default_branch.as_deref(), Some("main"));
    assert_eq!(
        info.default_branch_ci.as_ref().unwrap().status,
        CiState::Success
    );
    assert_eq!(info.open_requests.len(), 1);
    assert_eq!(info.open_requests[0].number, 25);
    assert!(info.open_requests[0].draft);
    assert_eq!(info.open_requests[0].ci_status, CiState::Pending);
    assert_eq!(
        info.latest_remote_commits[0].author.as_deref(),
        Some("acme-bot")
    );
    assert_eq!(info.latest_release.as_ref().unwrap().tag, "v0.7.0");
}

#[tokio::test]
async fn unauthorized_response_classifies_as_auth_error() {
    let base_url =
        spawn_mock_server(|_, _| (401, r#"{"message":"401 Unauthorized"}"#.into())).await;
    let client = build_http_client(std::time::Duration::from_secs(5)).unwrap();
    let token = SecretToken::new("bad-token".into()).unwrap();
    let targets = vec![ForgeTarget {
        repository_id: "11111111111111111111".into(),
        project_path: "org/repo".into(),
        default_branch_hint: None,
        previous_etag: None,
    }];

    let map = sync_gitlab_batch(&client, &base_url, &token, &targets).await;
    match map.get("11111111111111111111").unwrap() {
        ForgeSyncOutcome::Error(ForgeCallError::Auth(_)) => {}
        other => panic!("expected Auth error, got {other:?}"),
    }
}
