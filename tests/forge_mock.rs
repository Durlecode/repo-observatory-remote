use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use repo_observatory_remote::auth::SecretToken;
use repo_observatory_remote::contracts::{
    AuthSource, CiState, ForgeProvider, HostAuthConfig, HostConfig, RemoteConfig, ReviewState,
};
use repo_observatory_remote::discovery::TargetFilter;
use repo_observatory_remote::doctor::{run_doctor, CheckOutcome, DoctorStatus};
use repo_observatory_remote::forge::github::sync_github_batch;
use repo_observatory_remote::forge::gitlab::sync_gitlab_batch;
use repo_observatory_remote::forge::{
    build_http_client, ForgeCallError, ForgeSyncOutcome, ForgeTarget,
};

async fn spawn_mock_server<F>(handler: F) -> String
where
    F: Fn(&str, &str, &str) -> (u16, String) + Send + Sync + 'static,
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
                let req_body = raw.split_once("\r\n\r\n").map(|(_, b)| b).unwrap_or("");
                let (status, body) = h(method, path, req_body);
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
async fn gitlab_graphql_batch_and_discussions_enrichment_parses_nested_subgroups() {
    let discussion_queries = Arc::new(AtomicUsize::new(0));
    let dq = Arc::clone(&discussion_queries);

    let base_url = spawn_mock_server(move |method, path, req_body| {
        if method == "POST" && path == "/api/graphql" && req_body.contains("discussions(first: 50)")
        {
            dq.fetch_add(1, Ordering::SeqCst);
            let body = r#"{
              "data": {
                "m0": {
                  "mergeRequest": {
                    "discussions": {
                      "nodes": [
                        { "resolvable": true, "resolved": false },
                        { "resolvable": true, "resolved": true },
                        { "resolvable": false, "resolved": false },
                        { "resolvable": true, "resolved": false }
                      ]
                    }
                  }
                }
              }
            }"#;
            (200, body.to_string())
        } else if method == "POST" && path == "/api/graphql" {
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
                        "userDiscussionsCount": 4,
                        "updatedAt": "2026-12-08T19:00:00Z",
                        "webUrl": "https://gitlab.intra.local/org/bu/service-a/-/merge_requests/17",
                        "author": { "username": "maintainer" },
                        "headPipeline": { "status": "FAILED" }
                      },
                      {
                        "iid": "18",
                        "title": "docs: readme",
                        "sourceBranch": "docs/readme",
                        "targetBranch": "main",
                        "draft": false,
                        "conflicts": false,
                        "approved": false,
                        "detailedMergeStatus": "mergeable",
                        "userDiscussionsCount": 0,
                        "updatedAt": "2026-12-08T19:05:00Z",
                        "webUrl": "https://gitlab.intra.local/org/bu/service-a/-/merge_requests/18",
                        "author": { "username": "maintainer" },
                        "headPipeline": { "status": "SUCCESS" }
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
        current_branch: Some("agent/metrics".into()),
        previous_etag: None,
    }];

    let map = sync_gitlab_batch(&client, &base_url, &token, &targets).await;
    let outcome = map.get("0123456789abcdef0123").unwrap();
    let ForgeSyncOutcome::Updated(info) = outcome else {
        panic!("expected Updated, got {outcome:?}");
    };

    assert_eq!(discussion_queries.load(Ordering::SeqCst), 1);
    assert_eq!(info.default_branch.as_deref(), Some("main"));
    assert_eq!(info.open_requests.len(), 2);

    // MR !17: agent/metrics matches current branch, is_agent_branch=true, 2 unresolved resolvable threads
    let mr17 = &info.open_requests[0];
    assert_eq!(mr17.number, 17);
    assert_eq!(mr17.review_state, ReviewState::Approved);
    assert!(mr17.has_conflicts);
    assert_eq!(mr17.ci_status, CiState::Failed);
    assert_eq!(mr17.unresolved_discussions, Some(2));
    assert!(mr17.is_current_branch);
    assert!(mr17.is_agent_branch);

    // MR !18: userDiscussionsCount=0 -> Some(0) without extra lookup
    let mr18 = &info.open_requests[1];
    assert_eq!(mr18.number, 18);
    assert_eq!(mr18.unresolved_discussions, Some(0));
    assert!(!mr18.is_current_branch);
    assert!(!mr18.is_agent_branch);

    let ci = info.default_branch_ci.as_ref().unwrap();
    assert_eq!(ci.status, CiState::Failed);
    assert_eq!(ci.failed_jobs, vec!["cargo-test".to_string()]);
    assert_eq!(info.latest_remote_commits.len(), 1);
    assert_eq!(info.latest_remote_commits[0].short_sha, "abcdef12");
    assert_eq!(info.latest_release.as_ref().unwrap().tag, "v1.4.0");
}

#[tokio::test]
async fn github_graphql_batch_parses_prs_review_threads_ci_commits_and_release() {
    let base_url = spawn_mock_server(|method, path, _req_body| {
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
                        "reviewThreads": {
                          "nodes": [
                            { "isResolved": false },
                            { "isResolved": true },
                            { "isResolved": false }
                          ]
                        },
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
        current_branch: Some("agent/remote-ui".into()),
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
    assert_eq!(info.open_requests[0].unresolved_discussions, Some(2));
    assert!(info.open_requests[0].is_current_branch);
    assert!(info.open_requests[0].is_agent_branch);
    assert_eq!(
        info.latest_remote_commits[0].author.as_deref(),
        Some("acme-bot")
    );
    assert_eq!(info.latest_release.as_ref().unwrap().tag, "v0.7.0");
}

#[tokio::test]
async fn unauthorized_response_classifies_as_auth_error() {
    let base_url =
        spawn_mock_server(|_, _, _| (401, r#"{"message":"401 Unauthorized"}"#.into())).await;
    let client = build_http_client(std::time::Duration::from_secs(5)).unwrap();
    let token = SecretToken::new("bad-token".into()).unwrap();
    let targets = vec![ForgeTarget {
        repository_id: "11111111111111111111".into(),
        project_path: "org/repo".into(),
        default_branch_hint: None,
        current_branch: None,
        previous_etag: None,
    }];

    let map = sync_gitlab_batch(&client, &base_url, &token, &targets).await;
    match map.get("11111111111111111111").unwrap() {
        ForgeSyncOutcome::Error(ForgeCallError::Auth(_)) => {}
        other => panic!("expected Auth error, got {other:?}"),
    }
}

#[tokio::test]
async fn doctor_diagnoses_gitlab_graphql_github_graphql_and_rest_fallback() {
    let gl_ok_url = spawn_mock_server(|method, path, _| {
        if method == "POST" && path == "/api/graphql" {
            (
                200,
                r#"{"data":{"currentUser":{"username":"alice"},"metadata":{"version":"17.8.0"}}}"#
                    .into(),
            )
        } else {
            (404, "{}".into())
        }
    })
    .await;

    let gl_rest_url = spawn_mock_server(|method, path, _| {
        if method == "GET" && path == "/api/v4/user" {
            (200, r#"{"username":"bob"}"#.into())
        } else if method == "GET" && path == "/api/v4/version" {
            (200, r#"{"version":"13.12.0"}"#.into())
        } else {
            (404, "{}".into())
        }
    })
    .await;

    let gh_ok_url = spawn_mock_server(|method, path, _| {
        if method == "POST" && path == "/graphql" {
            (
                200,
                r#"{"data":{"viewer":{"login":"octocat"},"rateLimit":{"remaining":4950,"limit":5000}}}"#
                    .into(),
            )
        } else {
            (404, "{}".into())
        }
    })
    .await;

    let env_var = "ROR_TEST_DOCTOR_TOKEN";
    std::env::set_var(env_var, "fake-doctor-token");

    let mut cfg = RemoteConfig::default();
    cfg.hosts.insert(
        "gl-ok".into(),
        HostConfig {
            provider: Some(ForgeProvider::GitLab),
            api_url: Some(gl_ok_url),
            auth: Some(HostAuthConfig {
                source: AuthSource::Env,
                env_var: Some(env_var.into()),
            }),
            ..HostConfig::default()
        },
    );
    cfg.hosts.insert(
        "gl-legacy".into(),
        HostConfig {
            provider: Some(ForgeProvider::GitLab),
            api_url: Some(gl_rest_url),
            auth: Some(HostAuthConfig {
                source: AuthSource::Env,
                env_var: Some(env_var.into()),
            }),
            ..HostConfig::default()
        },
    );
    cfg.hosts.insert(
        "gh-ok".into(),
        HostConfig {
            provider: Some(ForgeProvider::GitHub),
            api_url: Some(gh_ok_url),
            auth: Some(HostAuthConfig {
                source: AuthSource::Env,
                env_var: Some(env_var.into()),
            }),
            ..HostConfig::default()
        },
    );

    // Note: no workspace root exists in tmp dir -> doctor still works for configured hosts!
    let tmp = tempfile::tempdir().unwrap();
    let report = run_doctor(tmp.path(), None, &cfg, &TargetFilter::default())
        .await
        .unwrap();

    std::env::remove_var(env_var);

    assert_eq!(report.total, 3);
    assert_eq!(report.failed, 0);

    let gh = report.hosts.iter().find(|h| h.host == "gh-ok").unwrap();
    assert_eq!(gh.dns.status, CheckOutcome::Ok);
    assert_eq!(gh.auth.authenticated_as.as_deref(), Some("octocat"));
    assert_eq!(gh.api.graphql_ok, Some(true));
    assert_eq!(gh.api.rate_limit_remaining, Some(4950));
    // Plain http:// mock triggers TLS warning -> overall Warning
    assert_eq!(gh.status, DoctorStatus::Warning);

    let gl_ok = report.hosts.iter().find(|h| h.host == "gl-ok").unwrap();
    assert_eq!(gl_ok.auth.authenticated_as.as_deref(), Some("alice"));
    assert_eq!(gl_ok.api.graphql_ok, Some(true));
    assert_eq!(gl_ok.api.server_version.as_deref(), Some("17.8.0"));

    let gl_legacy = report.hosts.iter().find(|h| h.host == "gl-legacy").unwrap();
    assert_eq!(gl_legacy.auth.authenticated_as.as_deref(), Some("bob"));
    assert_eq!(gl_legacy.api.graphql_ok, Some(false));
    assert_eq!(gl_legacy.api.rest_ok, Some(true));
    assert_eq!(gl_legacy.api.server_version.as_deref(), Some("13.12.0"));
}
