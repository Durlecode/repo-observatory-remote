use std::collections::BTreeMap;
use std::error::Error as StdError;
use std::path::Path;
use std::time::{Duration, Instant};

use reqwest::StatusCode;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::auth::AuthResolver;
use crate::cache::now_iso;
use crate::contracts::{ForgeProvider, RemoteConfig};
use crate::discovery::{discover_workspace, TargetFilter};
use crate::error::AppError;
use crate::forge::build_http_client;
use crate::remote_url::resolve_host;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum CheckOutcome {
    Ok,
    Warning,
    Failed,
    Skipped,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum DoctorStatus {
    Ok,
    Warning,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct DnsCheck {
    pub status: CheckOutcome,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub latency_ms: Option<u64>,
    pub addresses_resolved: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct AuthCheck {
    pub available: bool,
    pub source: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub authenticated_as: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TlsCheck {
    pub status: CheckOutcome,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ApiCheck {
    pub status: CheckOutcome,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub latency_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub graphql_ok: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rest_ok: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub server_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rate_limit_remaining: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rate_limit_limit: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct HostDoctorResult {
    pub host: String,
    pub provider: ForgeProvider,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub api_url: Option<String>,
    pub repo_count: usize,
    pub configured: bool,
    pub status: DoctorStatus,
    pub dns: DnsCheck,
    pub auth: AuthCheck,
    pub tls: TlsCheck,
    pub api: ApiCheck,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hints: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct DoctorReport {
    pub checked_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub root: Option<String>,
    pub total: usize,
    pub ok: usize,
    pub warnings: usize,
    pub failed: usize,
    pub hosts: Vec<HostDoctorResult>,
}

/// Runs end-to-end host diagnostics (DNS, OS native TLS store, auth resolution, and lightweight
/// GraphQL/REST API smoke check) for detected and/or configured hosts.
///
/// When `filter.host` is explicitly set, diagnostics still work even without a configured
/// workspace root — useful when onboarding a corporate/self-hosted GitLab on a fresh machine.
pub async fn run_doctor(
    data_dir: &Path,
    root_override: Option<&Path>,
    config: &RemoteConfig,
    filter: &TargetFilter,
) -> Result<DoctorReport, AppError> {
    let checked_at = now_iso();
    let mut repo_counts: BTreeMap<String, usize> = BTreeMap::new();
    let mut root_str: Option<String> = None;

    match discover_workspace(root_override, Some(data_dir), config, filter) {
        Ok(ctx) => {
            root_str = Some(ctx.root.to_string_lossy().into_owned());
            for repo in &ctx.repositories {
                if let Some(host) = repo.remote_host.as_deref() {
                    *repo_counts.entry(host.to_ascii_lowercase()).or_insert(0) += 1;
                }
            }
        }
        Err(err) => {
            // Allow diagnosing configured hosts or an explicit `--host` even when no workspace
            // root exists yet.
            if filter.host.is_none() && config.hosts.is_empty() {
                return Err(err);
            }
        }
    }

    if let Some(target_host) = filter.host.as_deref() {
        let lower = target_host.trim().to_ascii_lowercase();
        if !lower.is_empty() {
            repo_counts.entry(lower).or_insert(0);
        }
    } else if filter.group.is_none() && filter.repo.is_none() && !filter.pinned_only {
        for configured_host in config.hosts.keys() {
            repo_counts
                .entry(configured_host.to_ascii_lowercase())
                .or_insert(0);
        }
    }

    let auth_resolver = AuthResolver::new(config.clone());
    let mut hosts = Vec::with_capacity(repo_counts.len());
    for (host, repo_count) in repo_counts {
        let res = diagnose_one_host(&host, repo_count, config, &auth_resolver).await;
        hosts.push(res);
    }

    let ok = hosts
        .iter()
        .filter(|h| h.status == DoctorStatus::Ok)
        .count();
    let warnings = hosts
        .iter()
        .filter(|h| h.status == DoctorStatus::Warning)
        .count();
    let failed = hosts
        .iter()
        .filter(|h| h.status == DoctorStatus::Failed)
        .count();

    Ok(DoctorReport {
        checked_at,
        root: root_str,
        total: hosts.len(),
        ok,
        warnings,
        failed,
        hosts,
    })
}

async fn diagnose_one_host(
    host: &str,
    repo_count: usize,
    config: &RemoteConfig,
    auth_resolver: &AuthResolver,
) -> HostDoctorResult {
    let resolved = resolve_host(host, config);
    let configured = config.hosts.keys().any(|k| k.eq_ignore_ascii_case(host));
    let mut hints = Vec::new();

    if host == "local" {
        return HostDoctorResult {
            host: host.to_string(),
            provider: resolved.provider,
            api_url: None,
            repo_count,
            configured,
            status: DoctorStatus::Ok,
            dns: DnsCheck {
                status: CheckOutcome::Skipped,
                target: None,
                latency_ms: None,
                addresses_resolved: 0,
                message: Some("Local filesystem remote".into()),
            },
            auth: AuthCheck {
                available: true,
                source: "local".into(),
                authenticated_as: None,
            },
            tls: TlsCheck {
                status: CheckOutcome::Skipped,
                message: None,
            },
            api: ApiCheck {
                status: CheckOutcome::Skipped,
                latency_ms: None,
                graphql_ok: None,
                rest_ok: None,
                server_version: None,
                rate_limit_remaining: None,
                rate_limit_limit: None,
                message: Some("Not a forge host".into()),
            },
            hints,
        };
    }

    let auth_resolved = auth_resolver.resolve(host).await;
    let mut auth = AuthCheck {
        available: resolved.provider == ForgeProvider::Git || auth_resolved.token.is_some(),
        source: auth_resolved.source_label.clone(),
        authenticated_as: None,
    };

    let dns_target = match resolved.api_url.as_deref() {
        Some(url) => extract_host_port_from_url(url),
        None => Some((host.to_string(), 22)),
    };
    let dns = match dns_target {
        Some((ref dns_host, port)) => check_dns(dns_host, port, resolved.timeout_secs).await,
        None => DnsCheck {
            status: CheckOutcome::Failed,
            target: None,
            latency_ms: None,
            addresses_resolved: 0,
            message: Some("Could not parse hostname from apiUrl".into()),
        },
    };

    if dns.status == CheckOutcome::Failed {
        if !configured && !host.contains('.') {
            hints.push(format!(
                "'{host}' looks like an SSH alias — map it via: repo-observatory-remote hosts add {host} --provider gitlab --api-url https://<forge-host>"
            ));
        } else {
            hints.push("Check VPN / DNS resolution for this host.".into());
        }
    }

    if resolved.provider == ForgeProvider::Git {
        if !configured {
            hints.push(format!(
                "Generic Git host (ls-remote/fetch only). If it is a self-hosted GitLab or GitHub Enterprise instance, run: repo-observatory-remote hosts add {host} --provider gitlab"
            ));
        }
        let status = if dns.status == CheckOutcome::Failed {
            DoctorStatus::Failed
        } else {
            DoctorStatus::Ok
        };
        return HostDoctorResult {
            host: host.to_string(),
            provider: resolved.provider,
            api_url: resolved.api_url,
            repo_count,
            configured,
            status,
            dns,
            auth,
            tls: TlsCheck {
                status: CheckOutcome::Skipped,
                message: Some("Git transport only (no HTTP API configured)".into()),
            },
            api: ApiCheck {
                status: CheckOutcome::Skipped,
                latency_ms: None,
                graphql_ok: None,
                rest_ok: None,
                server_version: None,
                rate_limit_remaining: None,
                rate_limit_limit: None,
                message: Some("Forge API disabled for provider=git".into()),
            },
            hints,
        };
    }

    if dns.status == CheckOutcome::Failed {
        return HostDoctorResult {
            host: host.to_string(),
            provider: resolved.provider,
            api_url: resolved.api_url,
            repo_count,
            configured,
            status: DoctorStatus::Failed,
            dns,
            auth,
            tls: TlsCheck {
                status: CheckOutcome::Skipped,
                message: Some("Skipped because DNS resolution failed".into()),
            },
            api: ApiCheck {
                status: CheckOutcome::Skipped,
                latency_ms: None,
                graphql_ok: None,
                rest_ok: None,
                server_version: None,
                rate_limit_remaining: None,
                rate_limit_limit: None,
                message: Some("Skipped because DNS resolution failed".into()),
            },
            hints,
        };
    }

    let Some(api_url) = resolved.api_url.clone() else {
        return HostDoctorResult {
            host: host.to_string(),
            provider: resolved.provider,
            api_url: None,
            repo_count,
            configured,
            status: DoctorStatus::Failed,
            dns,
            auth,
            tls: TlsCheck {
                status: CheckOutcome::Skipped,
                message: None,
            },
            api: ApiCheck {
                status: CheckOutcome::Failed,
                latency_ms: None,
                graphql_ok: None,
                rest_ok: None,
                server_version: None,
                rate_limit_remaining: None,
                rate_limit_limit: None,
                message: Some("Missing apiUrl for forge host".into()),
            },
            hints,
        };
    };

    let client = match build_http_client(Duration::from_secs(resolved.timeout_secs)) {
        Ok(c) => c,
        Err(err) => {
            return HostDoctorResult {
                host: host.to_string(),
                provider: resolved.provider,
                api_url: Some(api_url),
                repo_count,
                configured,
                status: DoctorStatus::Failed,
                dns,
                auth,
                tls: TlsCheck {
                    status: CheckOutcome::Failed,
                    message: Some(err.to_string()),
                },
                api: ApiCheck {
                    status: CheckOutcome::Failed,
                    latency_ms: None,
                    graphql_ok: None,
                    rest_ok: None,
                    server_version: None,
                    rate_limit_remaining: None,
                    rate_limit_limit: None,
                    message: Some("HTTP client initialization failed".into()),
                },
                hints,
            };
        }
    };

    let is_https = api_url.starts_with("https://");
    let (tls, api) = match resolved.provider {
        ForgeProvider::GitLab => {
            smoke_test_gitlab(
                &client,
                &api_url,
                is_https,
                auth_resolved.token.as_ref(),
                &mut auth,
                &mut hints,
            )
            .await
        }
        ForgeProvider::GitHub => {
            smoke_test_github(
                &client,
                &api_url,
                is_https,
                auth_resolved.token.as_ref(),
                &mut auth,
                &mut hints,
            )
            .await
        }
        ForgeProvider::Git => unreachable!(),
    };

    let status = if tls.status == CheckOutcome::Failed || api.status == CheckOutcome::Failed {
        DoctorStatus::Failed
    } else if !auth.available
        || tls.status == CheckOutcome::Warning
        || api.status == CheckOutcome::Warning
    {
        DoctorStatus::Warning
    } else {
        DoctorStatus::Ok
    };

    HostDoctorResult {
        host: host.to_string(),
        provider: resolved.provider,
        api_url: Some(api_url),
        repo_count,
        configured,
        status,
        dns,
        auth,
        tls,
        api,
        hints,
    }
}

async fn check_dns(host: &str, port: u16, timeout_secs: u64) -> DnsCheck {
    let target = format!("{host}:{port}");
    let start = Instant::now();
    let timeout = Duration::from_secs(timeout_secs.min(8));
    match tokio::time::timeout(timeout, tokio::net::lookup_host((host, port))).await {
        Ok(Ok(addrs)) => {
            let count = addrs.count();
            let elapsed = start.elapsed().as_millis() as u64;
            if count > 0 {
                DnsCheck {
                    status: CheckOutcome::Ok,
                    target: Some(target),
                    latency_ms: Some(elapsed),
                    addresses_resolved: count,
                    message: Some(format!("Resolved {count} address(es)")),
                }
            } else {
                DnsCheck {
                    status: CheckOutcome::Failed,
                    target: Some(target),
                    latency_ms: Some(elapsed),
                    addresses_resolved: 0,
                    message: Some("DNS returned no addresses".into()),
                }
            }
        }
        Ok(Err(err)) => DnsCheck {
            status: CheckOutcome::Failed,
            target: Some(target),
            latency_ms: Some(start.elapsed().as_millis() as u64),
            addresses_resolved: 0,
            message: Some(format!("DNS lookup failed: {err}")),
        },
        Err(_) => DnsCheck {
            status: CheckOutcome::Failed,
            target: Some(target),
            latency_ms: Some(start.elapsed().as_millis() as u64),
            addresses_resolved: 0,
            message: Some("DNS lookup timed out".into()),
        },
    }
}

async fn smoke_test_gitlab(
    client: &reqwest::Client,
    api_base: &str,
    is_https: bool,
    token: Option<&crate::auth::SecretToken>,
    auth: &mut AuthCheck,
    hints: &mut Vec<String>,
) -> (TlsCheck, ApiCheck) {
    let base = api_base.trim_end_matches('/');
    let api_host = crate::auth::extract_hostname_from_url(base).unwrap_or_else(|| base.to_string());
    let start = Instant::now();

    let Some(tok) = token else {
        hints.push(format!(
            "Authenticate GitLab via: glab auth login --hostname {api_host} (or configure --auth env --env-var <VAR>)"
        ));
        // Unauthenticated TLS/reachability probe against /api/v4/version (401 still confirms TLS + server up).
        let probe_url = format!("{base}/api/v4/version");
        return match client.get(&probe_url).send().await {
            Ok(resp) => {
                let elapsed = start.elapsed().as_millis() as u64;
                let status = resp.status();
                let tls = tls_ok(is_https);
                let version = if status.is_success() {
                    resp.json::<Value>()
                        .await
                        .ok()
                        .and_then(|v| v.get("version").and_then(Value::as_str).map(String::from))
                } else {
                    None
                };
                let api_msg = if status == StatusCode::UNAUTHORIZED {
                    "Reachable (401 without token; authenticate to enable forge sync)".into()
                } else {
                    format!(
                        "Reachable (HTTP {}; authenticate to enable forge sync)",
                        status.as_u16()
                    )
                };
                (
                    tls,
                    ApiCheck {
                        status: CheckOutcome::Warning,
                        latency_ms: Some(elapsed),
                        graphql_ok: None,
                        rest_ok: None,
                        server_version: version,
                        rate_limit_remaining: None,
                        rate_limit_limit: None,
                        message: Some(api_msg),
                    },
                )
            }
            Err(err) => classify_transport_failure(&err, is_https, start, hints),
        };
    };

    let gql_url = format!("{base}/api/graphql");
    let query = "query { currentUser { username } metadata { version } }";
    let resp = match client
        .post(&gql_url)
        .bearer_auth(tok.expose())
        .json(&json!({ "query": query }))
        .send()
        .await
    {
        Ok(r) => r,
        Err(err) => return classify_transport_failure(&err, is_https, start, hints),
    };

    let elapsed = start.elapsed().as_millis() as u64;
    let status = resp.status();
    let tls = tls_ok(is_https);

    if status == StatusCode::UNAUTHORIZED {
        auth.available = false;
        hints.push(format!(
            "Token was rejected (401). Refresh credentials with `glab auth login --hostname {api_host}` and ensure `read_api` scope."
        ));
        return (
            tls,
            ApiCheck {
                status: CheckOutcome::Failed,
                latency_ms: Some(elapsed),
                graphql_ok: Some(false),
                rest_ok: None,
                server_version: None,
                rate_limit_remaining: None,
                rate_limit_limit: None,
                message: Some("401 Unauthorized on GitLab GraphQL".into()),
            },
        );
    }

    if status.is_success() {
        if let Ok(body) = resp.json::<Value>().await {
            if let Some(data) = body.get("data").and_then(Value::as_object) {
                let username = data
                    .get("currentUser")
                    .and_then(|u| u.get("username"))
                    .and_then(Value::as_str)
                    .map(String::from);
                let version = data
                    .get("metadata")
                    .and_then(|m| m.get("version"))
                    .and_then(Value::as_str)
                    .map(String::from);
                if let Some(ref user) = username {
                    auth.authenticated_as = Some(user.clone());
                    return (
                        tls,
                        ApiCheck {
                            status: CheckOutcome::Ok,
                            latency_ms: Some(elapsed),
                            graphql_ok: Some(true),
                            rest_ok: None,
                            server_version: version,
                            rate_limit_remaining: None,
                            rate_limit_limit: None,
                            message: Some("GitLab GraphQL ready".into()),
                        },
                    );
                }
                // GraphQL responded with data, but currentUser is null (token may lack read_api or be invalid).
                if let Some((rest_user, rest_ver)) = probe_gitlab_rest_user(client, base, tok).await
                {
                    auth.authenticated_as = rest_user;
                    hints.push(
                        "GraphQL returned anonymous user while REST v4 succeeded; sync will fall back to REST if needed."
                            .into(),
                    );
                    return (
                        tls,
                        ApiCheck {
                            status: CheckOutcome::Warning,
                            latency_ms: Some(elapsed),
                            graphql_ok: Some(false),
                            rest_ok: Some(true),
                            server_version: version.or(rest_ver),
                            rate_limit_remaining: None,
                            rate_limit_limit: None,
                            message: Some(
                                "REST v4 authenticated, GraphQL returned null currentUser".into(),
                            ),
                        },
                    );
                }
                auth.available = false;
                hints.push(format!(
                    "Token did not authenticate as a GitLab user. Verify `read_api` scope via `glab auth status --hostname {api_host}`."
                ));
                return (
                    tls,
                    ApiCheck {
                        status: CheckOutcome::Failed,
                        latency_ms: Some(elapsed),
                        graphql_ok: Some(false),
                        rest_ok: Some(false),
                        server_version: version,
                        rate_limit_remaining: None,
                        rate_limit_limit: None,
                        message: Some("Token rejected or missing read_api scope".into()),
                    },
                );
            }
        }
    }

    // GraphQL unavailable or older GitLab instance — check REST v4 fallback.
    if let Some((rest_user, rest_ver)) = probe_gitlab_rest_user(client, base, tok).await {
        auth.authenticated_as = rest_user;
        hints.push(
            "GitLab GraphQL endpoint is unavailable; sync will automatically fall back to REST v4."
                .into(),
        );
        return (
            tls,
            ApiCheck {
                status: CheckOutcome::Warning,
                latency_ms: Some(elapsed),
                graphql_ok: Some(false),
                rest_ok: Some(true),
                server_version: rest_ver,
                rate_limit_remaining: None,
                rate_limit_limit: None,
                message: Some("GraphQL unavailable; REST v4 fallback ready".into()),
            },
        );
    }

    (
        tls,
        ApiCheck {
            status: CheckOutcome::Failed,
            latency_ms: Some(elapsed),
            graphql_ok: Some(false),
            rest_ok: Some(false),
            server_version: None,
            rate_limit_remaining: None,
            rate_limit_limit: None,
            message: Some(format!(
                "GitLab API check failed (HTTP {})",
                status.as_u16()
            )),
        },
    )
}

async fn probe_gitlab_rest_user(
    client: &reqwest::Client,
    api_base: &str,
    token: &crate::auth::SecretToken,
) -> Option<(Option<String>, Option<String>)> {
    let user_resp = client
        .get(format!("{api_base}/api/v4/user"))
        .bearer_auth(token.expose())
        .send()
        .await
        .ok()?;
    if !user_resp.status().is_success() {
        return None;
    }
    let user_val = user_resp.json::<Value>().await.ok()?;
    let username = user_val
        .get("username")
        .and_then(Value::as_str)
        .map(String::from);

    let version = match client
        .get(format!("{api_base}/api/v4/version"))
        .bearer_auth(token.expose())
        .send()
        .await
    {
        Ok(r) if r.status().is_success() => r
            .json::<Value>()
            .await
            .ok()
            .and_then(|v| v.get("version").and_then(Value::as_str).map(String::from)),
        _ => None,
    };

    Some((username, version))
}

async fn smoke_test_github(
    client: &reqwest::Client,
    api_base: &str,
    is_https: bool,
    token: Option<&crate::auth::SecretToken>,
    auth: &mut AuthCheck,
    hints: &mut Vec<String>,
) -> (TlsCheck, ApiCheck) {
    let base = api_base.trim_end_matches('/');
    let api_host = crate::auth::extract_hostname_from_url(base).unwrap_or_else(|| base.to_string());
    let gh_host = if api_host.eq_ignore_ascii_case("api.github.com") {
        "github.com"
    } else {
        api_host.as_str()
    };
    let start = Instant::now();

    let Some(tok) = token else {
        hints.push(format!(
            "Authenticate GitHub via: gh auth login --hostname {gh_host} (or set GH_TOKEN)"
        ));
        let probe_url = format!("{base}/meta");
        return match client
            .get(&probe_url)
            .header("Accept", "application/vnd.github+json")
            .send()
            .await
        {
            Ok(resp) => (
                tls_ok(is_https),
                ApiCheck {
                    status: CheckOutcome::Warning,
                    latency_ms: Some(start.elapsed().as_millis() as u64),
                    graphql_ok: None,
                    rest_ok: None,
                    server_version: None,
                    rate_limit_remaining: None,
                    rate_limit_limit: None,
                    message: Some(format!(
                        "Reachable (HTTP {}; authenticate to enable forge sync)",
                        resp.status().as_u16()
                    )),
                },
            ),
            Err(err) => classify_transport_failure(&err, is_https, start, hints),
        };
    };

    let gql_url = format!("{base}/graphql");
    let query = "query { viewer { login } rateLimit { remaining limit } }";
    let resp = match client
        .post(&gql_url)
        .bearer_auth(tok.expose())
        .header("Accept", "application/vnd.github+json")
        .header("X-GitHub-Api-Version", "2022-11-28")
        .json(&json!({ "query": query }))
        .send()
        .await
    {
        Ok(r) => r,
        Err(err) => return classify_transport_failure(&err, is_https, start, hints),
    };

    let elapsed = start.elapsed().as_millis() as u64;
    let status = resp.status();
    let tls = tls_ok(is_https);

    if status == StatusCode::UNAUTHORIZED {
        auth.available = false;
        hints.push(format!(
            "GitHub token rejected (401). Refresh via `gh auth login --hostname {gh_host}`."
        ));
        return (
            tls,
            ApiCheck {
                status: CheckOutcome::Failed,
                latency_ms: Some(elapsed),
                graphql_ok: Some(false),
                rest_ok: None,
                server_version: None,
                rate_limit_remaining: None,
                rate_limit_limit: None,
                message: Some("401 Unauthorized on GitHub GraphQL".into()),
            },
        );
    }

    if status.is_success() {
        if let Ok(body) = resp.json::<Value>().await {
            if let Some(data) = body.get("data").and_then(Value::as_object) {
                let login = data
                    .get("viewer")
                    .and_then(|v| v.get("login"))
                    .and_then(Value::as_str)
                    .map(String::from);
                let remaining = data
                    .get("rateLimit")
                    .and_then(|r| r.get("remaining"))
                    .and_then(Value::as_u64);
                let limit = data
                    .get("rateLimit")
                    .and_then(|r| r.get("limit"))
                    .and_then(Value::as_u64);
                auth.authenticated_as = login;
                return (
                    tls,
                    ApiCheck {
                        status: CheckOutcome::Ok,
                        latency_ms: Some(elapsed),
                        graphql_ok: Some(true),
                        rest_ok: None,
                        server_version: None,
                        rate_limit_remaining: remaining,
                        rate_limit_limit: limit,
                        message: Some("GitHub GraphQL ready".into()),
                    },
                );
            }
        }
    }

    (
        tls,
        ApiCheck {
            status: CheckOutcome::Failed,
            latency_ms: Some(elapsed),
            graphql_ok: Some(false),
            rest_ok: None,
            server_version: None,
            rate_limit_remaining: None,
            rate_limit_limit: None,
            message: Some(format!(
                "GitHub GraphQL check failed (HTTP {})",
                status.as_u16()
            )),
        },
    )
}

fn tls_ok(is_https: bool) -> TlsCheck {
    if is_https {
        TlsCheck {
            status: CheckOutcome::Ok,
            message: Some("TLS verified via OS native root store".into()),
        }
    } else {
        TlsCheck {
            status: CheckOutcome::Warning,
            message: Some("Plain HTTP (no TLS)".into()),
        }
    }
}

fn classify_transport_failure(
    err: &reqwest::Error,
    is_https: bool,
    start: Instant,
    hints: &mut Vec<String>,
) -> (TlsCheck, ApiCheck) {
    let elapsed = start.elapsed().as_millis() as u64;
    let chain = collect_error_chain(err);
    let lower = chain.to_ascii_lowercase();
    let is_tls_error = is_https
        && (lower.contains("certificate")
            || lower.contains("unknown issuer")
            || lower.contains("invalid peer")
            || lower.contains("tls")
            || lower.contains("handshake")
            || lower.contains("webpki"));

    if is_tls_error {
        hints.push(
            "TLS certificate validation failed. Ensure your corporate/internal root CA is trusted in your OS certificate store (macOS Keychain, Windows Cert Store, or Linux system CAs)."
                .into(),
        );
        return (
            TlsCheck {
                status: CheckOutcome::Failed,
                message: Some("TLS certificate verification failed".into()),
            },
            ApiCheck {
                status: CheckOutcome::Failed,
                latency_ms: Some(elapsed),
                graphql_ok: Some(false),
                rest_ok: None,
                server_version: None,
                rate_limit_remaining: None,
                rate_limit_limit: None,
                message: Some("Blocked by TLS handshake failure".into()),
            },
        );
    }

    let reason = if err.is_timeout() {
        hints.push("Request timed out — check VPN connectivity or increase host --timeout.".into());
        "Connection timed out"
    } else if err.is_connect() {
        hints.push("TCP connection failed — verify VPN, firewall, or apiUrl port.".into());
        "Connection refused or unreachable"
    } else {
        "Network request failed"
    };

    (
        TlsCheck {
            status: CheckOutcome::Skipped,
            message: Some("Not verified (transport connection failed)".into()),
        },
        ApiCheck {
            status: CheckOutcome::Failed,
            latency_ms: Some(elapsed),
            graphql_ok: Some(false),
            rest_ok: None,
            server_version: None,
            rate_limit_remaining: None,
            rate_limit_limit: None,
            message: Some(reason.into()),
        },
    )
}

fn collect_error_chain(err: &(dyn StdError + 'static)) -> String {
    let mut parts = vec![err.to_string()];
    let mut current = err.source();
    while let Some(src) = current {
        parts.push(src.to_string());
        current = src.source();
    }
    parts.join(": ")
}

pub(crate) fn extract_host_port_from_url(url: &str) -> Option<(String, u16)> {
    let (default_port, rest) = if let Some(r) = url.strip_prefix("https://") {
        (443u16, r)
    } else {
        let r = url.strip_prefix("http://")?;
        (80u16, r)
    };
    let authority = rest.split('/').next()?;
    let host_port = authority.rsplit('@').next().unwrap_or(authority);
    if host_port.starts_with('[') {
        let end = host_port.find(']')?;
        let host = host_port[1..end].to_string();
        let port = host_port[end + 1..]
            .strip_prefix(':')
            .and_then(|p| p.parse::<u16>().ok())
            .unwrap_or(default_port);
        return (!host.is_empty()).then_some((host, port));
    }
    match host_port.rsplit_once(':') {
        Some((h, p)) => {
            let port = p.parse::<u16>().ok()?;
            (!h.is_empty()).then_some((h.to_ascii_lowercase(), port))
        }
        None => (!host_port.is_empty()).then_some((host_port.to_ascii_lowercase(), default_port)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_host_and_port_for_dns_checks() {
        assert_eq!(
            extract_host_port_from_url("https://gitlab.intra.local/api"),
            Some(("gitlab.intra.local".into(), 443))
        );
        assert_eq!(
            extract_host_port_from_url("http://127.0.0.1:8443/prefix"),
            Some(("127.0.0.1".into(), 8443))
        );
        assert_eq!(
            extract_host_port_from_url("https://[::1]:9443"),
            Some(("::1".into(), 9443))
        );
    }
}
