use std::collections::HashMap;
use std::env;
use std::fmt;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use tokio::process::Command;
use tokio::sync::Mutex;

use crate::contracts::{AuthSource, ForgeProvider, RemoteConfig};
use crate::remote_url::resolve_host;

/// Wraps a bearer token in memory and guarantees it is never printed via `Debug` or serialized.
#[derive(Clone)]
pub struct SecretToken(String);

impl SecretToken {
    pub fn new(raw: String) -> Option<Self> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(Self(trimmed.to_string()))
        }
    }

    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for SecretToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SecretToken(***)")
    }
}

#[derive(Debug, Clone)]
pub struct ResolvedAuth {
    pub token: Option<SecretToken>,
    pub source_label: String,
}

#[derive(Clone)]
pub struct AuthResolver {
    config: RemoteConfig,
    cache: Arc<Mutex<HashMap<String, ResolvedAuth>>>,
}

impl AuthResolver {
    pub fn new(config: RemoteConfig) -> Self {
        Self {
            config,
            cache: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Resolves authentication for a host once per invocation and caches it in memory only.
    pub async fn resolve(&self, host: &str) -> ResolvedAuth {
        let key = host.to_ascii_lowercase();
        {
            let guard = self.cache.lock().await;
            if let Some(cached) = guard.get(&key) {
                return cached.clone();
            }
        }

        let resolved = self.resolve_uncached(&key).await;
        let mut guard = self.cache.lock().await;
        guard.insert(key, resolved.clone());
        resolved
    }

    async fn resolve_uncached(&self, host_lower: &str) -> ResolvedAuth {
        let resolved_host = resolve_host(host_lower, &self.config);
        if resolved_host.provider == ForgeProvider::Git {
            return ResolvedAuth {
                token: None,
                source_label: "git-ssh/credential".into(),
            };
        }

        let auth_cfg = self
            .config
            .hosts
            .get(host_lower)
            .and_then(|h| h.auth.as_ref());
        let source = auth_cfg.map(|a| a.source).unwrap_or(AuthSource::Auto);
        let custom_env = auth_cfg.and_then(|a| a.env_var.as_deref());

        let api_host = resolved_host
            .api_url
            .as_deref()
            .and_then(extract_hostname_from_url)
            .unwrap_or_else(|| host_lower.to_string());

        match source {
            AuthSource::None => ResolvedAuth {
                token: None,
                source_label: "none".into(),
            },
            AuthSource::Env => {
                if let Some(var_name) = custom_env {
                    if let Some(tok) = read_env_token(var_name) {
                        return ResolvedAuth {
                            token: Some(tok),
                            source_label: format!("env:{var_name}"),
                        };
                    }
                    return ResolvedAuth {
                        token: None,
                        source_label: format!("missing env:{var_name}"),
                    };
                }
                resolve_default_env(resolved_host.provider, &api_host)
            }
            AuthSource::Glab => resolve_via_glab(&api_host, host_lower).await,
            AuthSource::Gh => resolve_via_gh(&api_host).await,
            AuthSource::Auto => {
                if let Some(var_name) = custom_env {
                    if let Some(tok) = read_env_token(var_name) {
                        return ResolvedAuth {
                            token: Some(tok),
                            source_label: format!("env:{var_name}"),
                        };
                    }
                }
                let env_try = resolve_default_env(resolved_host.provider, &api_host);
                if env_try.token.is_some() {
                    return env_try;
                }
                match resolved_host.provider {
                    ForgeProvider::GitLab => resolve_via_glab(&api_host, host_lower).await,
                    ForgeProvider::GitHub => resolve_via_gh(&api_host).await,
                    ForgeProvider::Git => ResolvedAuth {
                        token: None,
                        source_label: "git-ssh/credential".into(),
                    },
                }
            }
        }
    }
}

fn read_env_token(var_name: &str) -> Option<SecretToken> {
    env::var(var_name).ok().and_then(SecretToken::new)
}

fn resolve_default_env(provider: ForgeProvider, api_host: &str) -> ResolvedAuth {
    match provider {
        ForgeProvider::GitLab if api_host.eq_ignore_ascii_case("gitlab.com") => {
            for var in ["GITLAB_TOKEN", "GL_TOKEN"] {
                if let Some(tok) = read_env_token(var) {
                    return ResolvedAuth {
                        token: Some(tok),
                        source_label: format!("env:{var}"),
                    };
                }
            }
            ResolvedAuth {
                token: None,
                source_label: "none".into(),
            }
        }
        ForgeProvider::GitHub
            if api_host.eq_ignore_ascii_case("github.com")
                || api_host.eq_ignore_ascii_case("api.github.com") =>
        {
            for var in ["GH_TOKEN", "GITHUB_TOKEN"] {
                if let Some(tok) = read_env_token(var) {
                    return ResolvedAuth {
                        token: Some(tok),
                        source_label: format!("env:{var}"),
                    };
                }
            }
            ResolvedAuth {
                token: None,
                source_label: "none".into(),
            }
        }
        _ => ResolvedAuth {
            token: None,
            source_label: "none".into(),
        },
    }
}

async fn resolve_via_glab(api_host: &str, alias_host: &str) -> ResolvedAuth {
    let mut candidates = vec![api_host.to_string()];
    if !alias_host.eq_ignore_ascii_case(api_host) {
        candidates.push(alias_host.to_string());
    }
    for host in candidates {
        if let Some(tok) = run_cli_token(
            "glab",
            &["config", "get", "token", "--host", &host],
            &[("GLAB_CHECK_UPDATE", "false"), ("NO_COLOR", "1")],
        )
        .await
        {
            return ResolvedAuth {
                token: Some(tok),
                source_label: format!("glab:{host}"),
            };
        }
    }
    ResolvedAuth {
        token: None,
        source_label: "glab (not authenticated)".into(),
    }
}

async fn resolve_via_gh(api_host: &str) -> ResolvedAuth {
    let gh_host = if api_host.eq_ignore_ascii_case("api.github.com") {
        "github.com"
    } else {
        api_host
    };
    if let Some(tok) = run_cli_token(
        "gh",
        &["auth", "token", "--hostname", gh_host],
        &[("NO_COLOR", "1")],
    )
    .await
    {
        return ResolvedAuth {
            token: Some(tok),
            source_label: format!("gh:{gh_host}"),
        };
    }
    ResolvedAuth {
        token: None,
        source_label: "gh (not authenticated)".into(),
    }
}

async fn run_cli_token(
    bin: &str,
    args: &[&str],
    extra_env: &[(&str, &str)],
) -> Option<SecretToken> {
    let mut cmd = Command::new(bin);
    cmd.args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    for (k, v) in extra_env {
        cmd.env(k, v);
    }
    #[cfg(windows)]
    {
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        cmd.creation_flags(CREATE_NO_WINDOW);
    }
    let output = tokio::time::timeout(Duration::from_secs(4), cmd.output())
        .await
        .ok()?
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let raw = String::from_utf8_lossy(&output.stdout);
    let first_line = raw.lines().next().unwrap_or("").trim().to_string();
    SecretToken::new(first_line)
}

pub fn extract_hostname_from_url(url: &str) -> Option<String> {
    let rest = url
        .strip_prefix("https://")
        .or_else(|| url.strip_prefix("http://"))?;
    let authority = rest.split('/').next()?;
    let host_port = authority.rsplit('@').next().unwrap_or(authority);
    let host = if host_port.starts_with('[') {
        host_port.split(']').next().map(|s| format!("{s}]"))?
    } else {
        host_port.split(':').next()?.to_string()
    };
    if host.is_empty() {
        None
    } else {
        Some(host.to_ascii_lowercase())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn secret_token_debug_is_redacted() {
        let tok = SecretToken::new("glpat-super-secret".into()).unwrap();
        let dbg = format!("{tok:?}");
        assert!(!dbg.contains("glpat-super-secret"));
        assert!(dbg.contains("***"));
    }

    #[test]
    fn extracts_host_from_api_url() {
        assert_eq!(
            extract_hostname_from_url("https://gitlab.intra.example.com:8443/api").as_deref(),
            Some("gitlab.intra.example.com")
        );
    }
}
