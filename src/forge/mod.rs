pub mod github;
pub mod gitlab;

use std::time::Duration;

use reqwest::Client;

use crate::contracts::{ForgeInfo, ForgeProvider};
use crate::error::AppError;

pub const USER_AGENT: &str = concat!("repo-observatory-remote/", env!("CARGO_PKG_VERSION"));

#[derive(Debug, Clone)]
pub enum ForgeCallError {
    Auth(String),
    Connectivity(String),
    RateLimit(String),
    Repo(String),
}

impl ForgeCallError {
    pub fn message(&self) -> &str {
        match self {
            Self::Auth(m) | Self::Connectivity(m) | Self::RateLimit(m) | Self::Repo(m) => m,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ForgeTarget {
    pub repository_id: String,
    pub project_path: String,
    pub default_branch_hint: Option<String>,
    pub current_branch: Option<String>,
    pub previous_etag: Option<String>,
}

#[derive(Debug, Clone)]
pub enum ForgeSyncOutcome {
    Updated(Box<ForgeInfo>),
    NotModified,
    Error(ForgeCallError),
}

/// Builds an HTTP client configured with OS native TLS root certificates (supporting macOS
/// Keychain, Windows Cert Store, and Linux system CAs for self-hosted/intranet forges).
pub fn build_http_client(timeout: Duration) -> Result<Client, AppError> {
    Client::builder()
        .user_agent(USER_AGENT)
        .timeout(timeout)
        .connect_timeout(Duration::from_secs(8))
        .build()
        .map_err(|e| AppError::Forge(format!("Failed to initialize HTTP client: {e}")))
}

pub fn percent_encode_path(input: &str) -> String {
    let mut out = String::with_capacity(input.len() + 16);
    for byte in input.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char);
            }
            _ => {
                use std::fmt::Write as _;
                let _ = write!(&mut out, "%{byte:02X}");
            }
        }
    }
    out
}

pub fn classify_http_status(
    status: reqwest::StatusCode,
    provider: ForgeProvider,
) -> ForgeCallError {
    let label = provider.as_str();
    match status.as_u16() {
        401 => ForgeCallError::Auth(format!("{label} returned 401 Unauthorized")),
        403 => ForgeCallError::RateLimit(format!("{label} returned 403 Forbidden / rate limited")),
        404 => ForgeCallError::Repo(format!("{label} project not found (404)")),
        429 => ForgeCallError::RateLimit(format!("{label} rate limit exceeded (429)")),
        500..=599 => {
            ForgeCallError::Connectivity(format!("{label} server error ({})", status.as_u16()))
        }
        code => ForgeCallError::Repo(format!("{label} HTTP error ({code})")),
    }
}

pub fn classify_reqwest_error(err: &reqwest::Error, provider: ForgeProvider) -> ForgeCallError {
    let label = provider.as_str();
    if err.is_timeout() {
        ForgeCallError::Connectivity(format!("{label} request timed out"))
    } else if err.is_connect() {
        ForgeCallError::Connectivity(format!("{label} connection failed"))
    } else {
        ForgeCallError::Connectivity(format!("{label} network error"))
    }
}

pub fn short_sha(sha: &str) -> String {
    sha.chars().take(8).collect()
}

pub fn truncate_subject(raw: &str) -> String {
    let first_line = raw.lines().next().unwrap_or("").trim();
    if first_line.chars().count() <= 160 {
        first_line.to_string()
    } else {
        let truncated: String = first_line.chars().take(157).collect();
        format!("{truncated}...")
    }
}
