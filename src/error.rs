use std::fmt;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AppError {
    Usage(String),
    Config(String),
    Io(String),
    Git(String),
    Forge(String),
    NotFound(String),
}

impl AppError {
    pub fn exit_code(&self) -> i32 {
        match self {
            Self::Usage(_) => 2,
            _ => 1,
        }
    }

    pub fn io(context: &str, err: impl fmt::Display) -> Self {
        Self::Io(sanitize_message(&format!("{context}: {err}")))
    }

    pub fn git(context: &str, detail: &str) -> Self {
        Self::Git(sanitize_message(&format!("{context}: {detail}")))
    }

    pub fn forge(context: &str, detail: &str) -> Self {
        Self::Forge(sanitize_message(&format!("{context}: {detail}")))
    }
}

impl fmt::Display for AppError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Usage(msg)
            | Self::Config(msg)
            | Self::Io(msg)
            | Self::Git(msg)
            | Self::Forge(msg)
            | Self::NotFound(msg) => f.write_str(msg),
        }
    }
}

impl std::error::Error for AppError {}

/// Strips embedded URL userinfo credentials, normalizes whitespace/control characters, and bounds
/// error string length so tokens or noisy outputs never leak across CLI or cache boundaries.
pub fn sanitize_message(raw: &str) -> String {
    let scrubbed = scrub_url_credentials(raw);
    let mut out = String::with_capacity(scrubbed.len().min(320));
    let mut prev_space = false;
    for ch in scrubbed.chars() {
        let mapped = if ch.is_control() { ' ' } else { ch };
        if mapped.is_whitespace() {
            if !prev_space && !out.is_empty() {
                out.push(' ');
                prev_space = true;
            }
        } else {
            out.push(mapped);
            prev_space = false;
        }
        if out.len() >= 320 {
            out.push_str("...");
            break;
        }
    }
    out.trim_end().to_string()
}

fn scrub_url_credentials(input: &str) -> String {
    let mut result = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(scheme_pos) = find_http_or_ssh_scheme(rest) {
        let after_scheme = scheme_pos.1;
        result.push_str(&rest[..after_scheme]);
        rest = &rest[after_scheme..];

        let authority_end = rest
            .find(|c: char| c == '/' || c.is_whitespace() || c == '\'' || c == '"')
            .unwrap_or(rest.len());
        let authority = &rest[..authority_end];
        if let Some(at_idx) = authority.rfind('@') {
            result.push_str("***@");
            result.push_str(&authority[at_idx + 1..]);
        } else {
            result.push_str(authority);
        }
        rest = &rest[authority_end..];
    }
    result.push_str(rest);
    result
}

fn find_http_or_ssh_scheme(input: &str) -> Option<(usize, usize)> {
    let schemes = ["https://", "http://", "ssh://"];
    schemes
        .iter()
        .filter_map(|scheme| input.find(scheme).map(|pos| (pos, pos + scheme.len())))
        .min_by_key(|(pos, _)| *pos)
}

#[cfg(test)]
mod tests {
    use super::sanitize_message;

    #[test]
    fn scrubs_embedded_credentials_and_controls() {
        let raw = "fatal: failed https://oauth2:glpat-secret123@gitlab.example.com/org/repo.git\n\tauth error";
        let sanitized = sanitize_message(raw);
        assert!(!sanitized.contains("glpat-secret123"));
        assert!(!sanitized.contains("oauth2:"));
        assert!(sanitized.contains("https://***@gitlab.example.com/org/repo.git"));
        assert!(!sanitized.contains('\n'));
    }
}
