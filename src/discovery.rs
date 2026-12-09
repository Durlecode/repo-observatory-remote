use std::collections::{HashSet, VecDeque};
use std::env;
use std::fs;
use std::path::{Component, Path, PathBuf};

use sha2::{Digest, Sha256};

use crate::contracts::{
    ForgeProvider, ObservatorySettings, RemoteConfig, RepoGroup, APP_IDENTIFIER,
};
use crate::error::AppError;
use crate::remote_url::{parse_remote_url, read_local_git_meta, resolve_host, LocalGitMeta};

const MAX_SETTINGS_BYTES: u64 = 256 * 1024;
const MAX_SCAN_DEPTH: usize = 12;
const MAX_VISITED_DIRECTORIES: usize = 800;
const MAX_ENTRIES_PER_DIRECTORY: usize = 500;
const MAX_REPOSITORIES: usize = 300;

const IGNORED_DIRS: &[&str] = &[
    ".git",
    "node_modules",
    "target",
    ".next",
    "dist",
    "build",
    ".venv",
    ".pnpm-store",
    ".turbo",
    ".cache",
];

#[derive(Debug, Clone, Default)]
pub struct TargetFilter {
    pub repo: Option<String>,
    pub group: Option<String>,
    pub pinned_only: bool,
    pub host: Option<String>,
}

#[derive(Debug, Clone)]
pub struct DiscoveredRepo {
    pub id: String,
    pub name: String,
    pub path: PathBuf,
    pub relative_path: String,
    pub pinned: bool,
    pub in_any_group: bool,
    pub git_meta: LocalGitMeta,
    pub remote_host: Option<String>,
    pub provider: ForgeProvider,
    pub api_url: Option<String>,
    pub project_path: Option<String>,
}

#[derive(Debug, Clone)]
pub struct WorkspaceContext {
    pub data_dir: PathBuf,
    pub root: PathBuf,
    pub settings: ObservatorySettings,
    pub repositories: Vec<DiscoveredRepo>,
    pub warnings: Vec<String>,
}

/// Resolves the shared Repo Observatory AppData directory unless overridden by `--data-dir`.
pub fn resolve_data_dir(override_dir: Option<&Path>) -> Result<PathBuf, AppError> {
    if let Some(dir) = override_dir {
        return Ok(dir.to_path_buf());
    }

    #[cfg(target_os = "macos")]
    {
        let home = env::var_os("HOME")
            .ok_or_else(|| AppError::Config("HOME environment variable is not set".into()))?;
        Ok(PathBuf::from(home)
            .join("Library")
            .join("Application Support")
            .join(APP_IDENTIFIER))
    }

    #[cfg(target_os = "windows")]
    {
        let appdata = env::var_os("APPDATA")
            .ok_or_else(|| AppError::Config("APPDATA environment variable is not set".into()))?;
        Ok(PathBuf::from(appdata).join(APP_IDENTIFIER))
    }

    #[cfg(all(not(target_os = "macos"), not(target_os = "windows")))]
    {
        if let Some(xdg) = env::var_os("XDG_DATA_HOME") {
            return Ok(PathBuf::from(xdg).join(APP_IDENTIFIER));
        }
        let home = env::var_os("HOME")
            .ok_or_else(|| AppError::Config("HOME environment variable is not set".into()))?;
        Ok(PathBuf::from(home)
            .join(".local")
            .join("share")
            .join(APP_IDENTIFIER))
    }
}

/// Loads Repo Observatory's `settings.json` strictly read-only. Returns defaults if absent.
pub fn load_observatory_settings(data_dir: &Path) -> (ObservatorySettings, Vec<String>) {
    let settings_path = data_dir.join("settings.json");
    let mut warnings = Vec::new();
    let Ok(meta) = fs::metadata(&settings_path) else {
        return (ObservatorySettings::default(), warnings);
    };
    if meta.len() > MAX_SETTINGS_BYTES {
        warnings.push("Observatory settings.json exceeds size limit; defaults used".into());
        return (ObservatorySettings::default(), warnings);
    }
    match fs::read_to_string(&settings_path) {
        Ok(raw) => match serde_json::from_str::<ObservatorySettings>(&raw) {
            Ok(settings) => (settings, warnings),
            Err(_) => {
                warnings.push("Observatory settings.json is unreadable; defaults used".into());
                (ObservatorySettings::default(), warnings)
            }
        },
        Err(_) => {
            warnings.push("Unable to read Observatory settings.json; defaults used".into());
            (ObservatorySettings::default(), warnings)
        }
    }
}

/// Stable repository identifier matching Repo Observatory (`git::repository_id`):
/// first 20 lowercase hex characters of SHA-256 over the canonical path string.
pub fn repository_id(canonical_path: &Path) -> String {
    let digest = Sha256::digest(canonical_path.to_string_lossy().as_bytes());
    let mut hex = String::with_capacity(20);
    for byte in &digest[..10] {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{byte:02x}");
    }
    hex
}

pub fn canonicalize_path(path: &Path) -> Result<PathBuf, AppError> {
    let canonical =
        fs::canonicalize(path).map_err(|e| AppError::io("Failed to resolve path", e))?;
    #[cfg(windows)]
    {
        Ok(strip_windows_verbatim(canonical))
    }
    #[cfg(not(windows))]
    {
        Ok(canonical)
    }
}

#[cfg(windows)]
fn strip_windows_verbatim(path: PathBuf) -> PathBuf {
    let Some(raw) = path.to_str() else {
        return path;
    };
    if let Some(rest) = raw.strip_prefix(r"\\?\UNC\") {
        return PathBuf::from(format!(r"\\{rest}"));
    }
    if let Some(rest) = raw.strip_prefix(r"\\?\") {
        let bytes = rest.as_bytes();
        if bytes.len() >= 3 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
            return PathBuf::from(rest);
        }
    }
    path
}

/// Checks whether `candidate` equals `root` or resides strictly inside `root`.
/// On Windows, ASCII path components are compared case-insensitively to match NTFS semantics.
pub fn path_is_within(root: &Path, candidate: &Path) -> bool {
    #[cfg(windows)]
    {
        path_is_within_case_insensitive(root, candidate)
    }
    #[cfg(not(windows))]
    {
        candidate == root || candidate.starts_with(root)
    }
}

/// Checks whether two paths represent the same directory (case-insensitive on Windows).
pub fn paths_equal(left: &Path, right: &Path) -> bool {
    let l = canonicalize_path(left).unwrap_or_else(|_| left.to_path_buf());
    let r = canonicalize_path(right).unwrap_or_else(|_| right.to_path_buf());
    #[cfg(windows)]
    {
        path_is_within_case_insensitive(&l, &r) && path_is_within_case_insensitive(&r, &l)
    }
    #[cfg(not(windows))]
    {
        l == r
    }
}

#[cfg(any(windows, test))]
pub(crate) fn path_is_within_case_insensitive(root: &Path, candidate: &Path) -> bool {
    let mut root_components = root.components();
    let mut candidate_components = candidate.components();
    for root_component in &mut root_components {
        let Some(candidate_component) = candidate_components.next() else {
            return false;
        };
        if !components_eq_ignore_ascii_case(root_component, candidate_component) {
            return false;
        }
    }
    true
}

#[cfg(any(windows, test))]
fn components_eq_ignore_ascii_case(left: Component<'_>, right: Component<'_>) -> bool {
    match (left, right) {
        (Component::RootDir, Component::RootDir)
        | (Component::CurDir, Component::CurDir)
        | (Component::ParentDir, Component::ParentDir) => true,
        (Component::Normal(a), Component::Normal(b)) => a
            .to_string_lossy()
            .eq_ignore_ascii_case(&b.to_string_lossy()),
        (Component::Prefix(a), Component::Prefix(b)) => a
            .as_os_str()
            .to_string_lossy()
            .eq_ignore_ascii_case(&b.as_os_str().to_string_lossy()),
        _ => false,
    }
}

pub fn discover_workspace(
    root_override: Option<&Path>,
    data_dir_override: Option<&Path>,
    remote_config: &RemoteConfig,
    filter: &TargetFilter,
) -> Result<WorkspaceContext, AppError> {
    let data_dir = resolve_data_dir(data_dir_override)?;
    let (settings, mut warnings) = load_observatory_settings(&data_dir);

    let raw_root = match root_override {
        Some(path) => path.to_path_buf(),
        None => match settings.root.as_deref() {
            Some(stored) if !stored.trim().is_empty() => PathBuf::from(stored),
            _ => {
                return Err(AppError::Config(
                    "No workspace root configured; pass --root <DIR> or set a root in Repo Observatory".into(),
                ));
            }
        },
    };

    let root = canonicalize_path(&raw_root)?;
    if !root.is_dir() {
        return Err(AppError::Config("Workspace root is not a directory".into()));
    }

    let exclusions = ExcludedFolders::from_values(&settings.excluded_folders);
    let pinned_set: HashSet<&str> = settings.pinned_repos.iter().map(String::as_str).collect();
    let grouped_relpaths = collect_grouped_relpaths(&settings.repo_groups, &root);

    let candidate_paths: Vec<PathBuf> = if let Some(group_query) = filter.group.as_deref() {
        let group = resolve_group(&settings.repo_groups, &root, group_query)?;
        let mut paths = Vec::new();
        for rel in &group.repos {
            if !is_safe_rel_path(rel) {
                continue;
            }
            let joined = root.join(rel);
            if !joined.exists() || exclusions.matches_path(&root, &joined) {
                continue;
            }
            if let Ok(canon) = canonicalize_path(&joined) {
                if path_is_within(&root, &canon) && canon.join(".git").exists() {
                    paths.push(canon);
                }
            }
        }
        paths
    } else {
        scan_git_repositories(&root, &exclusions, &mut warnings)
    };

    let mut repositories = Vec::with_capacity(candidate_paths.len());
    for repo_path in candidate_paths {
        let Ok(rel) = repo_path.strip_prefix(&root) else {
            continue;
        };
        let relative_path = normalize_rel_path(rel);
        let name = repo_path
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_else(|| relative_path.clone());
        let id = repository_id(&repo_path);
        let pinned = pinned_set.contains(id.as_str());
        let in_any_group = grouped_relpaths.contains(&relative_path);

        let Some(git_meta) = read_local_git_meta(&repo_path) else {
            continue;
        };

        let (remote_host, provider, api_url, project_path) =
            match git_meta.remote_url.as_deref().and_then(parse_remote_url) {
                Some(parsed) => {
                    let resolved = resolve_host(&parsed.host, remote_config);
                    (
                        Some(resolved.host),
                        resolved.provider,
                        resolved.api_url,
                        parsed.project_path,
                    )
                }
                None => (None, ForgeProvider::Git, None, None),
            };

        repositories.push(DiscoveredRepo {
            id,
            name,
            path: repo_path,
            relative_path,
            pinned,
            in_any_group,
            git_meta,
            remote_host,
            provider,
            api_url,
            project_path,
        });
    }

    if filter.pinned_only {
        repositories.retain(|r| r.pinned);
    }

    if let Some(host_filter) = filter.host.as_deref() {
        let needle = host_filter.trim().to_ascii_lowercase();
        repositories.retain(|r| {
            r.remote_host
                .as_deref()
                .is_some_and(|h| h.eq_ignore_ascii_case(&needle))
        });
    }

    if let Some(repo_query) = filter.repo.as_deref() {
        let matched = resolve_single_repo(&repositories, repo_query)?;
        repositories = vec![matched];
    }

    // Tiered ordering: pinned first, then grouped repos, then alphabetical relative path.
    repositories.sort_by(|a, b| {
        b.pinned
            .cmp(&a.pinned)
            .then_with(|| b.in_any_group.cmp(&a.in_any_group))
            .then_with(|| a.relative_path.cmp(&b.relative_path))
    });

    Ok(WorkspaceContext {
        data_dir,
        root,
        settings,
        repositories,
        warnings,
    })
}

fn scan_git_repositories(
    root: &Path,
    exclusions: &ExcludedFolders,
    warnings: &mut Vec<String>,
) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let mut queue = VecDeque::new();
    queue.push_back((root.to_path_buf(), 0usize));
    let mut visited = 0usize;

    while let Some((dir, depth)) = queue.pop_front() {
        if visited >= MAX_VISITED_DIRECTORIES {
            warnings.push("Workspace discovery directory cap reached (800 directories)".into());
            break;
        }
        visited += 1;

        if depth > 0 && dir.join(".git").exists() {
            if let Ok(canon) = canonicalize_path(&dir) {
                if path_is_within(root, &canon) {
                    found.push(canon);
                    if found.len() >= MAX_REPOSITORIES {
                        warnings.push("Workspace discovery repository cap reached (300)".into());
                        break;
                    }
                    continue;
                }
            }
        }

        if depth >= MAX_SCAN_DEPTH {
            continue;
        }

        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        let mut child_dirs = Vec::new();
        for (idx, entry) in entries.enumerate() {
            if idx >= MAX_ENTRIES_PER_DIRECTORY {
                break;
            }
            let Ok(entry) = entry else {
                continue;
            };
            let Ok(ft) = entry.file_type() else {
                continue;
            };
            if ft.is_symlink() || !ft.is_dir() {
                continue;
            }
            let name = entry.file_name();
            let name_str = name.to_string_lossy();
            if IGNORED_DIRS.contains(&name_str.as_ref()) {
                continue;
            }
            let child_path = entry.path();
            if exclusions.matches_path(root, &child_path) {
                continue;
            }
            child_dirs.push(child_path);
        }
        child_dirs.sort();
        for child in child_dirs {
            queue.push_back((child, depth + 1));
        }
    }

    found
}

fn resolve_group<'a>(
    groups: &'a [RepoGroup],
    root: &Path,
    query: &str,
) -> Result<&'a RepoGroup, AppError> {
    if query.chars().any(char::is_control) || query.chars().count() > 128 {
        return Err(AppError::Usage(
            "Invalid repository group identifier".into(),
        ));
    }
    let trimmed = query.trim();
    if trimmed.is_empty() {
        return Err(AppError::Usage(
            "Repository group name cannot be empty".into(),
        ));
    }

    let matching_root: Vec<&RepoGroup> = groups
        .iter()
        .filter(|g| paths_equal(Path::new(&g.root), root))
        .collect();

    if let Some(by_id) = matching_root.iter().find(|g| g.id == trimmed) {
        return Ok(*by_id);
    }
    let by_name: Vec<&RepoGroup> = matching_root
        .iter()
        .copied()
        .filter(|g| g.name.eq_ignore_ascii_case(trimmed))
        .collect();
    if by_name.len() == 1 {
        return Ok(by_name[0]);
    }
    Err(AppError::NotFound(
        "Unknown repository group for this workspace root".into(),
    ))
}

fn resolve_single_repo(repos: &[DiscoveredRepo], query: &str) -> Result<DiscoveredRepo, AppError> {
    let trimmed = query.trim();
    if trimmed.is_empty() {
        return Err(AppError::Usage(
            "Repository selector cannot be empty".into(),
        ));
    }
    if let Some(by_id) = repos.iter().find(|r| r.id == trimmed) {
        return Ok(by_id.clone());
    }
    let normalized = trimmed
        .strip_prefix("./")
        .unwrap_or(trimmed)
        .replace('\\', "/");
    if let Some(by_rel) = repos.iter().find(|r| r.relative_path == normalized) {
        return Ok(by_rel.clone());
    }
    let exact: Vec<&DiscoveredRepo> = repos.iter().filter(|r| r.name == trimmed).collect();
    if exact.len() == 1 {
        return Ok(exact[0].clone());
    }
    if exact.len() > 1 {
        return Err(AppError::Usage(
            "Repository name is ambiguous; pass its relative path or 20-hex id".into(),
        ));
    }
    let ci: Vec<&DiscoveredRepo> = repos
        .iter()
        .filter(|r| r.name.eq_ignore_ascii_case(trimmed))
        .collect();
    if ci.len() == 1 {
        return Ok(ci[0].clone());
    }
    if ci.len() > 1 {
        return Err(AppError::Usage(
            "Repository name is ambiguous; pass its relative path or 20-hex id".into(),
        ));
    }
    Err(AppError::NotFound(
        "Repository not found in workspace".into(),
    ))
}

fn collect_grouped_relpaths(groups: &[RepoGroup], root: &Path) -> HashSet<String> {
    let mut out = HashSet::new();
    for group in groups {
        if paths_equal(Path::new(&group.root), root) {
            for rel in &group.repos {
                out.insert(rel.clone());
            }
        }
    }
    out
}

fn normalize_rel_path(rel: &Path) -> String {
    rel.components()
        .filter_map(|c| match c {
            Component::Normal(os) => Some(os.to_string_lossy().into_owned()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("/")
}

fn is_safe_rel_path(value: &str) -> bool {
    !value.is_empty()
        && !value.starts_with('/')
        && !value.contains('\\')
        && !value.chars().any(char::is_control)
        && value
            .split('/')
            .all(|c| !c.is_empty() && c != "." && c != "..")
}

#[derive(Default)]
struct ExcludedFolders {
    names: HashSet<String>,
    paths: Vec<Vec<String>>,
}

impl ExcludedFolders {
    fn from_values(values: &[String]) -> Self {
        let mut names = HashSet::new();
        let mut paths = Vec::new();
        for value in values {
            if !is_safe_rel_path(value) {
                continue;
            }
            if value.contains('/') {
                paths.push(value.split('/').map(ToString::to_string).collect());
            } else {
                names.insert(value.clone());
            }
        }
        Self { names, paths }
    }

    fn matches_path(&self, root: &Path, path: &Path) -> bool {
        let Ok(rel) = path.strip_prefix(root) else {
            return false;
        };
        let components: Vec<String> = rel
            .components()
            .filter_map(|c| match c {
                Component::Normal(os) => Some(os.to_string_lossy().into_owned()),
                _ => None,
            })
            .collect();
        if components.is_empty() {
            return false;
        }
        if components.iter().any(|c| self.names.contains(c)) {
            return true;
        }
        self.paths.iter().any(|prefix| {
            components.len() >= prefix.len() && components[..prefix.len()] == prefix[..]
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repository_id_is_20_lowercase_hex_chars() {
        let id = repository_id(Path::new("/workspace/sample-project"));
        assert_eq!(id.len(), 20);
        assert!(id
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()));
    }

    #[test]
    fn case_insensitive_containment_matches_mixed_case_segments() {
        assert!(path_is_within_case_insensitive(
            Path::new("/Workspace/Projects"),
            Path::new("/workspace/projects/demo")
        ));
        assert!(!path_is_within_case_insensitive(
            Path::new("/Workspace/Projects"),
            Path::new("/workspace/other/demo")
        ));
    }
}
