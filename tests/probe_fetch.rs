use std::fs;
use std::path::Path;
use std::process::Command;
use std::time::Duration;

use repo_observatory_remote::cache::{load_snapshot, save_snapshot_atomic};
use repo_observatory_remote::contracts::{FetchStatus, RemoteConfig};
use repo_observatory_remote::discovery::{discover_workspace, TargetFilter};
use repo_observatory_remote::engine::{
    read_status, run_fetch, run_probe, run_refresh, RefreshPolicy, StatusFilter,
};
use repo_observatory_remote::events::{
    read_changes, ChangesFilter, EventSeverity, RemoteEventKind,
};

fn git(dir: &Path, args: &[&str]) {
    let status = Command::new("git")
        .current_dir(dir)
        .args(args)
        .env("GIT_AUTHOR_NAME", "Test")
        .env("GIT_AUTHOR_EMAIL", "test@example.com")
        .env("GIT_COMMITTER_NAME", "Test")
        .env("GIT_COMMITTER_EMAIL", "test@example.com")
        .status()
        .expect("spawn git");
    assert!(status.success(), "git {args:?} failed in {}", dir.display());
}

fn setup_repo_with_bare_remote(
    workspace: &Path,
    remotes_dir: &Path,
    name: &str,
) -> (std::path::PathBuf, std::path::PathBuf) {
    let bare = remotes_dir.join(format!("{name}.git"));
    fs::create_dir_all(&bare).unwrap();
    git(&bare, &["init", "--bare", "-b", "main"]);

    let repo = workspace.join(name);
    fs::create_dir_all(&repo).unwrap();
    git(&repo, &["init", "-b", "main"]);
    fs::write(repo.join("README.md"), format!("# {name}\n")).unwrap();
    git(&repo, &["add", "."]);
    git(&repo, &["commit", "-m", "init"]);
    git(&repo, &["remote", "add", "origin", bare.to_str().unwrap()]);
    git(&repo, &["push", "-u", "origin", "main"]);

    (repo, bare)
}

fn push_external_commit(bare: &Path, work_tmp: &Path, file: &str, msg: &str) {
    let clone = work_tmp.join(format!("ext-{file}"));
    git(
        work_tmp,
        &["clone", bare.to_str().unwrap(), clone.to_str().unwrap()],
    );
    fs::write(clone.join(file), format!("{msg}\n")).unwrap();
    git(&clone, &["add", "."]);
    git(&clone, &["commit", "-m", msg]);
    git(&clone, &["push", "origin", "main"]);
}

#[tokio::test]
async fn probe_detects_drift_without_writing_git_and_fetch_drifted_updates_only_drifted() {
    let tmp = tempfile::tempdir().unwrap();
    let workspace = tmp.path().join("workspace");
    let remotes = tmp.path().join("remotes");
    let external = tmp.path().join("external");
    let data_dir = tmp.path().join("appdata");
    fs::create_dir_all(&workspace).unwrap();
    fs::create_dir_all(&remotes).unwrap();
    fs::create_dir_all(&external).unwrap();
    fs::create_dir_all(&data_dir).unwrap();

    let (repo_clean, _bare_clean) = setup_repo_with_bare_remote(&workspace, &remotes, "alpha");
    let (repo_drifted, bare_drifted) = setup_repo_with_bare_remote(&workspace, &remotes, "beta");
    let (repo_locked, bare_locked) = setup_repo_with_bare_remote(&workspace, &remotes, "gamma");

    // Advance origin/main externally for beta and gamma.
    push_external_commit(&bare_drifted, &external, "beta.txt", "remote update beta");
    push_external_commit(&bare_locked, &external, "gamma.txt", "remote update gamma");

    // Create an active index.lock in gamma to verify fetch safely skips locked repositories.
    fs::write(repo_locked.join(".git").join("index.lock"), b"lock").unwrap();

    let cfg = RemoteConfig::default();
    let ctx = discover_workspace(
        Some(&workspace),
        Some(&data_dir),
        &cfg,
        &TargetFilter::default(),
    )
    .unwrap();
    assert_eq!(ctx.repositories.len(), 3);

    // Record beta's local tracking ref before probe to verify zero-write guarantee.
    let beta_ref_path = repo_drifted.join(".git/refs/remotes/origin/main");
    let before_probe_sha = fs::read_to_string(&beta_ref_path).unwrap();

    let probe = run_probe(&ctx, &cfg, true).await.unwrap();
    assert_eq!(probe.total, 3);
    assert_eq!(probe.probed, 3);
    assert_eq!(probe.drifted, 2);
    assert_eq!(probe.errors, 0);

    // Verify probe wrote nothing into .git/refs/remotes/origin/main.
    let after_probe_sha = fs::read_to_string(&beta_ref_path).unwrap();
    assert_eq!(before_probe_sha, after_probe_sha);

    // Fetch only drifted repositories: alpha should not be fetched, beta should update, gamma should skip locked.
    let fetch = run_fetch(&ctx, &cfg, true, true).await.unwrap();
    assert_eq!(fetch.total, 2);
    assert_eq!(fetch.updated, 1);
    assert_eq!(fetch.skipped_locked, 1);
    assert_eq!(fetch.failed, 0);

    let after_fetch_sha = fs::read_to_string(&beta_ref_path).unwrap();
    assert_ne!(before_probe_sha, after_fetch_sha);

    // Beta's working tree must remain untouched (no pull/merge occurred).
    assert!(!repo_drifted.join("beta.txt").exists());
    // Alpha was clean and not in fetch targets.
    assert!(repo_clean.join("README.md").exists());

    // Re-probing now should show only gamma still drifted (since gamma was locked).
    let probe_after = run_probe(&ctx, &cfg, true).await.unwrap();
    assert_eq!(probe_after.drifted, 1);

    // Verify remote-snapshot.json exists and offline status reads it cleanly.
    assert!(load_snapshot(&data_dir).is_some());
    let status = read_status(
        &ctx,
        &StatusFilter {
            only_drifted: true,
            ..StatusFilter::default()
        },
    );
    assert!(status.snapshot_present);
    assert_eq!(status.total, 1);
    assert_eq!(status.repositories[0].name, "gamma");
    assert_eq!(
        status.repositories[0].fetch.as_ref().map(|f| f.status),
        Some(FetchStatus::SkippedLocked)
    );

    // Refresh with a 60s min-age TTL must skip all 3 freshly probed repositories (zero redundant probes).
    let fresh_refresh = run_refresh(
        &ctx,
        &cfg,
        RefreshPolicy::Fixed(Duration::from_secs(60)),
        false,
        true,
    )
    .await
    .unwrap();
    assert_eq!(fresh_refresh.total, 3);
    assert_eq!(fresh_refresh.skipped_fresh_probe, 3);
    assert_eq!(fresh_refresh.probe.probed, 0);
}

#[tokio::test]
async fn smart_refresh_applies_tiered_ttls_for_hot_warm_and_cold_repos() {
    let tmp = tempfile::tempdir().unwrap();
    let workspace = tmp.path().join("workspace");
    let remotes = tmp.path().join("remotes");
    let data_dir = tmp.path().join("appdata");
    fs::create_dir_all(&workspace).unwrap();
    fs::create_dir_all(&remotes).unwrap();
    fs::create_dir_all(&data_dir).unwrap();

    let (repo_hot, _) = setup_repo_with_bare_remote(&workspace, &remotes, "hot-repo");
    let (repo_warm, _) = setup_repo_with_bare_remote(&workspace, &remotes, "warm-repo");
    let (_repo_cold, _) = setup_repo_with_bare_remote(&workspace, &remotes, "cold-repo");

    // Put warm-repo on an agent/* branch so it classifies as Warm (15m TTL).
    git(&repo_warm, &["checkout", "-b", "agent/smart-test"]);

    // Pin hot-repo in settings.json so it classifies as Hot (5m TTL).
    let hot_canon = repo_observatory_remote::discovery::canonicalize_path(&repo_hot).unwrap();
    let hot_id = repo_observatory_remote::discovery::repository_id(&hot_canon);
    let settings = serde_json::json!({
        "root": workspace.to_str().unwrap(),
        "pinnedRepos": [hot_id],
        "excludedFolders": [],
        "repoGroups": []
    });
    fs::write(
        data_dir.join("settings.json"),
        serde_json::to_vec_pretty(&settings).unwrap(),
    )
    .unwrap();

    let cfg = RemoteConfig::default();
    let ctx = discover_workspace(None, Some(&data_dir), &cfg, &TargetFilter::default()).unwrap();
    assert_eq!(ctx.repositories.len(), 3);

    // Initial smart refresh probes all 3 repositories (no cached snapshot yet).
    let first = run_refresh(&ctx, &cfg, RefreshPolicy::Smart, false, true)
        .await
        .unwrap();
    assert!(first.smart);
    assert_eq!(first.probe.probed, 3);
    let tiers_first = first.tiers.as_ref().unwrap();
    assert_eq!(tiers_first.hot.total, 1);
    assert_eq!(tiers_first.warm.total, 1);
    assert_eq!(tiers_first.cold.total, 1);

    // Backdate cached probe timestamps to 10 minutes ago:
    // - Hot (5m TTL) is STALE -> must be re-probed
    // - Warm (15m TTL) is FRESH -> must be skipped
    // - Cold (2h TTL) is FRESH -> must be skipped
    let mut snap = load_snapshot(&data_dir).unwrap();
    let ten_min_ago = (chrono::Utc::now() - chrono::Duration::minutes(10))
        .format("%Y-%m-%dT%H:%M:%S%.3fZ")
        .to_string();
    for entry in snap.repositories.values_mut() {
        if let Some(ref mut p) = entry.probe {
            p.checked_at = ten_min_ago.clone();
        }
    }
    save_snapshot_atomic(&data_dir, &snap).unwrap();

    let second = run_refresh(&ctx, &cfg, RefreshPolicy::Smart, false, true)
        .await
        .unwrap();
    assert_eq!(second.probe.probed, 1);
    assert_eq!(second.skipped_fresh_probe, 2);
    let tiers_second = second.tiers.as_ref().unwrap();
    assert_eq!(tiers_second.hot.probed, 1);
    assert_eq!(tiers_second.hot.skipped_fresh_probe, 0);
    assert_eq!(tiers_second.warm.probed, 0);
    assert_eq!(tiers_second.warm.skipped_fresh_probe, 1);
    assert_eq!(tiers_second.cold.probed, 0);
    assert_eq!(tiers_second.cold.skipped_fresh_probe, 1);
}

#[tokio::test]
async fn probe_detects_remote_submodule_drift_and_records_transition_events() {
    let tmp = tempfile::tempdir().unwrap();
    let workspace = tmp.path().join("workspace");
    let remotes = tmp.path().join("remotes");
    let external = tmp.path().join("external");
    let data_dir = tmp.path().join("appdata");
    fs::create_dir_all(&workspace).unwrap();
    fs::create_dir_all(&remotes).unwrap();
    fs::create_dir_all(&external).unwrap();
    fs::create_dir_all(&data_dir).unwrap();

    // Shared white-label core repo + bare remote.
    let (_socle_seed, bare_socle) = setup_repo_with_bare_remote(&external, &remotes, "socle");

    // Consumer app repo + bare remote.
    let (repo_app, _bare_app) = setup_repo_with_bare_remote(&workspace, &remotes, "client-app");

    // Add `socle` as a submodule at `libs/socle` using a relative URL (`../socle.git`) to verify
    // relative `.gitmodules` URL resolution against the parent remote.
    git(
        &repo_app,
        &[
            "-c",
            "protocol.file.allow=always",
            "submodule",
            "add",
            "-b",
            "main",
            "../socle.git",
            "libs/socle",
        ],
    );
    git(&repo_app, &["commit", "-m", "chore: pin socle submodule"]);
    git(&repo_app, &["push", "origin", "main"]);

    let cfg = RemoteConfig::default();
    let ctx = discover_workspace(
        Some(&workspace),
        Some(&data_dir),
        &cfg,
        &TargetFilter::default(),
    )
    .unwrap();
    assert_eq!(ctx.repositories.len(), 1);

    // First probe: submodule is up to date; cold cache emits zero transition events.
    let first = run_probe(&ctx, &cfg, true).await.unwrap();
    assert_eq!(first.probed, 1);
    assert_eq!(first.submodules_drifted, 0);
    assert!(first.new_events.is_empty());
    let first_subs = &first.repositories[0].probe.as_ref().unwrap().submodules;
    assert_eq!(first_subs.len(), 1);
    assert_eq!(first_subs[0].path, "libs/socle");
    assert!(!first_subs[0].drifted);
    assert_eq!(first_subs[0].pinned_sha, first_subs[0].remote_sha);

    // Push an upstream commit to the shared `socle` remote.
    push_external_commit(&bare_socle, &external, "core-update.txt", "feat: new socle");

    // Second probe: consumer repo itself hasn't moved, but its submodule remote moved ahead!
    let second = run_probe(&ctx, &cfg, true).await.unwrap();
    assert_eq!(second.drifted, 0);
    assert_eq!(second.submodules_drifted, 1);
    let second_subs = &second.repositories[0].probe.as_ref().unwrap().submodules;
    assert!(second_subs[0].drifted);
    assert_ne!(second_subs[0].pinned_sha, second_subs[0].remote_sha);
    assert!(second
        .new_events
        .iter()
        .any(|e| e.kind == RemoteEventKind::SubmoduleDrifted));

    // Offline status --submodules-drifted finds `client-app`.
    let status = read_status(
        &ctx,
        &StatusFilter {
            only_submodule_drifted: true,
            ..StatusFilter::default()
        },
    );
    assert_eq!(status.total, 1);
    assert_eq!(status.submodules_drifted, 1);

    // Offline events / changes log recorded the SubmoduleDrifted warning.
    let changes = read_changes(&ctx, &ChangesFilter::default());
    assert!(changes.log_present);
    assert_eq!(changes.total, 1);
    assert_eq!(changes.warning, 1);
    assert_eq!(changes.events[0].kind, RemoteEventKind::SubmoduleDrifted);

    // Severity filtering hides warning when requesting critical only.
    let crit_only = read_changes(
        &ctx,
        &ChangesFilter {
            min_severity: Some(EventSeverity::Critical),
            ..ChangesFilter::default()
        },
    );
    assert_eq!(crit_only.total, 0);
}
