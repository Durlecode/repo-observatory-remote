use std::fs;
use std::path::Path;
use std::process::Command;
use std::time::Duration;

use repo_observatory_remote::cache::load_snapshot;
use repo_observatory_remote::contracts::{FetchStatus, RemoteConfig};
use repo_observatory_remote::discovery::{discover_workspace, TargetFilter};
use repo_observatory_remote::engine::{read_status, run_fetch, run_probe, run_refresh};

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
    let status = read_status(&ctx, true, false, false);
    assert!(status.snapshot_present);
    assert_eq!(status.total, 1);
    assert_eq!(status.repositories[0].name, "gamma");
    assert_eq!(
        status.repositories[0].fetch.as_ref().map(|f| f.status),
        Some(FetchStatus::SkippedLocked)
    );

    // Refresh with a 60s min-age TTL must skip all 3 freshly probed repositories (zero redundant probes).
    let fresh_refresh = run_refresh(&ctx, &cfg, Duration::from_secs(60), false, true)
        .await
        .unwrap();
    assert_eq!(fresh_refresh.total, 3);
    assert_eq!(fresh_refresh.skipped_fresh_probe, 3);
    assert_eq!(fresh_refresh.probe.probed, 0);
}
