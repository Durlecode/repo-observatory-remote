use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use repo_observatory_remote::cache::load_remote_config;
use repo_observatory_remote::contracts::{CiState, FetchStatus, HostStatus};
use repo_observatory_remote::discovery::{discover_workspace, resolve_data_dir, TargetFilter};
use repo_observatory_remote::engine::{
    list_hosts, parse_duration_spec, read_status, run_fetch, run_probe, run_refresh, run_sync,
    FetchReport, HostsReport, ProbeReport, RefreshReport, StatusReport, SyncReport,
};
use repo_observatory_remote::error::AppError;
use repo_observatory_remote::mcp::serve_stdio;

const VERSION: &str = env!("CARGO_PKG_VERSION");

#[derive(Default)]
struct CommonOpts {
    root: Option<PathBuf>,
    data_dir: Option<PathBuf>,
    group: Option<String>,
    repo: Option<String>,
    host: Option<String>,
    pinned_only: bool,
    json: bool,
    no_cache: bool,
}

enum CommandAction {
    Help,
    Version,
    Hosts(CommonOpts),
    Probe(CommonOpts),
    Fetch {
        common: CommonOpts,
        drifted_only: bool,
    },
    Sync(CommonOpts),
    Refresh {
        common: CommonOpts,
        min_age: Duration,
        fetch_drifted: bool,
    },
    Status {
        common: CommonOpts,
        only_drifted: bool,
        only_open_mrs: bool,
        only_ci_failed: bool,
    },
    Mcp {
        data_dir: Option<PathBuf>,
    },
}

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let action = match parse_args(&args) {
        Ok(action) => action,
        Err(err) => {
            eprintln!("error: {err}\n");
            eprintln!("{}", short_usage());
            return ExitCode::from(err.exit_code() as u8);
        }
    };

    match execute(action).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::from(err.exit_code() as u8)
        }
    }
}

async fn execute(action: CommandAction) -> Result<(), AppError> {
    match action {
        CommandAction::Help => {
            println!("{}", full_help());
            Ok(())
        }
        CommandAction::Version => {
            println!("repo-observatory-remote {VERSION}");
            Ok(())
        }
        CommandAction::Hosts(common) => {
            let (ctx, cfg) = build_context(&common)?;
            let report = list_hosts(&ctx, &cfg).await;
            if common.json {
                print_json(&report)?;
            } else {
                print_hosts_human(&report);
            }
            Ok(())
        }
        CommandAction::Probe(common) => {
            let (ctx, cfg) = build_context(&common)?;
            let report = run_probe(&ctx, &cfg, !common.no_cache).await?;
            if common.json {
                print_json(&report)?;
            } else {
                print_probe_human(&report);
            }
            Ok(())
        }
        CommandAction::Fetch {
            common,
            drifted_only,
        } => {
            let (ctx, cfg) = build_context(&common)?;
            let report = run_fetch(&ctx, &cfg, drifted_only, !common.no_cache).await?;
            if common.json {
                print_json(&report)?;
            } else {
                print_fetch_human(&report);
            }
            Ok(())
        }
        CommandAction::Sync(common) => {
            let (ctx, cfg) = build_context(&common)?;
            let report = run_sync(&ctx, &cfg, !common.no_cache).await?;
            if common.json {
                print_json(&report)?;
            } else {
                print_sync_human(&report);
            }
            Ok(())
        }
        CommandAction::Refresh {
            common,
            min_age,
            fetch_drifted,
        } => {
            let (ctx, cfg) = build_context(&common)?;
            let report = run_refresh(&ctx, &cfg, min_age, fetch_drifted, !common.no_cache).await?;
            if common.json {
                print_json(&report)?;
            } else {
                print_refresh_human(&report);
            }
            Ok(())
        }
        CommandAction::Status {
            common,
            only_drifted,
            only_open_mrs,
            only_ci_failed,
        } => {
            let (ctx, _cfg) = build_context(&common)?;
            let report = read_status(&ctx, only_drifted, only_open_mrs, only_ci_failed);
            if common.json {
                print_json(&report)?;
            } else {
                print_status_human(&report);
            }
            Ok(())
        }
        CommandAction::Mcp { data_dir } => serve_stdio(data_dir).await,
    }
}

fn build_context(
    common: &CommonOpts,
) -> Result<
    (
        repo_observatory_remote::discovery::WorkspaceContext,
        repo_observatory_remote::contracts::RemoteConfig,
    ),
    AppError,
> {
    let data_dir = resolve_data_dir(common.data_dir.as_deref())?;
    let cfg = load_remote_config(&data_dir)?;
    let filter = TargetFilter {
        repo: common.repo.clone(),
        group: common.group.clone(),
        pinned_only: common.pinned_only,
        host: common.host.clone(),
    };
    let ctx = discover_workspace(common.root.as_deref(), Some(&data_dir), &cfg, &filter)?;
    Ok((ctx, cfg))
}

fn parse_args(args: &[String]) -> Result<CommandAction, AppError> {
    let Some(first) = args.first() else {
        return Ok(CommandAction::Help);
    };
    match first.as_str() {
        "-h" | "--help" | "help" => return Ok(CommandAction::Help),
        "-V" | "--version" => return Ok(CommandAction::Version),
        _ => {}
    }

    let sub = first.as_str();
    let rest = &args[1..];
    if sub == "mcp" {
        let mut data_dir = None;
        let mut i = 0;
        while i < rest.len() {
            match rest[i].as_str() {
                "-h" | "--help" => return Ok(CommandAction::Help),
                "--data-dir" => {
                    data_dir = Some(PathBuf::from(next_value(rest, &mut i, "--data-dir")?));
                }
                other => {
                    return Err(AppError::Usage(format!(
                        "Unknown argument '{other}' for 'mcp'"
                    )));
                }
            }
            i += 1;
        }
        return Ok(CommandAction::Mcp { data_dir });
    }

    let mut common = CommonOpts::default();
    let mut drifted_only = false;
    let mut only_drifted = false;
    let mut only_open_mrs = false;
    let mut only_ci_failed = false;
    let mut min_age = Duration::from_secs(0);
    let mut fetch_drifted = false;

    let mut i = 0;
    while i < rest.len() {
        let arg = rest[i].as_str();
        match arg {
            "-h" | "--help" => return Ok(CommandAction::Help),
            "--root" => {
                common.root = Some(PathBuf::from(next_value(rest, &mut i, "--root")?));
            }
            "--data-dir" => {
                common.data_dir = Some(PathBuf::from(next_value(rest, &mut i, "--data-dir")?));
            }
            "--group" => {
                common.group = Some(next_value(rest, &mut i, "--group")?);
            }
            "--repo" => {
                common.repo = Some(next_value(rest, &mut i, "--repo")?);
            }
            "--host" => {
                common.host = Some(next_value(rest, &mut i, "--host")?);
            }
            "--pinned" => common.pinned_only = true,
            "--json" => common.json = true,
            "--no-cache" => common.no_cache = true,
            "--drifted" => match sub {
                "fetch" => drifted_only = true,
                "status" => only_drifted = true,
                _ => {
                    return Err(AppError::Usage(format!(
                        "--drifted is not valid for '{sub}'"
                    )))
                }
            },
            "--open-mrs" | "--open-prs" => {
                if sub == "status" {
                    only_open_mrs = true;
                } else {
                    return Err(AppError::Usage(format!("{arg} is only valid for 'status'")));
                }
            }
            "--ci-failed" => {
                if sub == "status" {
                    only_ci_failed = true;
                } else {
                    return Err(AppError::Usage(format!("{arg} is only valid for 'status'")));
                }
            }
            "--min-age" => {
                if sub == "refresh" {
                    let raw = next_value(rest, &mut i, "--min-age")?;
                    min_age = parse_duration_spec(&raw)?;
                } else {
                    return Err(AppError::Usage(
                        "--min-age is only valid for 'refresh'".into(),
                    ));
                }
            }
            "--fetch-drifted" => {
                if sub == "refresh" {
                    fetch_drifted = true;
                } else {
                    return Err(AppError::Usage(
                        "--fetch-drifted is only valid for 'refresh'".into(),
                    ));
                }
            }
            "--all" => {}
            other => {
                return Err(AppError::Usage(format!(
                    "Unknown argument '{other}' for '{sub}'"
                )));
            }
        }
        i += 1;
    }

    match sub {
        "hosts" => Ok(CommandAction::Hosts(common)),
        "probe" => Ok(CommandAction::Probe(common)),
        "fetch" => Ok(CommandAction::Fetch {
            common,
            drifted_only,
        }),
        "sync" => Ok(CommandAction::Sync(common)),
        "refresh" => Ok(CommandAction::Refresh {
            common,
            min_age,
            fetch_drifted,
        }),
        "status" => Ok(CommandAction::Status {
            common,
            only_drifted,
            only_open_mrs,
            only_ci_failed,
        }),
        other => Err(AppError::Usage(format!("Unknown subcommand '{other}'"))),
    }
}

fn next_value(args: &[String], index: &mut usize, flag: &str) -> Result<String, AppError> {
    *index += 1;
    args.get(*index)
        .cloned()
        .ok_or_else(|| AppError::Usage(format!("Missing value for {flag}")))
}

fn print_json<T: serde::Serialize>(value: &T) -> Result<(), AppError> {
    let text = serde_json::to_string_pretty(value)
        .map_err(|e| AppError::Io(format!("Failed to serialize JSON output: {e}")))?;
    println!("{text}");
    Ok(())
}

fn print_hosts_human(report: &HostsReport) {
    println!(
        "Workspace: {} ({} repos, {} without remote)",
        report.root, report.total_repositories, report.without_remote
    );
    if report.hosts.is_empty() {
        println!("No remote hosts detected.");
        return;
    }
    println!();
    for h in &report.hosts {
        let auth = if h.auth_available { "ready" } else { "missing" };
        let api = h.api_url.as_deref().unwrap_or("-");
        println!(
            "  {:<26} {:<7} {:>3} repos  auth={:<7} ({})  concurrency={}  api={}",
            h.host,
            h.provider.as_str(),
            h.repo_count,
            auth,
            h.auth_source,
            h.max_concurrency,
            api
        );
    }
}

fn print_probe_human(report: &ProbeReport) {
    println!(
        "Probe: {} total | {} probed | {} drifted | {} upstream-gone | {} no-remote | {} errors",
        report.total,
        report.probed,
        report.drifted,
        report.upstream_gone,
        report.skipped_no_remote,
        report.errors
    );
    print_host_warnings(&report.hosts);
    for r in &report.repositories {
        if let Some(ref p) = r.probe {
            if p.drifted || p.upstream_gone {
                let mut tags = Vec::new();
                if p.drifted {
                    tags.push("DRIFTED");
                }
                if p.upstream_gone {
                    tags.push("UPSTREAM_GONE");
                }
                let branch = p.default_branch.as_deref().unwrap_or("-");
                let tag = p.latest_tag.as_deref().unwrap_or("-");
                println!(
                    "  {:<28} [{}]  default={}  branches={}  latest_tag={}",
                    r.relative_path,
                    tags.join(","),
                    branch,
                    p.remote_branch_count,
                    tag
                );
            }
        } else if let Some(ref err) = r.error {
            println!("  {:<28} [ERROR] {}", r.relative_path, err);
        }
    }
}

fn print_fetch_human(report: &FetchReport) {
    println!(
        "Fetch{}: {} target | {} updated | {} up-to-date | {} locked | {} unreachable | {} failed",
        if report.drifted_only {
            " (drifted only)"
        } else {
            ""
        },
        report.total,
        report.updated,
        report.up_to_date,
        report.skipped_locked,
        report.skipped_unreachable,
        report.failed
    );
    print_host_warnings(&report.hosts);
    for r in &report.repositories {
        if let Some(ref f) = r.fetch {
            match f.status {
                FetchStatus::Updated => {
                    println!(
                        "  {:<28} UPDATED (refs={}, pruned={})",
                        r.relative_path, f.updated_refs, f.pruned_refs
                    );
                }
                FetchStatus::SkippedLocked => {
                    println!(
                        "  {:<28} SKIPPED_LOCKED ({})",
                        r.relative_path,
                        f.message.as_deref().unwrap_or("lock active")
                    );
                }
                FetchStatus::Failed | FetchStatus::SkippedUnreachable => {
                    println!(
                        "  {:<28} {:?} ({})",
                        r.relative_path,
                        f.status,
                        f.message.as_deref().unwrap_or("-")
                    );
                }
                _ => {}
            }
        }
    }
}

fn print_sync_human(report: &SyncReport) {
    println!(
        "Forge sync: {} total | {} synced | {} unchanged | {} open MR/PR | {} CI failed | {} git-only | {} errors",
        report.total,
        report.synced,
        report.not_modified,
        report.open_requests_total,
        report.ci_failed_total,
        report.skipped_non_forge,
        report.errors
    );
    print_host_warnings(&report.hosts);
    for r in &report.repositories {
        if let Some(ref forge) = r.forge {
            let ci = forge
                .default_branch_ci
                .as_ref()
                .map(|c| format!("{:?}", c.status).to_lowercase())
                .unwrap_or_else(|| "-".into());
            let release = forge
                .latest_release
                .as_ref()
                .map(|rel| rel.tag.as_str())
                .unwrap_or("-");
            let highlight = !forge.open_requests.is_empty()
                || forge
                    .default_branch_ci
                    .as_ref()
                    .is_some_and(|c| c.status == CiState::Failed);
            if highlight {
                println!(
                    "  {:<28} {:<6}  open={}  ci={}  release={}",
                    r.relative_path,
                    r.provider.as_str(),
                    forge.open_requests.len(),
                    ci,
                    release
                );
                for mr in &forge.open_requests {
                    println!(
                        "      !{} [{}] {} ({} -> {}) ci={:?}{}",
                        mr.number,
                        if mr.draft { "draft" } else { "open" },
                        mr.title,
                        mr.source_branch,
                        mr.target_branch,
                        mr.ci_status,
                        if mr.has_conflicts { " CONFLICTS" } else { "" }
                    );
                }
            }
        } else if let Some(ref err) = r.error {
            println!("  {:<28} [ERROR] {}", r.relative_path, err);
        }
    }
}

fn print_refresh_human(report: &RefreshReport) {
    println!(
        "Refresh ({} repos, min-age={}s): probe={} (skipped_fresh={}) | sync={} (skipped_fresh={})",
        report.total,
        report.min_age_secs,
        report.probe.probed,
        report.skipped_fresh_probe,
        report.sync.synced,
        report.skipped_fresh_sync
    );
    if report.probe.total > 0 {
        print_probe_human(&report.probe);
    }
    if report.sync.total > 0 {
        print_sync_human(&report.sync);
    }
    if let Some(ref fetch) = report.fetch {
        print_fetch_human(fetch);
    }
}

fn print_status_human(report: &StatusReport) {
    if !report.snapshot_present {
        println!(
            "No cached remote-snapshot.json for {}. Run `repo-observatory-remote probe` or `sync` first.",
            report.root
        );
        return;
    }
    println!(
        "Cached remote status ({}): {} repos | {} drifted | {} open MR/PR | {} CI failed",
        report.generated_at.as_deref().unwrap_or("-"),
        report.total,
        report.drifted,
        report.open_requests_total,
        report.ci_failed_total
    );
    print_host_warnings(&report.hosts);
    for r in &report.repositories {
        let drift = if r.probe.as_ref().is_some_and(|p| p.drifted) {
            "DRIFT"
        } else {
            "ok"
        };
        let open = r.forge.as_ref().map(|f| f.open_requests.len()).unwrap_or(0);
        let ci = r
            .forge
            .as_ref()
            .and_then(|f| f.default_branch_ci.as_ref())
            .map(|c| format!("{:?}", c.status).to_lowercase())
            .unwrap_or_else(|| "-".into());
        println!(
            "  {:<28} {:<6}  probe={:<5}  open={:<2}  ci={}",
            r.relative_path,
            r.provider.as_str(),
            drift,
            open,
            ci
        );
    }
}

fn print_host_warnings(
    hosts: &std::collections::BTreeMap<String, repo_observatory_remote::contracts::HostHealth>,
) {
    for (host, health) in hosts {
        if health.status != HostStatus::Ok {
            println!(
                "  [HOST {}] {:?}: {}",
                host,
                health.status,
                health.message.as_deref().unwrap_or("-")
            );
        }
    }
}

fn short_usage() -> &'static str {
    "Usage: repo-observatory-remote <hosts|probe|fetch|sync|refresh|status|mcp> [OPTIONS]\nRun `repo-observatory-remote --help` for full usage."
}

fn full_help() -> String {
    format!(
        "repo-observatory-remote {VERSION}
Decoupled online companion for Repo Observatory (Git remote probing, targeted fetch, and read-only GitLab/GitHub forge sync).

USAGE:
  repo-observatory-remote <COMMAND> [OPTIONS]

COMMANDS:
  hosts     List detected remote hosts, resolved providers, and auth readiness (no network)
  probe     Run zero-write `git ls-remote` across targets to detect drifted remotes
  fetch     Run explicit `git fetch --prune --no-auto-gc` (never mutates working tree or HEAD)
  sync      Fetch read-only GitLab/GitHub MR/PR, CI, remote commits, and release metadata
  refresh   Combined probe + sync (with optional --min-age TTL and --fetch-drifted)
  status    Read cached remote-snapshot.json locally (zero network)
  mcp       Run the JSON-RPC 2.0 MCP stdio server (stdout reserved for JSON-RPC)

COMMON OPTIONS:
  --root <DIR>       Override workspace root (defaults to Repo Observatory settings.json)
  --data-dir <DIR>   Override Repo Observatory AppData directory
  --group <GROUP>    Restrict to a configured Repo Observatory group (ID or name)
  --repo <REPO>      Restrict to a single repository (id, relative path, or unique name)
  --host <HOST>      Restrict to repositories hosted on <HOST>
  --pinned           Restrict to pinned repositories from settings.json
  --no-cache         Do not update remote-snapshot.json
  --json             Emit machine-readable JSON on stdout

COMMAND-SPECIFIC OPTIONS:
  fetch   --drifted                Probe first and fetch only drifted repositories
  refresh --min-age <DURATION>     Skip repos refreshed more recently than e.g. 10m, 300s, 1h
  refresh --fetch-drifted          Also run `git fetch --prune` on drifted repositories
  status  --drifted                Show only drifted repositories
  status  --open-mrs / --open-prs  Show only repositories with open merge/pull requests
  status  --ci-failed              Show only repositories whose default-branch CI failed"
    )
}
