use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use repo_observatory_remote::cache::{
    load_remote_config, remove_host_config, upsert_host_config, HostMutationReport,
};
use repo_observatory_remote::contracts::{
    AuthSource, CiState, FetchStatus, ForgeProvider, HostAuthConfig, HostConfig, HostStatus,
};
use repo_observatory_remote::discovery::{discover_workspace, resolve_data_dir, TargetFilter};
use repo_observatory_remote::doctor::{run_doctor, CheckOutcome, DoctorReport, DoctorStatus};
use repo_observatory_remote::engine::{
    list_hosts, parse_duration_spec, read_status, run_fetch, run_probe, run_refresh, run_sync,
    FetchReport, HostsReport, ProbeReport, RefreshPolicy, RefreshReport, StatusFilter,
    StatusReport, SyncReport,
};
use repo_observatory_remote::error::AppError;
use repo_observatory_remote::events::{
    parse_lookback_duration, parse_severity, read_changes, ChangesFilter, ChangesReport,
    EventSeverity, RemoteEvent,
};
use repo_observatory_remote::forge::short_sha;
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
    HostsAdd {
        data_dir: Option<PathBuf>,
        json: bool,
        host: String,
        config: HostConfig,
    },
    HostsRemove {
        data_dir: Option<PathBuf>,
        json: bool,
        host: String,
    },
    HostsDoctor(CommonOpts),
    Probe(CommonOpts),
    Fetch {
        common: CommonOpts,
        drifted_only: bool,
    },
    Sync(CommonOpts),
    Refresh {
        common: CommonOpts,
        policy: RefreshPolicy,
        fetch_drifted: bool,
    },
    Status {
        common: CommonOpts,
        filter: StatusFilter,
    },
    Changes {
        common: CommonOpts,
        filter: ChangesFilter,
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
        CommandAction::HostsAdd {
            data_dir,
            json,
            host,
            config,
        } => {
            let resolved_dir = resolve_data_dir(data_dir.as_deref())?;
            let report = upsert_host_config(&resolved_dir, &host, config)?;
            if json {
                print_json(&report)?;
            } else {
                print_host_mutation_human(&report);
            }
            Ok(())
        }
        CommandAction::HostsRemove {
            data_dir,
            json,
            host,
        } => {
            let resolved_dir = resolve_data_dir(data_dir.as_deref())?;
            let report = remove_host_config(&resolved_dir, &host)?;
            if json {
                print_json(&report)?;
            } else {
                print_host_mutation_human(&report);
            }
            Ok(())
        }
        CommandAction::HostsDoctor(common) => {
            let data_dir = resolve_data_dir(common.data_dir.as_deref())?;
            let cfg = load_remote_config(&data_dir)?;
            let filter = TargetFilter {
                repo: common.repo.clone(),
                group: common.group.clone(),
                pinned_only: common.pinned_only,
                host: common.host.clone(),
            };
            let report = run_doctor(&data_dir, common.root.as_deref(), &cfg, &filter).await?;
            if common.json {
                print_json(&report)?;
            } else {
                print_doctor_human(&report);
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
            policy,
            fetch_drifted,
        } => {
            let (ctx, cfg) = build_context(&common)?;
            let report = run_refresh(&ctx, &cfg, policy, fetch_drifted, !common.no_cache).await?;
            if common.json {
                print_json(&report)?;
            } else {
                print_refresh_human(&report);
            }
            Ok(())
        }
        CommandAction::Status { common, filter } => {
            let (ctx, _cfg) = build_context(&common)?;
            let report = read_status(&ctx, &filter);
            if common.json {
                print_json(&report)?;
            } else {
                print_status_human(&report);
            }
            Ok(())
        }
        CommandAction::Changes { common, filter } => {
            let (ctx, _cfg) = build_context(&common)?;
            let report = read_changes(&ctx, &filter);
            if common.json {
                print_json(&report)?;
            } else {
                print_changes_human(&report);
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

    if sub == "hosts" {
        if let Some(sub_action) = rest.first().map(String::as_str) {
            match sub_action {
                "add" => return parse_hosts_add(&rest[1..]),
                "remove" | "rm" => return parse_hosts_remove(&rest[1..]),
                "doctor" => return parse_common_subcommand("hosts doctor", &rest[1..]),
                _ => {}
            }
        }
    }

    parse_common_subcommand(sub, rest)
}

fn parse_hosts_add(args: &[String]) -> Result<CommandAction, AppError> {
    let mut host: Option<String> = None;
    let mut provider: Option<ForgeProvider> = None;
    let mut api_url: Option<String> = None;
    let mut auth_source: Option<AuthSource> = None;
    let mut env_var: Option<String> = None;
    let mut max_concurrency: Option<usize> = None;
    let mut timeout_secs: Option<u64> = None;
    let mut data_dir: Option<PathBuf> = None;
    let mut json = false;

    let mut i = 0;
    while i < args.len() {
        let arg = args[i].as_str();
        match arg {
            "-h" | "--help" => return Ok(CommandAction::Help),
            "--provider" => {
                let raw = next_value(args, &mut i, "--provider")?;
                provider = Some(parse_provider(&raw)?);
            }
            "--api-url" => {
                api_url = Some(next_value(args, &mut i, "--api-url")?);
            }
            "--auth" => {
                let raw = next_value(args, &mut i, "--auth")?;
                auth_source = Some(parse_auth_source(&raw)?);
            }
            "--env-var" => {
                env_var = Some(next_value(args, &mut i, "--env-var")?);
            }
            "--concurrency" => {
                let raw = next_value(args, &mut i, "--concurrency")?;
                let parsed = raw
                    .parse::<usize>()
                    .map_err(|_| AppError::Usage(format!("Invalid --concurrency value '{raw}'")))?;
                max_concurrency = Some(parsed);
            }
            "--timeout" => {
                let raw = next_value(args, &mut i, "--timeout")?;
                let parsed = raw
                    .parse::<u64>()
                    .map_err(|_| AppError::Usage(format!("Invalid --timeout value '{raw}'")))?;
                timeout_secs = Some(parsed);
            }
            "--data-dir" => {
                data_dir = Some(PathBuf::from(next_value(args, &mut i, "--data-dir")?));
            }
            "--json" => json = true,
            other if !other.starts_with('-') && host.is_none() => {
                host = Some(other.to_string());
            }
            other => {
                return Err(AppError::Usage(format!(
                    "Unknown argument '{other}' for 'hosts add'"
                )));
            }
        }
        i += 1;
    }

    let Some(host) = host else {
        return Err(AppError::Usage(
            "Missing <HOST> for 'hosts add' (e.g. `hosts add gitlab.intra.local --provider gitlab`)"
                .into(),
        ));
    };
    let Some(provider) = provider else {
        return Err(AppError::Usage(
            "Missing required --provider <gitlab|github|git> for 'hosts add'".into(),
        ));
    };

    let auth = if auth_source.is_some() || env_var.is_some() {
        Some(HostAuthConfig {
            source: auth_source.unwrap_or(AuthSource::Auto),
            env_var,
        })
    } else {
        None
    };

    Ok(CommandAction::HostsAdd {
        data_dir,
        json,
        host,
        config: HostConfig {
            provider: Some(provider),
            api_url,
            auth,
            max_concurrency,
            timeout_secs,
        },
    })
}

fn parse_hosts_remove(args: &[String]) -> Result<CommandAction, AppError> {
    let mut host: Option<String> = None;
    let mut data_dir: Option<PathBuf> = None;
    let mut json = false;

    let mut i = 0;
    while i < args.len() {
        let arg = args[i].as_str();
        match arg {
            "-h" | "--help" => return Ok(CommandAction::Help),
            "--data-dir" => {
                data_dir = Some(PathBuf::from(next_value(args, &mut i, "--data-dir")?));
            }
            "--json" => json = true,
            other if !other.starts_with('-') && host.is_none() => {
                host = Some(other.to_string());
            }
            other => {
                return Err(AppError::Usage(format!(
                    "Unknown argument '{other}' for 'hosts remove'"
                )));
            }
        }
        i += 1;
    }

    let Some(host) = host else {
        return Err(AppError::Usage("Missing <HOST> for 'hosts remove'".into()));
    };

    Ok(CommandAction::HostsRemove {
        data_dir,
        json,
        host,
    })
}

fn parse_common_subcommand(sub: &str, rest: &[String]) -> Result<CommandAction, AppError> {
    let mut common = CommonOpts::default();
    let mut drifted_only = false;
    let mut status_filter = StatusFilter::default();
    let mut status_changes = false;
    let mut changes_filter = ChangesFilter::default();
    let mut min_age: Option<Duration> = None;
    let mut smart = false;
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
                "status" => status_filter.only_drifted = true,
                _ => {
                    return Err(AppError::Usage(format!(
                        "--drifted is not valid for '{sub}'"
                    )))
                }
            },
            "--open-mrs" | "--open-prs" => {
                if sub == "status" {
                    status_filter.only_open_mrs = true;
                } else {
                    return Err(AppError::Usage(format!("{arg} is only valid for 'status'")));
                }
            }
            "--ci-failed" => {
                if sub == "status" {
                    status_filter.only_ci_failed = true;
                } else {
                    return Err(AppError::Usage(format!("{arg} is only valid for 'status'")));
                }
            }
            "--unresolved" => {
                if sub == "status" {
                    status_filter.only_unresolved = true;
                } else {
                    return Err(AppError::Usage(format!("{arg} is only valid for 'status'")));
                }
            }
            "--current-branch-mr" | "--current-mr" => {
                if sub == "status" {
                    status_filter.only_current_branch_mr = true;
                } else {
                    return Err(AppError::Usage(format!("{arg} is only valid for 'status'")));
                }
            }
            "--submodules-drifted" => {
                if sub == "status" {
                    status_filter.only_submodule_drifted = true;
                } else {
                    return Err(AppError::Usage(format!("{arg} is only valid for 'status'")));
                }
            }
            "--changes" => {
                if sub == "status" {
                    status_changes = true;
                } else {
                    return Err(AppError::Usage(format!("{arg} is only valid for 'status'")));
                }
            }
            "--since" => {
                if matches!(sub, "status" | "events" | "changes") {
                    let raw = next_value(rest, &mut i, "--since")?;
                    changes_filter.since = Some(parse_lookback_duration(&raw)?);
                } else {
                    return Err(AppError::Usage(
                        "--since is only valid for 'events', 'changes', or 'status --changes'"
                            .into(),
                    ));
                }
            }
            "--severity" => {
                if matches!(sub, "status" | "events" | "changes") {
                    let raw = next_value(rest, &mut i, "--severity")?;
                    changes_filter.min_severity = Some(parse_severity(&raw)?);
                } else {
                    return Err(AppError::Usage(
                        "--severity is only valid for 'events', 'changes', or 'status --changes'"
                            .into(),
                    ));
                }
            }
            "--limit" => {
                if matches!(sub, "status" | "events" | "changes") {
                    let raw = next_value(rest, &mut i, "--limit")?;
                    let parsed = raw
                        .parse::<usize>()
                        .map_err(|_| AppError::Usage(format!("Invalid --limit value '{raw}'")))?;
                    if parsed == 0 || parsed > 200 {
                        return Err(AppError::Usage("--limit must be between 1 and 200".into()));
                    }
                    changes_filter.limit = Some(parsed);
                } else {
                    return Err(AppError::Usage(
                        "--limit is only valid for 'events', 'changes', or 'status --changes'"
                            .into(),
                    ));
                }
            }
            "--min-age" => {
                if sub == "refresh" {
                    let raw = next_value(rest, &mut i, "--min-age")?;
                    min_age = Some(parse_duration_spec(&raw)?);
                } else {
                    return Err(AppError::Usage(
                        "--min-age is only valid for 'refresh'".into(),
                    ));
                }
            }
            "--smart" => {
                if sub == "refresh" {
                    smart = true;
                } else {
                    return Err(AppError::Usage(
                        "--smart is only valid for 'refresh'".into(),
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
        "hosts doctor" => Ok(CommandAction::HostsDoctor(common)),
        "probe" => Ok(CommandAction::Probe(common)),
        "fetch" => Ok(CommandAction::Fetch {
            common,
            drifted_only,
        }),
        "sync" => Ok(CommandAction::Sync(common)),
        "refresh" => {
            if smart && min_age.is_some() {
                return Err(AppError::Usage(
                    "Cannot combine --smart with --min-age".into(),
                ));
            }
            let policy = if smart {
                RefreshPolicy::Smart
            } else {
                RefreshPolicy::Fixed(min_age.unwrap_or_else(|| Duration::from_secs(0)))
            };
            Ok(CommandAction::Refresh {
                common,
                policy,
                fetch_drifted,
            })
        }
        "status" => {
            if status_changes {
                Ok(CommandAction::Changes {
                    common,
                    filter: changes_filter,
                })
            } else {
                Ok(CommandAction::Status {
                    common,
                    filter: status_filter,
                })
            }
        }
        "events" | "changes" => Ok(CommandAction::Changes {
            common,
            filter: changes_filter,
        }),
        other => Err(AppError::Usage(format!("Unknown subcommand '{other}'"))),
    }
}

fn parse_provider(raw: &str) -> Result<ForgeProvider, AppError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "gitlab" => Ok(ForgeProvider::GitLab),
        "github" => Ok(ForgeProvider::GitHub),
        "git" => Ok(ForgeProvider::Git),
        _ => Err(AppError::Usage(format!(
            "Invalid --provider '{raw}' (expected gitlab, github, or git)"
        ))),
    }
}

fn parse_auth_source(raw: &str) -> Result<AuthSource, AppError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "auto" => Ok(AuthSource::Auto),
        "glab" => Ok(AuthSource::Glab),
        "gh" => Ok(AuthSource::Gh),
        "env" => Ok(AuthSource::Env),
        "none" => Ok(AuthSource::None),
        _ => Err(AppError::Usage(format!(
            "Invalid --auth '{raw}' (expected auto, glab, gh, env, or none)"
        ))),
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
        let cfg_badge = if h.configured { " [configured]" } else { "" };
        println!(
            "  {:<26} {:<7} {:>3} repos  auth={:<7} ({})  concurrency={}  api={}{}",
            h.host,
            h.provider.as_str(),
            h.repo_count,
            auth,
            h.auth_source,
            h.max_concurrency,
            api,
            cfg_badge
        );
    }
}

fn print_host_mutation_human(report: &HostMutationReport) {
    println!(
        "Host '{}' {} in {}",
        report.host, report.action, report.config_path
    );
    if let Some(ref cfg) = report.host_config {
        if let Some(provider) = cfg.provider {
            println!("  provider: {}", provider.as_str());
        }
        if let Some(ref api) = cfg.api_url {
            println!("  apiUrl:   {api}");
        }
        if let Some(ref auth) = cfg.auth {
            println!(
                "  auth:     {:?}{}",
                auth.source,
                auth.env_var
                    .as_deref()
                    .map(|v| format!(" (env={v})"))
                    .unwrap_or_default()
            );
        }
    }
    for warning in &report.warnings {
        println!("  [WARN] {warning}");
    }
}

fn print_doctor_human(report: &DoctorReport) {
    println!(
        "Doctor: {} host(s) | {} ok | {} warnings | {} failed",
        report.total, report.ok, report.warnings, report.failed
    );
    if report.hosts.is_empty() {
        println!("No hosts to diagnose. Add one with `repo-observatory-remote hosts add <HOST> --provider gitlab`.");
        return;
    }
    println!();
    for h in &report.hosts {
        let badge = match h.status {
            DoctorStatus::Ok => "OK",
            DoctorStatus::Warning => "WARN",
            DoctorStatus::Failed => "FAIL",
        };
        let api = h.api_url.as_deref().unwrap_or("-");
        println!(
            "  [{badge:<4}] {} ({}, {} repos)  api={}",
            h.host,
            h.provider.as_str(),
            h.repo_count,
            api
        );
        println!(
            "         dns={:<7} ({}{})",
            format_outcome(h.dns.status),
            h.dns.message.as_deref().unwrap_or("-"),
            h.dns
                .latency_ms
                .map(|ms| format!(", {ms}ms"))
                .unwrap_or_default()
        );
        println!(
            "         auth={:<6} ({}{})",
            if h.auth.available { "ready" } else { "missing" },
            h.auth.source,
            h.auth
                .authenticated_as
                .as_deref()
                .map(|u| format!(", user={u}"))
                .unwrap_or_default()
        );
        println!(
            "         tls={:<7} ({})",
            format_outcome(h.tls.status),
            h.tls.message.as_deref().unwrap_or("-")
        );
        let mut api_extras = Vec::new();
        if let Some(ms) = h.api.latency_ms {
            api_extras.push(format!("{ms}ms"));
        }
        if let Some(ref ver) = h.api.server_version {
            api_extras.push(format!("v{ver}"));
        }
        if let (Some(rem), Some(lim)) = (h.api.rate_limit_remaining, h.api.rate_limit_limit) {
            api_extras.push(format!("rate={rem}/{lim}"));
        }
        let extra_str = if api_extras.is_empty() {
            String::new()
        } else {
            format!(" [{}]", api_extras.join(", "))
        };
        println!(
            "         api={:<7} ({}){extra_str}",
            format_outcome(h.api.status),
            h.api.message.as_deref().unwrap_or("-")
        );
        for hint in &h.hints {
            println!("         hint: {hint}");
        }
    }
}

fn format_outcome(outcome: CheckOutcome) -> &'static str {
    match outcome {
        CheckOutcome::Ok => "ok",
        CheckOutcome::Warning => "warn",
        CheckOutcome::Failed => "failed",
        CheckOutcome::Skipped => "skipped",
    }
}

fn print_probe_human(report: &ProbeReport) {
    println!(
        "Probe: {} total | {} probed | {} drifted | {} upstream-gone | {} submodules-drifted | {} no-remote | {} errors",
        report.total,
        report.probed,
        report.drifted,
        report.upstream_gone,
        report.submodules_drifted,
        report.skipped_no_remote,
        report.errors
    );
    print_host_warnings(&report.hosts);
    for r in &report.repositories {
        if let Some(ref p) = r.probe {
            let drifted_subs: Vec<_> = p.submodules.iter().filter(|s| s.drifted).collect();
            if p.drifted || p.upstream_gone || !drifted_subs.is_empty() {
                let mut tags = Vec::new();
                if p.drifted {
                    tags.push("DRIFTED");
                }
                if p.upstream_gone {
                    tags.push("UPSTREAM_GONE");
                }
                if !drifted_subs.is_empty() {
                    tags.push("SUBMODULE_DRIFT");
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
                for sub in drifted_subs {
                    print_submodule_line(sub);
                }
            }
        } else if let Some(ref err) = r.error {
            println!("  {:<28} [ERROR] {}", r.relative_path, err);
        }
    }
    print_new_events_summary(&report.new_events);
}

fn print_submodule_line(sub: &repo_observatory_remote::contracts::SubmoduleProbeInfo) {
    let branch = sub.target_branch.as_deref().unwrap_or("HEAD");
    let pin = sub
        .pinned_sha
        .as_deref()
        .map(short_sha)
        .unwrap_or_else(|| "-".into());
    let rem = sub
        .remote_sha
        .as_deref()
        .map(short_sha)
        .unwrap_or_else(|| "-".into());
    let local_note = if sub.local_mismatch {
        " [LOCAL_MISMATCH]"
    } else {
        ""
    };
    println!(
        "      [SUBMODULE] {} ({}) pinned={} -> remote={}{}",
        sub.path, branch, pin, rem, local_note
    );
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
        "Forge sync: {} total | {} synced | {} unchanged | {} open MR/PR ({} unresolved) | {} CI failed | {} git-only | {} errors",
        report.total,
        report.synced,
        report.not_modified,
        report.open_requests_total,
        report.unresolved_discussions_total,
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
                    print_mr_line(mr);
                }
            }
        } else if let Some(ref err) = r.error {
            println!("  {:<28} [ERROR] {}", r.relative_path, err);
        }
    }
    print_new_events_summary(&report.new_events);
}

fn print_mr_line(mr: &repo_observatory_remote::contracts::OpenMergeRequest) {
    let mut badges = Vec::new();
    if mr.is_current_branch {
        badges.push("CURRENT".to_string());
    }
    if mr.is_agent_branch {
        badges.push("agent".to_string());
    }
    if mr.has_conflicts {
        badges.push("CONFLICTS".to_string());
    }
    if let Some(n) = mr.unresolved_discussions.filter(|&n| n > 0) {
        badges.push(format!("unresolved={n}"));
    }
    let badge_str = if badges.is_empty() {
        String::new()
    } else {
        format!(" [{}]", badges.join(", "))
    };
    println!(
        "      !{} [{}] {} ({} -> {}) ci={:?}{}",
        mr.number,
        if mr.draft { "draft" } else { "open" },
        mr.title,
        mr.source_branch,
        mr.target_branch,
        mr.ci_status,
        badge_str
    );
}

fn print_refresh_human(report: &RefreshReport) {
    let mode = if report.smart {
        "smart TTL".to_string()
    } else {
        format!("min-age={}s", report.min_age_secs)
    };
    println!(
        "Refresh ({} repos, {}): probe={} (skipped_fresh={}) | sync={} (skipped_fresh={})",
        report.total,
        mode,
        report.probe.probed,
        report.skipped_fresh_probe,
        report.sync.synced,
        report.skipped_fresh_sync
    );
    if let Some(ref tiers) = report.tiers {
        println!(
            "  tiers: hot(5m)={} [p:{}/s:{}] | warm(15m)={} [p:{}/s:{}] | cold(2h)={} [p:{}/s:{}]",
            tiers.hot.total,
            tiers.hot.probed,
            tiers.hot.synced,
            tiers.warm.total,
            tiers.warm.probed,
            tiers.warm.synced,
            tiers.cold.total,
            tiers.cold.probed,
            tiers.cold.synced
        );
    }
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
        "Cached remote status ({}): {} repos | {} drifted | {} submodules-drifted | {} open MR/PR ({} current-branch, {} agent, {} unresolved) | {} CI failed",
        report.generated_at.as_deref().unwrap_or("-"),
        report.total,
        report.drifted,
        report.submodules_drifted,
        report.open_requests_total,
        report.current_branch_requests,
        report.agent_branch_requests,
        report.unresolved_discussions_total,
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
        let unresolved: u64 = r
            .forge
            .as_ref()
            .map(|f| {
                f.open_requests
                    .iter()
                    .filter_map(|m| m.unresolved_discussions)
                    .sum()
            })
            .unwrap_or(0);
        let ci = r
            .forge
            .as_ref()
            .and_then(|f| f.default_branch_ci.as_ref())
            .map(|c| format!("{:?}", c.status).to_lowercase())
            .unwrap_or_else(|| "-".into());
        let extra = if unresolved > 0 {
            format!("  unresolved={unresolved}")
        } else {
            String::new()
        };
        println!(
            "  {:<28} {:<6}  probe={:<5}  open={:<2}  ci={}{}",
            r.relative_path,
            r.provider.as_str(),
            drift,
            open,
            ci,
            extra
        );
        if let Some(ref probe) = r.probe {
            for sub in probe.submodules.iter().filter(|s| s.drifted) {
                print_submodule_line(sub);
            }
        }
        if let Some(ref forge) = r.forge {
            for mr in &forge.open_requests {
                if mr.is_current_branch
                    || mr.is_agent_branch
                    || mr.unresolved_discussions.unwrap_or(0) > 0
                {
                    print_mr_line(mr);
                }
            }
        }
    }
}

fn print_changes_human(report: &ChangesReport) {
    if !report.log_present {
        println!(
            "No cached transition events yet for {}. Run `probe`, `sync`, or `refresh` to record state changes.",
            report.root
        );
        return;
    }
    println!(
        "Remote changes ({}): {} event(s) | {} critical | {} warning | {} info",
        report.updated_at.as_deref().unwrap_or("-"),
        report.total,
        report.critical,
        report.warning,
        report.info
    );
    for ev in &report.events {
        print_event_line(ev);
    }
}

fn print_new_events_summary(events: &[RemoteEvent]) {
    if events.is_empty() {
        return;
    }
    println!("  New transitions detected: {}", events.len());
    for ev in events.iter().take(10) {
        print_event_line(ev);
    }
    if events.len() > 10 {
        println!(
            "    ... and {} more (run `repo-observatory-remote status --changes`)",
            events.len() - 10
        );
    }
}

fn print_event_line(ev: &RemoteEvent) {
    let badge = match ev.severity {
        EventSeverity::Critical => "CRIT",
        EventSeverity::Warning => "WARN",
        EventSeverity::Info => "INFO",
    };
    println!(
        "  [{badge:<4}] {}  {:<24}  {}",
        ev.detected_at, ev.relative_path, ev.summary
    );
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
    "Usage: repo-observatory-remote <hosts [add|remove|doctor]|probe|fetch|sync|refresh|status|events|mcp> [OPTIONS]\nRun `repo-observatory-remote --help` for full usage."
}

fn full_help() -> String {
    format!(
        "repo-observatory-remote {VERSION}
Decoupled online companion for Repo Observatory (Git remote probing, targeted fetch, and read-only GitLab/GitHub forge sync).

USAGE:
  repo-observatory-remote <COMMAND> [OPTIONS]

COMMANDS:
  hosts                         List detected & configured remote hosts and auth readiness (no network)
  hosts add <HOST> --provider <gitlab|github|git> [OPTS]
                                Add or update a host/SSH alias in remote-config.json (atomic 0600 write)
  hosts remove <HOST>           Remove a host entry from remote-config.json
  hosts doctor                  Diagnose DNS, OS TLS trust, auth, and GraphQL/REST health per host
  probe                         Run zero-write `git ls-remote` across targets (including .gitmodules) to detect drift
  fetch                         Run explicit `git fetch --prune --no-auto-gc` (never mutates working tree or HEAD)
  sync                          Fetch read-only GitLab/GitHub MR/PR, unresolved threads, CI, commits, and releases
  refresh                       Combined probe + sync (with --min-age TTL, --smart adaptive TTL, and --fetch-drifted)
  status                        Read cached remote-snapshot.json locally (zero network); pass --changes for transition log
  events / changes              Read recorded snapshot state transitions from remote-events.json (zero network)
  mcp                           Run the JSON-RPC 2.0 MCP stdio server (stdout reserved for JSON-RPC)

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
  hosts add --provider <gitlab|github|git>  Forge provider (required)
  hosts add --api-url <URL>                 API base URL (e.g. https://gitlab.intra.local)
  hosts add --auth <auto|glab|gh|env|none>  Auth source override (default auto)
  hosts add --env-var <VAR>                 Custom environment variable name for bearer token
  hosts add --concurrency <1..32>           Per-host max concurrency
  hosts add --timeout <3..120>              Per-host network timeout in seconds
  fetch     --drifted                       Probe first and fetch only drifted repositories
  refresh   --min-age <DURATION>            Skip repos refreshed more recently than e.g. 10m, 300s, 1h
  refresh   --smart                         Adaptive 3-tier TTL (hot=5m, warm=15m, cold=2h)
  refresh   --fetch-drifted                 Also run `git fetch --prune` on drifted repositories
  status    --drifted                       Show only drifted repositories
  status    --submodules-drifted            Show only repositories with drifted remote submodules
  status    --open-mrs / --open-prs         Show only repositories with open merge/pull requests
  status    --unresolved                    Show only repositories with unresolved MR/PR discussions
  status    --current-branch-mr             Show only repositories with an open MR/PR on the current branch
  status    --ci-failed                     Show only repositories whose default-branch CI failed
  status    --changes                       Display snapshot transition events (alias for `events`)
  events    --since <DURATION>              Filter events within e.g. 15m, 2h, 7d (max 30d)
  events    --severity <info|warning|critical>  Filter events by minimum severity
  events    --limit <1..200>                Maximum number of recent events to display (default 50)"
    )
}
