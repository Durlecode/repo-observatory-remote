use std::collections::HashSet;
use std::io::{self, BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde_json::{json, Map, Value};

use crate::cache::load_remote_config;
use crate::discovery::{discover_workspace, resolve_data_dir, TargetFilter};
use crate::doctor::run_doctor;
use crate::engine::{
    list_hosts, read_status, run_fetch, run_probe, run_refresh, run_sync, RefreshPolicy,
    StatusFilter,
};
use crate::error::{sanitize_message, AppError};
use crate::events::{parse_lookback_duration, parse_severity, read_changes, ChangesFilter};

const SERVER_NAME: &str = "repo-observatory-remote";
const SERVER_VERSION: &str = env!("CARGO_PKG_VERSION");
const SUPPORTED_VERSIONS: &[&str] = &["2025-03-26", "2025-06-18", "2025-11-25"];
const DEFAULT_VERSION: &str = "2025-03-26";
const MAX_LINE_BYTES: usize = 1024 * 1024;
const MAX_STRING_LEN: usize = 512;

/// Runs the JSON-RPC 2.0 MCP server over stdin/stdout (one JSON message per line).
pub async fn serve_stdio(data_dir_override: Option<PathBuf>) -> Result<(), AppError> {
    let stdin = io::stdin();
    let stdout = io::stdout();
    let mut reader = BufReader::new(stdin.lock());
    let mut writer = stdout.lock();
    serve_streams(&mut reader, &mut writer, data_dir_override.as_deref()).await
}

pub async fn serve_streams<R: BufRead, W: Write>(
    reader: &mut R,
    writer: &mut W,
    data_dir_override: Option<&Path>,
) -> Result<(), AppError> {
    loop {
        match read_bounded_line(reader, MAX_LINE_BYTES) {
            LineRead::Eof => break,
            LineRead::TooLong => {
                let err = jsonrpc_error(
                    Value::Null,
                    -32600,
                    "JSON-RPC line too long (maximum 1 MiB)",
                );
                write_json_line(writer, &err)?;
            }
            LineRead::Line(line) => {
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                if let Some(response) = handle_raw_line(trimmed, data_dir_override).await {
                    write_json_line(writer, &response)?;
                }
            }
            LineRead::IoError(err) => {
                return Err(AppError::io("Failed reading MCP stdin", err));
            }
        }
    }
    Ok(())
}

enum LineRead {
    Eof,
    TooLong,
    Line(String),
    IoError(io::Error),
}

fn read_bounded_line<R: BufRead>(reader: &mut R, limit: usize) -> LineRead {
    let mut buf = Vec::new();
    let mut too_long = false;

    loop {
        let available = match reader.fill_buf() {
            Ok(slice) => slice,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return LineRead::IoError(e),
        };
        if available.is_empty() {
            if too_long {
                return LineRead::TooLong;
            }
            if buf.is_empty() {
                return LineRead::Eof;
            }
            return LineRead::Line(String::from_utf8_lossy(&buf).into_owned());
        }

        if let Some(nl) = available.iter().position(|&b| b == b'\n') {
            if !too_long {
                if buf.len() + nl > limit {
                    too_long = true;
                } else {
                    buf.extend_from_slice(&available[..nl]);
                }
            }
            reader.consume(nl + 1);
            if too_long {
                return LineRead::TooLong;
            }
            if buf.last() == Some(&b'\r') {
                buf.pop();
            }
            return LineRead::Line(String::from_utf8_lossy(&buf).into_owned());
        }

        let len = available.len();
        if !too_long {
            if buf.len() + len > limit {
                too_long = true;
                buf.clear();
            } else {
                buf.extend_from_slice(available);
            }
        }
        reader.consume(len);
    }
}

fn write_json_line<W: Write>(writer: &mut W, value: &Value) -> Result<(), AppError> {
    let line = serde_json::to_string(value)
        .map_err(|e| AppError::Io(format!("Failed to serialize MCP JSON response: {e}")))?;
    writer
        .write_all(line.as_bytes())
        .and_then(|()| writer.write_all(b"\n"))
        .and_then(|()| writer.flush())
        .map_err(|e| AppError::io("Failed to write MCP stdout", e))
}

async fn handle_raw_line(line: &str, data_dir_override: Option<&Path>) -> Option<Value> {
    let parsed: Value = match serde_json::from_str(line) {
        Ok(v) => v,
        Err(_) => return Some(jsonrpc_error(Value::Null, -32700, "Parse error")),
    };

    match parsed {
        Value::Array(items) => {
            if items.is_empty() {
                return Some(jsonrpc_error(
                    Value::Null,
                    -32600,
                    "Invalid Request: empty batch",
                ));
            }
            let mut responses = Vec::new();
            for item in items {
                if let Some(resp) = handle_single(item, data_dir_override).await {
                    responses.push(resp);
                }
            }
            if responses.is_empty() {
                None
            } else {
                Some(Value::Array(responses))
            }
        }
        other => handle_single(other, data_dir_override).await,
    }
}

async fn handle_single(value: Value, data_dir_override: Option<&Path>) -> Option<Value> {
    let Some(obj) = value.as_object() else {
        return Some(jsonrpc_error(Value::Null, -32600, "Invalid Request"));
    };

    if obj.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
        let id = extract_id(obj).unwrap_or(Value::Null);
        return Some(jsonrpc_error(
            id,
            -32600,
            "Invalid Request: jsonrpc must be \"2.0\"",
        ));
    }

    let id = match obj.get("id") {
        None => None,
        Some(v) if v.is_string() || v.is_number() || v.is_null() => Some(v.clone()),
        Some(_) => {
            return Some(jsonrpc_error(
                Value::Null,
                -32600,
                "Invalid Request: id must be a string, number, or null",
            ));
        }
    };

    let Some(method) = obj.get("method").and_then(Value::as_str) else {
        return Some(jsonrpc_error(
            id.unwrap_or(Value::Null),
            -32600,
            "Invalid Request: missing method",
        ));
    };

    let params = obj.get("params");

    // Notifications carry no `id` and receive no response.
    let req_id = id?;

    match method {
        "initialize" => {
            let requested = params
                .and_then(Value::as_object)
                .and_then(|p| p.get("protocolVersion"))
                .and_then(Value::as_str);
            let negotiated = requested
                .filter(|v| SUPPORTED_VERSIONS.contains(v))
                .unwrap_or(DEFAULT_VERSION);
            Some(jsonrpc_result(
                req_id,
                json!({
                    "protocolVersion": negotiated,
                    "capabilities": {
                        "tools": { "listChanged": false }
                    },
                    "serverInfo": {
                        "name": SERVER_NAME,
                        "version": SERVER_VERSION
                    }
                }),
            ))
        }
        "ping" => Some(jsonrpc_result(req_id, json!({}))),
        "tools/list" => Some(jsonrpc_result(
            req_id,
            json!({ "tools": tool_definitions() }),
        )),
        "tools/call" => Some(handle_tool_call(req_id, params, data_dir_override).await),
        _ => Some(jsonrpc_error(req_id, -32601, "Method not found")),
    }
}

fn extract_id(obj: &Map<String, Value>) -> Option<Value> {
    obj.get("id")
        .filter(|v| v.is_string() || v.is_number() || v.is_null())
        .cloned()
}

async fn handle_tool_call(
    req_id: Value,
    params: Option<&Value>,
    data_dir_override: Option<&Path>,
) -> Value {
    let Some(params_obj) = params.and_then(Value::as_object) else {
        return jsonrpc_error(req_id, -32602, "Invalid params: expected object");
    };
    let Some(name) = params_obj.get("name").and_then(Value::as_str) else {
        return jsonrpc_error(req_id, -32602, "Invalid params: missing tool name");
    };
    let empty_args = Map::new();
    let args = match params_obj.get("arguments") {
        None => &empty_args,
        Some(Value::Object(map)) => map,
        Some(_) => {
            return jsonrpc_error(
                req_id,
                -32602,
                "Invalid params: arguments must be an object",
            )
        }
    };

    let result = match name {
        "remote_hosts" => call_remote_hosts(args, data_dir_override).await,
        "remote_doctor" => call_remote_doctor(args, data_dir_override).await,
        "remote_status" => call_remote_status(args, data_dir_override),
        "remote_changes" => call_remote_changes(args, data_dir_override),
        "remote_probe" => call_remote_probe(args, data_dir_override).await,
        "remote_sync" => call_remote_sync(args, data_dir_override).await,
        "remote_refresh" => call_remote_refresh(args, data_dir_override).await,
        "remote_fetch" => call_remote_fetch(args, data_dir_override).await,
        _ => return jsonrpc_error(req_id, -32602, "Unknown tool"),
    };

    match result {
        Ok(payload) => tool_success(req_id, payload),
        Err(ToolExecError::InvalidParams(msg)) => jsonrpc_error(req_id, -32602, &msg),
        Err(ToolExecError::Business(msg)) => tool_error(req_id, &msg),
    }
}

enum ToolExecError {
    InvalidParams(String),
    Business(String),
}

impl From<AppError> for ToolExecError {
    fn from(value: AppError) -> Self {
        match value {
            AppError::Usage(msg) => Self::InvalidParams(msg),
            other => Self::Business(other.to_string()),
        }
    }
}

struct CommonToolArgs {
    root: Option<PathBuf>,
    filter: TargetFilter,
}

fn parse_common_args(
    args: &Map<String, Value>,
    allowed_keys: &[&str],
) -> Result<CommonToolArgs, ToolExecError> {
    let allowed: HashSet<&str> = allowed_keys.iter().copied().collect();
    for key in args.keys() {
        if !allowed.contains(key.as_str()) {
            return Err(ToolExecError::InvalidParams(format!(
                "Unknown argument '{key}'"
            )));
        }
    }

    let root = optional_string(args, "root")?.map(PathBuf::from);
    let group = optional_string(args, "group")?;
    let repo = optional_string(args, "repo")?;
    let host = optional_string(args, "host")?;
    let pinned_only = optional_bool(args, "pinned")?.unwrap_or(false);

    Ok(CommonToolArgs {
        root,
        filter: TargetFilter {
            repo,
            group,
            pinned_only,
            host,
        },
    })
}

fn optional_string(args: &Map<String, Value>, key: &str) -> Result<Option<String>, ToolExecError> {
    let Some(val) = args.get(key) else {
        return Ok(None);
    };
    let Some(s) = val.as_str() else {
        return Err(ToolExecError::InvalidParams(format!(
            "Argument '{key}' must be a string"
        )));
    };
    if s.chars().any(char::is_control) || s.chars().count() > MAX_STRING_LEN {
        return Err(ToolExecError::InvalidParams(format!(
            "Argument '{key}' is out of bounds or contains control characters"
        )));
    }
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return Err(ToolExecError::InvalidParams(format!(
            "Argument '{key}' cannot be empty"
        )));
    }
    Ok(Some(trimmed.to_string()))
}

fn optional_bool(args: &Map<String, Value>, key: &str) -> Result<Option<bool>, ToolExecError> {
    let Some(val) = args.get(key) else {
        return Ok(None);
    };
    match val.as_bool() {
        Some(b) => Ok(Some(b)),
        None => Err(ToolExecError::InvalidParams(format!(
            "Argument '{key}' must be a boolean"
        ))),
    }
}

fn optional_u64(
    args: &Map<String, Value>,
    key: &str,
    max_val: u64,
) -> Result<Option<u64>, ToolExecError> {
    let Some(val) = args.get(key) else {
        return Ok(None);
    };
    let Some(num) = val.as_u64() else {
        return Err(ToolExecError::InvalidParams(format!(
            "Argument '{key}' must be a non-negative integer"
        )));
    };
    if num > max_val {
        return Err(ToolExecError::InvalidParams(format!(
            "Argument '{key}' exceeds maximum ({max_val})"
        )));
    }
    Ok(Some(num))
}

async fn call_remote_hosts(
    args: &Map<String, Value>,
    data_dir_override: Option<&Path>,
) -> Result<Value, ToolExecError> {
    let common = parse_common_args(args, &["root", "group", "host", "pinned"])?;
    let data_dir = resolve_data_dir(data_dir_override)?;
    let cfg = load_remote_config(&data_dir)?;
    let ctx = discover_workspace(
        common.root.as_deref(),
        Some(&data_dir),
        &cfg,
        &common.filter,
    )?;
    let report = list_hosts(&ctx, &cfg).await;
    serde_json::to_value(report).map_err(|e| ToolExecError::Business(e.to_string()))
}

async fn call_remote_doctor(
    args: &Map<String, Value>,
    data_dir_override: Option<&Path>,
) -> Result<Value, ToolExecError> {
    let common = parse_common_args(args, &["root", "group", "host", "pinned"])?;
    let data_dir = resolve_data_dir(data_dir_override)?;
    let cfg = load_remote_config(&data_dir)?;
    let report = run_doctor(&data_dir, common.root.as_deref(), &cfg, &common.filter).await?;
    serde_json::to_value(report).map_err(|e| ToolExecError::Business(e.to_string()))
}

fn call_remote_status(
    args: &Map<String, Value>,
    data_dir_override: Option<&Path>,
) -> Result<Value, ToolExecError> {
    let common = parse_common_args(
        args,
        &[
            "root",
            "group",
            "repo",
            "host",
            "pinned",
            "onlyDrifted",
            "onlyOpenRequests",
            "onlyCiFailed",
            "onlyUnresolved",
            "onlyCurrentBranchMr",
            "onlySubmoduleDrifted",
        ],
    )?;
    let filter = StatusFilter {
        only_drifted: optional_bool(args, "onlyDrifted")?.unwrap_or(false),
        only_open_mrs: optional_bool(args, "onlyOpenRequests")?.unwrap_or(false),
        only_ci_failed: optional_bool(args, "onlyCiFailed")?.unwrap_or(false),
        only_unresolved: optional_bool(args, "onlyUnresolved")?.unwrap_or(false),
        only_current_branch_mr: optional_bool(args, "onlyCurrentBranchMr")?.unwrap_or(false),
        only_submodule_drifted: optional_bool(args, "onlySubmoduleDrifted")?.unwrap_or(false),
    };

    let data_dir = resolve_data_dir(data_dir_override)?;
    let cfg = load_remote_config(&data_dir)?;
    let ctx = discover_workspace(
        common.root.as_deref(),
        Some(&data_dir),
        &cfg,
        &common.filter,
    )?;
    let report = read_status(&ctx, &filter);
    serde_json::to_value(report).map_err(|e| ToolExecError::Business(e.to_string()))
}

fn call_remote_changes(
    args: &Map<String, Value>,
    data_dir_override: Option<&Path>,
) -> Result<Value, ToolExecError> {
    let common = parse_common_args(
        args,
        &[
            "root", "group", "repo", "host", "pinned", "since", "severity", "limit",
        ],
    )?;
    let since = match optional_string(args, "since")? {
        Some(raw) => Some(parse_lookback_duration(&raw)?),
        None => None,
    };
    let min_severity = match optional_string(args, "severity")? {
        Some(raw) => Some(parse_severity(&raw)?),
        None => None,
    };
    let limit = match optional_u64(args, "limit", 200)? {
        Some(0) => {
            return Err(ToolExecError::InvalidParams(
                "Argument 'limit' must be at least 1".into(),
            ))
        }
        Some(n) => Some(n as usize),
        None => None,
    };

    let data_dir = resolve_data_dir(data_dir_override)?;
    let cfg = load_remote_config(&data_dir)?;
    let ctx = discover_workspace(
        common.root.as_deref(),
        Some(&data_dir),
        &cfg,
        &common.filter,
    )?;
    let filter = ChangesFilter {
        since,
        min_severity,
        limit,
    };
    let report = read_changes(&ctx, &filter);
    serde_json::to_value(report).map_err(|e| ToolExecError::Business(e.to_string()))
}

async fn call_remote_probe(
    args: &Map<String, Value>,
    data_dir_override: Option<&Path>,
) -> Result<Value, ToolExecError> {
    let common = parse_common_args(
        args,
        &["root", "group", "repo", "host", "pinned", "persist"],
    )?;
    let persist = optional_bool(args, "persist")?.unwrap_or(true);
    let data_dir = resolve_data_dir(data_dir_override)?;
    let cfg = load_remote_config(&data_dir)?;
    let ctx = discover_workspace(
        common.root.as_deref(),
        Some(&data_dir),
        &cfg,
        &common.filter,
    )?;
    let report = run_probe(&ctx, &cfg, persist).await?;
    serde_json::to_value(report).map_err(|e| ToolExecError::Business(e.to_string()))
}

async fn call_remote_sync(
    args: &Map<String, Value>,
    data_dir_override: Option<&Path>,
) -> Result<Value, ToolExecError> {
    let common = parse_common_args(
        args,
        &["root", "group", "repo", "host", "pinned", "persist"],
    )?;
    let persist = optional_bool(args, "persist")?.unwrap_or(true);
    let data_dir = resolve_data_dir(data_dir_override)?;
    let cfg = load_remote_config(&data_dir)?;
    let ctx = discover_workspace(
        common.root.as_deref(),
        Some(&data_dir),
        &cfg,
        &common.filter,
    )?;
    let report = run_sync(&ctx, &cfg, persist).await?;
    serde_json::to_value(report).map_err(|e| ToolExecError::Business(e.to_string()))
}

async fn call_remote_refresh(
    args: &Map<String, Value>,
    data_dir_override: Option<&Path>,
) -> Result<Value, ToolExecError> {
    let common = parse_common_args(
        args,
        &[
            "root",
            "group",
            "repo",
            "host",
            "pinned",
            "minAgeSeconds",
            "smart",
            "fetchDrifted",
            "persist",
        ],
    )?;
    let min_age_opt = optional_u64(args, "minAgeSeconds", 86_400)?;
    let smart = optional_bool(args, "smart")?.unwrap_or(false);
    if smart && min_age_opt.is_some_and(|v| v > 0) {
        return Err(ToolExecError::InvalidParams(
            "Cannot combine 'smart: true' with non-zero 'minAgeSeconds'".into(),
        ));
    }
    let policy = if smart {
        RefreshPolicy::Smart
    } else {
        RefreshPolicy::Fixed(Duration::from_secs(min_age_opt.unwrap_or(0)))
    };
    let fetch_drifted = optional_bool(args, "fetchDrifted")?.unwrap_or(false);
    let persist = optional_bool(args, "persist")?.unwrap_or(true);
    let data_dir = resolve_data_dir(data_dir_override)?;
    let cfg = load_remote_config(&data_dir)?;
    let ctx = discover_workspace(
        common.root.as_deref(),
        Some(&data_dir),
        &cfg,
        &common.filter,
    )?;
    let report = run_refresh(&ctx, &cfg, policy, fetch_drifted, persist).await?;
    serde_json::to_value(report).map_err(|e| ToolExecError::Business(e.to_string()))
}

async fn call_remote_fetch(
    args: &Map<String, Value>,
    data_dir_override: Option<&Path>,
) -> Result<Value, ToolExecError> {
    let common = parse_common_args(
        args,
        &[
            "root",
            "group",
            "repo",
            "host",
            "pinned",
            "driftedOnly",
            "persist",
        ],
    )?;
    let drifted_only = optional_bool(args, "driftedOnly")?.unwrap_or(true);
    let persist = optional_bool(args, "persist")?.unwrap_or(true);
    let data_dir = resolve_data_dir(data_dir_override)?;
    let cfg = load_remote_config(&data_dir)?;
    let ctx = discover_workspace(
        common.root.as_deref(),
        Some(&data_dir),
        &cfg,
        &common.filter,
    )?;
    let report = run_fetch(&ctx, &cfg, drifted_only, persist).await?;
    serde_json::to_value(report).map_err(|e| ToolExecError::Business(e.to_string()))
}

fn tool_success(req_id: Value, structured: Value) -> Value {
    let text = serde_json::to_string(&structured).unwrap_or_else(|_| "{}".to_string());
    jsonrpc_result(
        req_id,
        json!({
            "content": [{ "type": "text", "text": text }],
            "structuredContent": structured,
            "isError": false
        }),
    )
}

fn tool_error(req_id: Value, message: &str) -> Value {
    let clean = sanitize_message(message);
    jsonrpc_result(
        req_id,
        json!({
            "content": [{ "type": "text", "text": clean }],
            "isError": true
        }),
    )
}

fn jsonrpc_result(id: Value, result: Value) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": result
    })
}

fn jsonrpc_error(id: Value, code: i64, message: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": {
            "code": code,
            "message": sanitize_message(message)
        }
    })
}

fn tool_definitions() -> Value {
    json!([
        {
            "name": "remote_hosts",
            "description": "List detected Git remote hosts across the Repo Observatory workspace, their resolved forge provider (gitlab, github, or git), and authentication readiness without making network calls.",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "root": { "type": "string", "maxLength": 512, "description": "Optional workspace root path override (defaults to Repo Observatory settings.json)." },
                    "group": { "type": "string", "maxLength": 128, "description": "Optional Repo Observatory group ID or name." },
                    "host": { "type": "string", "maxLength": 256, "description": "Optional remote hostname filter." },
                    "pinned": { "type": "boolean", "description": "Restrict to pinned repositories from settings.json." }
                }
            },
            "annotations": {
                "readOnlyHint": true,
                "destructiveHint": false,
                "idempotentHint": true,
                "openWorldHint": false
            }
        },
        {
            "name": "remote_doctor",
            "description": "Diagnose remote host readiness end-to-end: DNS resolution, OS native TLS certificate validation, glab/gh/env authentication, and lightweight GitLab/GitHub GraphQL/REST smoke check with latency and actionable hints.",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "root": { "type": "string", "maxLength": 512, "description": "Optional workspace root path override." },
                    "group": { "type": "string", "maxLength": 128, "description": "Optional Repo Observatory group ID or name." },
                    "host": { "type": "string", "maxLength": 256, "description": "Optional remote hostname or configured alias to diagnose (works even without a workspace root)." },
                    "pinned": { "type": "boolean", "description": "Restrict to hosts used by pinned repositories." }
                }
            },
            "annotations": {
                "readOnlyHint": true,
                "destructiveHint": false,
                "idempotentHint": true,
                "openWorldHint": true
            }
        },
        {
            "name": "remote_status",
            "description": "Read the cached remote-snapshot.json locally (zero network) for drifted remotes, open GitLab MRs / GitHub PRs, unresolved review discussions, live current-branch / agent/* MR correlation, CI status, and latest releases.",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "root": { "type": "string", "maxLength": 512, "description": "Optional workspace root path override." },
                    "group": { "type": "string", "maxLength": 128, "description": "Optional Repo Observatory group ID or name." },
                    "repo": { "type": "string", "maxLength": 256, "description": "Optional single repository selector (20-hex id, relative path, or unique name)." },
                    "host": { "type": "string", "maxLength": 256, "description": "Optional remote hostname filter." },
                    "pinned": { "type": "boolean", "description": "Restrict to pinned repositories." },
                    "onlyDrifted": { "type": "boolean", "description": "Return only repositories whose remote moved ahead of local tracking refs." },
                    "onlyOpenRequests": { "type": "boolean", "description": "Return only repositories with open MRs or PRs." },
                    "onlyCiFailed": { "type": "boolean", "description": "Return only repositories whose default-branch CI failed." },
                    "onlyUnresolved": { "type": "boolean", "description": "Return only repositories with unresolved MR/PR review discussions." },
                    "onlyCurrentBranchMr": { "type": "boolean", "description": "Return only repositories with an open MR/PR matching the live local current branch." },
                    "onlySubmoduleDrifted": { "type": "boolean", "description": "Return only repositories whose declared .gitmodules remote moved ahead of its pinned commit." }
                }
            },
            "annotations": {
                "readOnlyHint": true,
                "destructiveHint": false,
                "idempotentHint": true,
                "openWorldHint": false
            }
        },
        {
            "name": "remote_changes",
            "description": "Read recent state transitions recorded in remote-events.json locally (zero network): CI failures/recoveries, new or conflicted MR/PRs, increased unresolved discussions, origin drift, submodule drift, and new releases.",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "root": { "type": "string", "maxLength": 512, "description": "Optional workspace root path override." },
                    "group": { "type": "string", "maxLength": 128, "description": "Optional Repo Observatory group ID or name." },
                    "repo": { "type": "string", "maxLength": 256, "description": "Optional single repository selector (20-hex id, relative path, or unique name)." },
                    "host": { "type": "string", "maxLength": 256, "description": "Optional remote hostname filter." },
                    "pinned": { "type": "boolean", "description": "Restrict to pinned repositories." },
                    "since": { "type": "string", "maxLength": 32, "description": "Optional lookback window such as '15m', '2h', '7d' (max 30d)." },
                    "severity": { "type": "string", "enum": ["info", "warning", "critical"], "description": "Optional minimum severity filter." },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 200, "description": "Maximum number of events to return (default 50)." }
                }
            },
            "annotations": {
                "readOnlyHint": true,
                "destructiveHint": false,
                "idempotentHint": true,
                "openWorldHint": false
            }
        },
        {
            "name": "remote_probe",
            "description": "Run strictly zero-write `git ls-remote` probes across selected repositories (per-host bounded concurrency and circuit breaker) to detect drifted origins, gone upstreams, and latest tags without modifying `.git/`.",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "root": { "type": "string", "maxLength": 512, "description": "Optional workspace root path override." },
                    "group": { "type": "string", "maxLength": 128, "description": "Optional Repo Observatory group ID or name." },
                    "repo": { "type": "string", "maxLength": 256, "description": "Optional single repository selector (20-hex id, relative path, or unique name)." },
                    "host": { "type": "string", "maxLength": 256, "description": "Optional remote hostname filter." },
                    "pinned": { "type": "boolean", "description": "Restrict to pinned repositories." },
                    "persist": { "type": "boolean", "description": "Persist results into remote-snapshot.json (default true)." }
                }
            },
            "annotations": {
                "readOnlyHint": true,
                "destructiveHint": false,
                "idempotentHint": true,
                "openWorldHint": true
            }
        },
        {
            "name": "remote_sync",
            "description": "Fetch read-only forge intelligence from GitLab (cloud and self-hosted) and GitHub via batched GraphQL/REST: open MRs/PRs, review state, merge conflicts, CI status + failed jobs, last 5 remote commits, and latest release.",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "root": { "type": "string", "maxLength": 512, "description": "Optional workspace root path override." },
                    "group": { "type": "string", "maxLength": 128, "description": "Optional Repo Observatory group ID or name." },
                    "repo": { "type": "string", "maxLength": 256, "description": "Optional single repository selector (20-hex id, relative path, or unique name)." },
                    "host": { "type": "string", "maxLength": 256, "description": "Optional remote hostname filter." },
                    "pinned": { "type": "boolean", "description": "Restrict to pinned repositories." },
                    "persist": { "type": "boolean", "description": "Persist results into remote-snapshot.json (default true)." }
                }
            },
            "annotations": {
                "readOnlyHint": true,
                "destructiveHint": false,
                "idempotentHint": true,
                "openWorldHint": true
            }
        },
        {
            "name": "remote_refresh",
            "description": "Combined one-shot probe + forge sync with optional fixed freshness TTL (`minAgeSeconds`) or 3-tier adaptive TTL (`smart`: hot=5m, warm=15m, cold=2h), and optional explicit `fetchDrifted` (default false).",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "root": { "type": "string", "maxLength": 512, "description": "Optional workspace root path override." },
                    "group": { "type": "string", "maxLength": 128, "description": "Optional Repo Observatory group ID or name." },
                    "repo": { "type": "string", "maxLength": 256, "description": "Optional single repository selector (20-hex id, relative path, or unique name)." },
                    "host": { "type": "string", "maxLength": 256, "description": "Optional remote hostname filter." },
                    "pinned": { "type": "boolean", "description": "Restrict to pinned repositories." },
                    "minAgeSeconds": { "type": "integer", "minimum": 0, "maximum": 86400, "description": "Skip probe/sync for repositories refreshed within this many seconds (default 0)." },
                    "smart": { "type": "boolean", "description": "Use 3-tier adaptive TTL (hot=5m pinned/grouped, warm=15m drifted/open MR/CI active/agent branch, cold=2h dormant). Cannot be combined with non-zero minAgeSeconds." },
                    "fetchDrifted": { "type": "boolean", "description": "Also run `git fetch --prune` on drifted repositories (default false)." },
                    "persist": { "type": "boolean", "description": "Persist results into remote-snapshot.json (default true)." }
                }
            },
            "annotations": {
                "readOnlyHint": false,
                "destructiveHint": false,
                "idempotentHint": true,
                "openWorldHint": true
            }
        },
        {
            "name": "remote_fetch",
            "description": "Explicitly run non-interactive `git fetch --prune --no-auto-gc` to refresh remote-tracking refs only (skips locked repositories, never mutates the working tree or HEAD). Defaults to driftedOnly=true (probes first and fetches only drifted repositories).",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "root": { "type": "string", "maxLength": 512, "description": "Optional workspace root path override." },
                    "group": { "type": "string", "maxLength": 128, "description": "Optional Repo Observatory group ID or name." },
                    "repo": { "type": "string", "maxLength": 256, "description": "Optional single repository selector (20-hex id, relative path, or unique name)." },
                    "host": { "type": "string", "maxLength": 256, "description": "Optional remote hostname filter." },
                    "pinned": { "type": "boolean", "description": "Restrict to pinned repositories." },
                    "driftedOnly": { "type": "boolean", "description": "Probe first and fetch only repositories whose origin moved (default true)." },
                    "persist": { "type": "boolean", "description": "Persist results into remote-snapshot.json (default true)." }
                }
            },
            "annotations": {
                "readOnlyHint": false,
                "destructiveHint": false,
                "idempotentHint": true,
                "openWorldHint": true
            }
        }
    ])
}
