use std::io::Cursor;

use serde_json::Value;

use repo_observatory_remote::mcp::serve_streams;

async fn exchange(input: &str, data_dir: &std::path::Path) -> Vec<Value> {
    let mut reader = Cursor::new(input.as_bytes());
    let mut out = Vec::new();
    serve_streams(&mut reader, &mut out, Some(data_dir))
        .await
        .unwrap();
    String::from_utf8(out)
        .unwrap()
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

#[tokio::test]
async fn mcp_handles_initialize_tools_list_batch_and_strict_validation() {
    let dir = tempfile::tempdir().unwrap();
    let input = concat!(
        "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{\"protocolVersion\":\"2025-11-25\"}}\n",
        "{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n",
        "[{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"ping\"},{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"tools/list\"}]\n",
        "{\"jsonrpc\":\"2.0\",\"id\":4,\"method\":\"tools/call\",\"params\":{\"name\":\"remote_status\",\"arguments\":{\"unknownKey\":true}}}\n",
        "{\"jsonrpc\":\"2.0\",\"id\":5,\"method\":\"tools/call\",\"params\":{\"name\":\"does_not_exist\",\"arguments\":{}}}\n"
    );

    let responses = exchange(input, dir.path()).await;
    assert_eq!(responses.len(), 4);

    assert_eq!(responses[0]["id"], 1);
    assert_eq!(responses[0]["result"]["protocolVersion"], "2025-11-25");
    assert_eq!(
        responses[0]["result"]["serverInfo"]["name"],
        "repo-observatory-remote"
    );

    // Batch response (ping + tools/list)
    let batch = responses[1].as_array().unwrap();
    assert_eq!(batch.len(), 2);
    assert_eq!(batch[0]["id"], 2);
    let tools = batch[1]["result"]["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 8);
    let names: Vec<&str> = tools.iter().map(|t| t["name"].as_str().unwrap()).collect();
    assert_eq!(
        names,
        vec![
            "remote_hosts",
            "remote_doctor",
            "remote_status",
            "remote_changes",
            "remote_probe",
            "remote_sync",
            "remote_refresh",
            "remote_fetch"
        ]
    );

    // Unknown argument rejected with -32602
    assert_eq!(responses[2]["id"], 4);
    assert_eq!(responses[2]["error"]["code"], -32602);

    // Unknown tool rejected with -32602
    assert_eq!(responses[3]["id"], 5);
    assert_eq!(responses[3]["error"]["code"], -32602);
}

#[tokio::test]
async fn mcp_remote_hosts_and_status_return_structured_content() {
    let tmp = tempfile::tempdir().unwrap();
    let workspace = tmp.path().join("workspace");
    let data_dir = tmp.path().join("appdata");
    std::fs::create_dir_all(&workspace).unwrap();
    std::fs::create_dir_all(&data_dir).unwrap();

    let req = serde_json::json!({
        "jsonrpc": "2.0",
        "id": "h1",
        "method": "tools/call",
        "params": {
            "name": "remote_hosts",
            "arguments": {
                "root": workspace.to_str().unwrap()
            }
        }
    });
    let responses = exchange(&format!("{req}\n"), &data_dir).await;
    assert_eq!(responses.len(), 1);
    assert_eq!(responses[0]["result"]["isError"], false);
    assert_eq!(
        responses[0]["result"]["structuredContent"]["totalRepositories"],
        0
    );

    // Reject conflicting smart=true + non-zero minAgeSeconds with -32602
    let bad_refresh = serde_json::json!({
        "jsonrpc": "2.0",
        "id": "r-bad",
        "method": "tools/call",
        "params": {
            "name": "remote_refresh",
            "arguments": {
                "root": workspace.to_str().unwrap(),
                "smart": true,
                "minAgeSeconds": 60
            }
        }
    });
    let err_responses = exchange(&format!("{bad_refresh}\n"), &data_dir).await;
    assert_eq!(err_responses[0]["error"]["code"], -32602);

    // remote_changes returns structured offline response and validates severity
    let changes_req = serde_json::json!({
        "jsonrpc": "2.0",
        "id": "c1",
        "method": "tools/call",
        "params": {
            "name": "remote_changes",
            "arguments": {
                "root": workspace.to_str().unwrap(),
                "since": "24h",
                "severity": "warning"
            }
        }
    });
    let changes_resp = exchange(&format!("{changes_req}\n"), &data_dir).await;
    assert_eq!(changes_resp[0]["result"]["isError"], false);
    assert_eq!(
        changes_resp[0]["result"]["structuredContent"]["logPresent"],
        false
    );
}
