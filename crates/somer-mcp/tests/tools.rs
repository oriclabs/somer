//! The MCP tools against a real SOMER server on a local port. The test plays
//! the worker (a worker-mode server), so no BioLang is needed.

use std::time::Duration;

use serde_json::{Value, json};
use somer_mcp::{Config, McpServer};
use somer_protocol::ExecutionMode;
use somer_server::{AppConfig, build_app};
use tempfile::TempDir;

struct Lab {
    url: String,
    http: reqwest::Client,
    _data: TempDir,
}

async fn lab() -> Lab {
    let data = TempDir::new().unwrap();
    let app = build_app(AppConfig {
        data_dir: data.path().to_path_buf(),
        biolang_bin: "bl".into(),
        tokens: "alice=user:alice:Alice;bob=user:bob:Bob;worker=worker:worker:Worker".to_string(),
        execution_mode: ExecutionMode::Worker,
        allowed_executors: vec!["biolang".to_string(), "shell".to_string()],
        max_concurrent_jobs: 1,
        default_job_ttl: None,
        cleanup_interval: Duration::from_secs(3_600),
        shutdown_timeout: Duration::from_secs(5),
        allow_unsafe_integrated_shell: false,
        cors_origins: Vec::new(),
    })
    .await
    .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    Lab {
        url,
        http: reqwest::Client::new(),
        _data: data,
    }
}

impl Lab {
    async fn worker(&self, method: reqwest::Method, path: &str) -> reqwest::RequestBuilder {
        self.http
            .request(method, format!("{}{path}", self.url))
            .bearer_auth("worker")
    }

    /// Runs the next queued job as a worker would: some output, a small
    /// table, a text file and a binary file, then success.
    async fn work(&self) -> String {
        let lease: Value = self
            .worker(reqwest::Method::POST, "/v1/worker/jobs:lease")
            .await
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let id = lease["job"]["job"]["id"]
            .as_str()
            .expect("a job to lease")
            .to_string();
        for event in [
            json!({ "kind": "output", "stream": "stdout", "data": "hello from the job\n" }),
            json!({ "kind": "result", "data": "{\"kind\":\"table\",\"columns\":[\"gene\",\"count\"],\"rows\":[[{\"kind\":\"string\",\"value\":\"TP53\"},{\"kind\":\"integer\",\"value\":4}],[{\"kind\":\"string\",\"value\":\"EGFR\"},{\"kind\":\"integer\",\"value\":12}]]}" }),
        ] {
            let sent = self
                .worker(
                    reqwest::Method::POST,
                    &format!("/v1/worker/jobs/{id}/events"),
                )
                .await
                .json(&event)
                .send()
                .await
                .unwrap();
            assert_eq!(sent.status(), 204);
        }
        for (name, body) in [
            ("reports/summary.txt", b"GC content: 0.67\n".to_vec()),
            ("plot.bin", vec![0, 1, 2, 0, 255]),
        ] {
            let sent = self
                .worker(
                    reqwest::Method::PUT,
                    &format!("/v1/worker/jobs/{id}/artifacts/{name}"),
                )
                .await
                .body(body)
                .send()
                .await
                .unwrap();
            assert_eq!(sent.status(), 201);
        }
        let finished = self
            .worker(
                reqwest::Method::POST,
                &format!("/v1/worker/jobs/{id}/finish"),
            )
            .await
            .json(&json!({ "status": "succeeded", "exitCode": 0 }))
            .send()
            .await
            .unwrap();
        assert_eq!(finished.status(), 200);
        id
    }
}

fn mcp(
    lab: &Lab,
    token: &str,
    root: &std::path::Path,
    allow_shell: bool,
    read_only: bool,
) -> McpServer {
    McpServer::new(Config {
        server: lab.url.clone(),
        token: token.to_string(),
        root: root.to_path_buf(),
        allow_shell,
        read_only,
    })
    .unwrap()
}

/// Calls a tool: its reply parsed as JSON (or as a string), and isError.
async fn call(server: &McpServer, name: &str, arguments: Value) -> (Value, bool) {
    let reply = server
        .handle_message(&json!({
            "jsonrpc": "2.0", "id": 7, "method": "tools/call",
            "params": { "name": name, "arguments": arguments }
        }))
        .await
        .expect("a reply");
    assert_eq!(reply["id"], 7, "{reply}");
    let result = &reply["result"];
    let text = result["content"][0]["text"]
        .as_str()
        .expect("text content")
        .to_string();
    let payload = serde_json::from_str(&text).unwrap_or(Value::String(text));
    (payload, result["isError"].as_bool().expect("isError"))
}

fn tool_names(reply: &Value) -> Vec<String> {
    reply["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap().to_string())
        .collect()
}

#[tokio::test]
async fn it_introduces_itself_and_lists_its_tools() {
    let lab = lab().await;
    let root = TempDir::new().unwrap();
    let server = mcp(&lab, "alice", root.path(), false, false);
    let init = server
        .handle_message(&json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {} }))
        .await
        .unwrap();
    assert_eq!(init["result"]["serverInfo"]["name"], "somer-mcp");
    assert!(init["result"]["capabilities"]["tools"].is_object());
    assert!(
        server
            .handle_message(&json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }))
            .await
            .is_none()
    );

    let list = server
        .handle_message(&json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list" }))
        .await
        .unwrap();
    let names = tool_names(&list);
    for tool in [
        "submit_job",
        "get_job",
        "list_jobs",
        "wait_for_job",
        "read_result",
        "list_artifacts",
        "read_artifact",
        "cancel_job",
    ] {
        assert!(
            names.contains(&tool.to_string()),
            "{tool} missing from {names:?}"
        );
    }
    for tool in list["result"]["tools"].as_array().unwrap() {
        assert!(
            tool["description"]
                .as_str()
                .is_some_and(|text| text.len() > 20),
            "{tool}"
        );
        assert_eq!(tool["inputSchema"]["type"], "object", "{tool}");
    }

    let unknown = server
        .handle_message(&json!({ "jsonrpc": "2.0", "id": 3, "method": "resources/list" }))
        .await
        .unwrap();
    assert_eq!(unknown["error"]["code"], -32601);
}

#[tokio::test]
async fn a_job_goes_from_submission_to_its_results_and_files() {
    let lab = lab().await;
    let root = TempDir::new().unwrap();
    let server = mcp(&lab, "alice", root.path(), false, false);

    let (job, error) = call(
        &server,
        "submit_job",
        json!({ "name": "GC content", "source": "print(1)" }),
    )
    .await;
    assert!(!error, "{job}");
    assert_eq!(job["status"], "queued");
    let id = job["id"].as_str().unwrap().to_string();

    // The worker gets to it while wait_for_job is waiting.
    let work = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        lab.work().await
    };
    let ((waited, error), worked) = tokio::join!(
        call(
            &server,
            "wait_for_job",
            json!({ "id": id, "timeout_seconds": 20 })
        ),
        work
    );
    assert_eq!(worked, id);
    assert!(!error, "{waited}");
    assert_eq!(waited["status"], "succeeded");
    assert_eq!(waited["exitCode"], 0);
    assert!(
        waited["stdout"]
            .as_str()
            .unwrap()
            .contains("hello from the job")
    );
    assert_eq!(waited["results"][0]["kind"], "table");

    let (page, error) = call(
        &server,
        "read_result",
        json!({ "id": id, "index": 0, "sort_column": 1, "descending": true }),
    )
    .await;
    assert!(!error, "{page}");
    assert_eq!(page["columns"], json!(["gene", "count"]));
    assert_eq!(page["rows"], json!([["EGFR", 12], ["TP53", 4]]));
    assert_eq!(page["more"], false);

    let (files, error) = call(&server, "list_artifacts", json!({ "id": id })).await;
    assert!(!error, "{files}");
    let names: Vec<&str> = files["artifacts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|a| a["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["plot.bin", "reports/summary.txt"]);

    let (text, error) = call(
        &server,
        "read_artifact",
        json!({ "id": id, "name": "reports/summary.txt" }),
    )
    .await;
    assert!(!error, "{text}");
    assert_eq!(text["text"], "GC content: 0.67\n");
    assert_eq!(text["size"], 17);
    assert_eq!(text["more"], false);

    let (part, _) = call(
        &server,
        "read_artifact",
        json!({ "id": id, "name": "reports/summary.txt", "offset": 3, "max_bytes": 7 }),
    )
    .await;
    assert_eq!(part["text"], "content");
    assert_eq!(part["more"], true);

    let (binary, error) = call(
        &server,
        "read_artifact",
        json!({ "id": id, "name": "plot.bin" }),
    )
    .await;
    assert!(!error, "{binary}");
    assert!(binary["text"].is_null(), "{binary}");
    assert!(
        binary["note"].as_str().unwrap().contains("not text"),
        "{binary}"
    );

    let (past, error) = call(
        &server,
        "read_artifact",
        json!({ "id": id, "name": "reports/summary.txt", "offset": 500 }),
    )
    .await;
    assert!(error);
    assert!(past.as_str().unwrap().contains("17 bytes"), "{past}");

    let (jobs, error) = call(&server, "list_jobs", json!({})).await;
    assert!(!error, "{jobs}");
    assert_eq!(jobs["jobs"][0]["id"], id.as_str());
    assert_eq!(jobs["jobs"][0]["status"], "succeeded");
}

#[tokio::test]
async fn inputs_are_uploaded_from_inside_the_root_only() {
    let lab = lab().await;
    let root = TempDir::new().unwrap();
    std::fs::create_dir_all(root.path().join("data")).unwrap();
    std::fs::write(root.path().join("data/reads.fa"), ">r1\nACGT\n").unwrap();
    let server = mcp(&lab, "alice", root.path(), false, false);

    let (outside, error) = call(
        &server,
        "submit_job",
        json!({ "name": "escape", "source": "1", "inputs": [{ "path": "x.txt", "local_path": "../secret.txt" }] }),
    )
    .await;
    assert!(error);
    assert!(outside.as_str().unwrap().contains("--root"), "{outside}");
    let (jobs, _) = call(&server, "list_jobs", json!({})).await;
    assert_eq!(jobs["jobs"], json!([]), "a refused job must not be created");

    let (job, error) = call(
        &server,
        "submit_job",
        json!({ "name": "with input", "source": "1", "inputs": [{ "path": "data/reads.fa", "local_path": "data/reads.fa" }] }),
    )
    .await;
    assert!(!error, "{job}");
    assert_eq!(
        job["status"], "queued",
        "inputs uploaded and the job released"
    );
    let id = job["id"].as_str().unwrap();
    let lease: Value = lab
        .worker(reqwest::Method::POST, "/v1/worker/jobs:lease")
        .await
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(lease["job"]["job"]["id"], id);
    let input = lab
        .worker(
            reqwest::Method::GET,
            &format!("/v1/worker/jobs/{id}/inputs/data/reads.fa"),
        )
        .await
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert_eq!(input, ">r1\nACGT\n");
}

#[tokio::test]
async fn shell_jobs_need_allow_shell() {
    let lab = lab().await;
    let root = TempDir::new().unwrap();
    let (refused, error) = call(
        &mcp(&lab, "alice", root.path(), false, false),
        "submit_job",
        json!({ "name": "ls", "command": "ls" }),
    )
    .await;
    assert!(error);
    assert!(
        refused.as_str().unwrap().contains("--allow-shell"),
        "{refused}"
    );

    let (job, error) = call(
        &mcp(&lab, "alice", root.path(), true, false),
        "submit_job",
        json!({ "name": "ls", "command": "ls" }),
    )
    .await;
    assert!(!error, "{job}");
    assert_eq!(job["executor"], "shell");
}

#[tokio::test]
async fn read_only_lists_and_refuses_no_tools_that_change_anything() {
    let lab = lab().await;
    let root = TempDir::new().unwrap();
    let server = mcp(&lab, "alice", root.path(), false, true);
    let list = server
        .handle_message(&json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list" }))
        .await
        .unwrap();
    let names = tool_names(&list);
    assert!(
        !names.contains(&"submit_job".to_string()) && !names.contains(&"cancel_job".to_string()),
        "{names:?}"
    );
    let (refused, error) = call(&server, "submit_job", json!({ "name": "x", "source": "1" })).await;
    assert!(error);
    assert!(refused.as_str().unwrap().contains("read-only"), "{refused}");
}

#[tokio::test]
async fn waiting_gives_up_politely_and_cancel_stops_the_job() {
    let lab = lab().await;
    let root = TempDir::new().unwrap();
    let server = mcp(&lab, "alice", root.path(), false, false);
    let (job, _) = call(
        &server,
        "submit_job",
        json!({ "name": "slow", "source": "1" }),
    )
    .await;
    let id = job["id"].as_str().unwrap();

    let started = std::time::Instant::now();
    let (waited, error) = call(
        &server,
        "wait_for_job",
        json!({ "id": id, "timeout_seconds": 1 }),
    )
    .await;
    assert!(!error, "{waited}");
    assert_eq!(waited["status"], "queued");
    assert!(
        waited["note"].as_str().unwrap().contains("still"),
        "{waited}"
    );
    assert!(started.elapsed() < Duration::from_secs(5));

    let (cancelled, error) = call(&server, "cancel_job", json!({ "id": id })).await;
    assert!(!error, "{cancelled}");
    assert_eq!(cancelled["status"], "cancelled");
}

#[tokio::test]
async fn another_users_job_is_not_found_and_bad_arguments_say_why() {
    let lab = lab().await;
    let root = TempDir::new().unwrap();
    let alice = mcp(&lab, "alice", root.path(), false, false);
    let bob = mcp(&lab, "bob", root.path(), false, false);
    let (job, _) = call(
        &alice,
        "submit_job",
        json!({ "name": "mine", "source": "1" }),
    )
    .await;

    let (missing, error) = call(&bob, "get_job", json!({ "id": job["id"] })).await;
    assert!(error);
    assert!(
        missing
            .as_str()
            .unwrap()
            .to_lowercase()
            .contains("not found"),
        "{missing}"
    );

    let (bad, error) = call(&alice, "get_job", json!({})).await;
    assert!(error);
    assert!(bad.as_str().unwrap().contains("id"), "{bad}");

    let (bad, error) = call(&alice, "submit_job", json!({ "name": "neither" })).await;
    assert!(error);
    assert!(bad.as_str().unwrap().contains("source"), "{bad}");

    let wrong_token = mcp(&lab, "nobody", root.path(), false, false);
    let (refused, error) = call(&wrong_token, "list_jobs", json!({})).await;
    assert!(error);
    assert!(refused.as_str().unwrap().contains("401"), "{refused}");
}
