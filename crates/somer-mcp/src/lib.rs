//! An MCP server that lets an AI assistant use SOMER: submit BioLang jobs,
//! wait for them, and read their output, results and files.
//!
//! It speaks JSON-RPC 2.0 over standard input and output, one message per
//! line, like `bl mcp`, and talks to SOMER through the same HTTP API that
//! Studio and Desktop use. It holds no state of its own: jobs live in SOMER,
//! so an assistant can come back to one in a later conversation.

use std::path::PathBuf;
use std::time::Duration;

use anyhow::Context;
use futures_util::StreamExt;
use reqwest::{Method, StatusCode, Url, header};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncSeekExt, SeekFrom};

pub const PROTOCOL_VERSION: &str = "2024-11-05";

/// Characters of a job's stdout and stderr shown, from the end.
const OUTPUT_TAIL: usize = 8_000;
/// Table rows shown inline in a job; read_result pages through the rest.
const INLINE_ROWS: usize = 5;
/// Inline result data longer than this (an SVG plot, say) is described,
/// not shown.
const INLINE_DATA: usize = 2_000;
const UPLOAD_CHUNK: u64 = 8 * 1024 * 1024;
const DEFAULT_ARTIFACT_BYTES: u64 = 64 * 1024;
const MAX_ARTIFACT_BYTES: u64 = 1024 * 1024;

pub struct Config {
    /// SOMER's address, such as http://127.0.0.1:8787.
    pub server: String,
    /// A user token for that server.
    pub token: String,
    /// The folder whose files may be uploaded as job inputs.
    pub root: PathBuf,
    /// Whether shell jobs may be submitted.
    pub allow_shell: bool,
    /// Whether to leave out the tools that submit or cancel jobs.
    pub read_only: bool,
}

pub struct McpServer {
    config: Config,
    base: Url,
    http: reqwest::Client,
}

type ToolResult = Result<Value, String>;

impl McpServer {
    pub fn new(config: Config) -> anyhow::Result<Self> {
        let base = Url::parse(config.server.trim_end_matches('/'))
            .with_context(|| format!("{} is not a server address", config.server))?;
        anyhow::ensure!(
            matches!(base.scheme(), "http" | "https") && !base.cannot_be_a_base(),
            "{} is not an http or https server address",
            config.server
        );
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .build()
            .context("cannot build the HTTP client")?;
        Ok(Self { config, base, http })
    }

    /// Answers one JSON-RPC message; `None` for a notification.
    pub async fn handle_message(&self, message: &Value) -> Option<Value> {
        let method = message.get("method").and_then(Value::as_str).unwrap_or("");
        let id = message.get("id").cloned()?;
        if method.starts_with("notifications/") {
            return None;
        }
        let params = message.get("params").cloned().unwrap_or_else(|| json!({}));
        let result = match method {
            "initialize" => json!({
                "protocolVersion": PROTOCOL_VERSION,
                "capabilities": { "tools": {} },
                "serverInfo": { "name": "somer-mcp", "version": env!("CARGO_PKG_VERSION") },
                "instructions": "Runs BioLang jobs on the user's SOMER server. Submit with submit_job, then wait_for_job; read tables with read_result and files with read_artifact. Jobs persist, so a job id stays valid in later conversations."
            }),
            "ping" => json!({}),
            "tools/list" => json!({ "tools": self.tool_definitions() }),
            "tools/call" => {
                let name = params.get("name").and_then(Value::as_str).unwrap_or("");
                let arguments = params
                    .get("arguments")
                    .cloned()
                    .unwrap_or_else(|| json!({}));
                let (text, is_error) = match self.call_tool(name, &arguments).await {
                    Ok(Value::String(text)) => (text, false),
                    Ok(value) => (
                        serde_json::to_string_pretty(&value).unwrap_or_default(),
                        false,
                    ),
                    Err(message) => (message, true),
                };
                json!({ "content": [{ "type": "text", "text": text }], "isError": is_error })
            }
            _ => {
                return Some(json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "error": { "code": -32601, "message": format!("Method not found: {method}") }
                }));
            }
        };
        Some(json!({ "jsonrpc": "2.0", "id": id, "result": result }))
    }

    fn tool_definitions(&self) -> Vec<Value> {
        let id = json!({ "type": "string", "description": "The job's id, from submit_job or list_jobs." });
        let mut tools = vec![
            json!({
                "name": "submit_job",
                "description": "Run BioLang code (or, if allowed, a shell command) as a job on the user's SOMER server. Returns at once with the job's id; follow it with wait_for_job. Local files to analyse go in inputs: they are uploaded from the folder somer-mcp was given.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "name": { "type": "string", "description": "A short name for the job, shown to the user." },
                        "source": { "type": "string", "description": "The BioLang code to run." },
                        "command": { "type": "string", "description": "A shell command to run instead of BioLang. Only when somer-mcp was started with --allow-shell." },
                        "entrypoint": { "type": "string", "description": "The file name source runs as. Default main.bl." },
                        "files": {
                            "type": "array",
                            "description": "More source files beside the entry point, for imports.",
                            "items": { "type": "object", "properties": { "path": { "type": "string" }, "content": { "type": "string" } }, "required": ["path", "content"] }
                        },
                        "inputs": {
                            "type": "array",
                            "description": "Local files the job reads: local_path is relative to somer-mcp's folder, path is where the job sees it.",
                            "items": { "type": "object", "properties": { "path": { "type": "string" }, "local_path": { "type": "string" } }, "required": ["path", "local_path"] }
                        },
                        "profile": { "type": "string", "description": "Resource profile: standard, high-memory or gpu." },
                        "priority": { "type": "integer", "minimum": -100, "maximum": 100 },
                        "tags": { "type": "object", "additionalProperties": { "type": "string" } },
                        "depends_on": { "type": "array", "items": { "type": "string" }, "description": "Ids of jobs that must succeed first." }
                    },
                    "required": ["name"]
                }
            }),
            json!({
                "name": "wait_for_job",
                "description": "Wait for a job to finish, up to timeout_seconds, then give its state, the end of its output, and its results. If it is still running, say so; call again to keep waiting.",
                "inputSchema": {
                    "type": "object",
                    "properties": { "id": id, "timeout_seconds": { "type": "integer", "minimum": 1, "maximum": 600, "default": 60 } },
                    "required": ["id"]
                }
            }),
            json!({
                "name": "get_job",
                "description": "A job's state now: status, exit code, the end of its stdout and stderr, and a summary of each result.",
                "inputSchema": { "type": "object", "properties": { "id": id }, "required": ["id"] }
            }),
            json!({
                "name": "list_jobs",
                "description": "The user's jobs, newest first.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "status": { "type": "string", "enum": ["staging", "queued", "running", "succeeded", "failed", "cancelled"] },
                        "tag": { "type": "string", "description": "key, key=value or key:value." },
                        "limit": { "type": "integer", "minimum": 1, "maximum": 100, "default": 20 }
                    }
                }
            }),
            json!({
                "name": "read_result",
                "description": "A page of rows from a table a job returned, by the result's index in the job. Can search, and sort by a column.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "id": id,
                        "index": { "type": "integer", "minimum": 0, "description": "The result's index, from get_job." },
                        "offset": { "type": "integer", "minimum": 0, "default": 0 },
                        "limit": { "type": "integer", "minimum": 1, "maximum": 200, "default": 50 },
                        "search": { "type": "string", "description": "Only rows containing this text." },
                        "sort_column": { "type": "integer", "minimum": 0 },
                        "descending": { "type": "boolean" }
                    },
                    "required": ["id", "index"]
                }
            }),
            json!({
                "name": "list_artifacts",
                "description": "The files a job wrote, with their sizes and SHA-256.",
                "inputSchema": { "type": "object", "properties": { "id": id }, "required": ["id"] }
            }),
            json!({
                "name": "read_artifact",
                "description": "Read part of a text file a job wrote. Large files are read a piece at a time with offset; binary files are not shown.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "id": id,
                        "name": { "type": "string", "description": "The file's name, from list_artifacts." },
                        "offset": { "type": "integer", "minimum": 0, "default": 0 },
                        "max_bytes": { "type": "integer", "minimum": 1, "maximum": MAX_ARTIFACT_BYTES, "default": DEFAULT_ARTIFACT_BYTES }
                    },
                    "required": ["id", "name"]
                }
            }),
            json!({
                "name": "cancel_job",
                "description": "Cancel a job that has not finished.",
                "inputSchema": { "type": "object", "properties": { "id": id }, "required": ["id"] }
            }),
        ];
        if self.config.read_only {
            tools
                .retain(|tool| !matches!(tool["name"].as_str(), Some("submit_job" | "cancel_job")));
        }
        tools
    }

    async fn call_tool(&self, name: &str, args: &Value) -> ToolResult {
        if self.config.read_only && matches!(name, "submit_job" | "cancel_job") {
            return Err(format!(
                "somer-mcp was started read-only, so {name} is not available."
            ));
        }
        match name {
            "submit_job" => self.submit_job(args).await,
            "wait_for_job" => self.wait_for_job(args).await,
            "get_job" => {
                let id = job_id(args)?;
                Ok(job_summary(
                    &self
                        .call(Method::GET, &["v1", "jobs", &id], &[], None)
                        .await?,
                ))
            }
            "list_jobs" => self.list_jobs(args).await,
            "read_result" => self.read_result(args).await,
            "list_artifacts" => self.list_artifacts(args).await,
            "read_artifact" => self.read_artifact(args).await,
            "cancel_job" => {
                let id = job_id(args)?;
                Ok(job_summary(
                    &self
                        .call(Method::POST, &["v1", "jobs", &id, "cancel"], &[], None)
                        .await?,
                ))
            }
            _ => Err(format!("There is no tool called {name}.")),
        }
    }

    // ------------------------------------------------------------ tools

    async fn submit_job(&self, args: &Value) -> ToolResult {
        let name = text(args, "name")?;
        let source = optional_text(args, "source");
        let command = optional_text(args, "command");
        let shell = match (&source, &command) {
            (Some(_), Some(_)) => {
                return Err(
                    "Give source (BioLang code) or command (a shell command), not both.".into(),
                );
            }
            (None, None) => {
                return Err(
                    "Give source, the BioLang code to run, or command, a shell command.".into(),
                );
            }
            (None, Some(_)) => true,
            (Some(_), None) => false,
        };
        if shell && !self.config.allow_shell {
            return Err("Shell jobs are off. They run with the permissions of the account that runs SOMER, so the user has to start somer-mcp with --allow-shell to allow them.".into());
        }

        // Read every input before submitting, so a refused one leaves no job.
        let mut inputs = Vec::new();
        for input in args
            .get("inputs")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            let path = text(input, "path")?;
            relative_parts("path", &path)?;
            let local = self.local_file(&text(input, "local_path")?).await?;
            inputs.push((path, local));
        }

        let mut body = Map::new();
        body.insert("name".into(), json!(name));
        body.insert(
            "executor".into(),
            json!(if shell { "shell" } else { "biolang" }),
        );
        body.insert(
            "entrypoint".into(),
            json!(
                optional_text(args, "entrypoint").unwrap_or_else(|| if shell {
                    "command.sh"
                } else {
                    "main.bl"
                }
                .to_string())
            ),
        );
        body.insert("source".into(), json!(source.unwrap_or_default()));
        if let Some(command) = command {
            body.insert("command".into(), json!(command));
        }
        if let Some(files) = args.get("files").filter(|files| !files.is_null()) {
            body.insert("sourceFiles".into(), files.clone());
        }
        if !inputs.is_empty() {
            let declared: Vec<Value> = inputs
                .iter()
                .map(|(path, local)| json!({ "path": path, "size": local.size, "sha256": local.sha256 }))
                .collect();
            body.insert("inputFiles".into(), json!(declared));
        }
        if let Some(profile) = optional_text(args, "profile") {
            body.insert("resources".into(), json!({ "profile": profile }));
        }
        for (from, to) in [
            ("priority", "priority"),
            ("tags", "tags"),
            ("depends_on", "dependsOn"),
        ] {
            if let Some(value) = args.get(from).filter(|value| !value.is_null()) {
                body.insert(to.into(), value.clone());
            }
        }

        let mut job = self
            .call(
                Method::POST,
                &["v1", "jobs"],
                &[],
                Some(&Value::Object(body)),
            )
            .await?;
        if !inputs.is_empty() {
            let id = job["id"].as_str().unwrap_or_default().to_string();
            for (path, local) in &inputs {
                self.upload(&id, path, local).await?;
            }
            job = self
                .call(
                    Method::POST,
                    &["v1", "jobs", &id, "inputs:complete"],
                    &[],
                    None,
                )
                .await?;
        }
        let mut summary = job_summary(&job);
        summary["next"] = json!("Call wait_for_job with this id to wait for it to finish.");
        Ok(summary)
    }

    async fn wait_for_job(&self, args: &Value) -> ToolResult {
        let id = job_id(args)?;
        let seconds = number(args, "timeout_seconds", Some(60), 1, 600)?;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(seconds);
        if let Ok(Err(message)) = tokio::time::timeout_at(deadline, self.follow(&id)).await {
            return Err(message);
        }
        let job = self
            .call(Method::GET, &["v1", "jobs", &id], &[], None)
            .await?;
        let mut summary = job_summary(&job);
        let status = job["status"].as_str().unwrap_or("");
        if !matches!(status, "succeeded" | "failed" | "cancelled") {
            summary["note"] = json!(format!(
                "The job is still {status} after {seconds} seconds. Call wait_for_job again to keep waiting, or come back to it later with get_job."
            ));
        }
        Ok(summary)
    }

    /// Reads the job's event stream until it ends, which it does when the
    /// job finishes. A dropped connection resumes after the last event seen.
    async fn follow(&self, id: &str) -> Result<(), String> {
        let mut last_event: Option<String> = None;
        loop {
            let mut request = self
                .http
                .get(self.url(&["v1", "jobs", id, "events"], &[]))
                .bearer_auth(&self.config.token);
            if let Some(last) = &last_event {
                request = request.header("Last-Event-ID", last);
            }
            let response = self.checked(request).await?;
            let mut stream = response.bytes_stream();
            let mut pending = String::new();
            let mut dropped = false;
            while let Some(chunk) = stream.next().await {
                let Ok(chunk) = chunk else {
                    dropped = true;
                    break;
                };
                pending.push_str(&String::from_utf8_lossy(&chunk));
                while let Some(end) = pending.find('\n') {
                    let line = pending[..end].trim_end_matches('\r').to_string();
                    pending.drain(..=end);
                    if let Some(value) = line.strip_prefix("id:") {
                        last_event = Some(value.trim().to_string());
                    }
                }
            }
            if !dropped {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    async fn list_jobs(&self, args: &Value) -> ToolResult {
        let mut query = vec![(
            "limit",
            number(args, "limit", Some(20), 1, 100)?.to_string(),
        )];
        for key in ["status", "tag"] {
            if let Some(value) = optional_text(args, key) {
                query.push((key, value));
            }
        }
        let listed = self
            .call(Method::GET, &["v1", "jobs"], &query, None)
            .await?;
        let jobs: Vec<Value> = listed["jobs"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|job| {
                pick(
                    job,
                    &[
                        "id",
                        "name",
                        "status",
                        "exitCode",
                        "createdAt",
                        "finishedAt",
                        "tags",
                    ],
                )
            })
            .collect();
        Ok(json!({ "jobs": jobs }))
    }

    async fn read_result(&self, args: &Value) -> ToolResult {
        let id = job_id(args)?;
        let index = number(args, "index", None, 0, u32::MAX as u64)?;
        let offset = number(args, "offset", Some(0), 0, u32::MAX as u64)?;
        let mut query = vec![
            ("offset", offset.to_string()),
            (
                "limit",
                number(args, "limit", Some(50), 1, 200)?.to_string(),
            ),
        ];
        if let Some(search) = optional_text(args, "search") {
            query.push(("search", search));
        }
        if args
            .get("sort_column")
            .is_some_and(|value| !value.is_null())
        {
            query.push((
                "sortColumn",
                number(args, "sort_column", None, 0, u32::MAX as u64)?.to_string(),
            ));
        }
        if let Some(descending) = args.get("descending").and_then(Value::as_bool) {
            query.push(("descending", descending.to_string()));
        }
        let page = self
            .call(
                Method::GET,
                &["v1", "jobs", &id, "results", &index.to_string()],
                &query,
                None,
            )
            .await?;
        let rows: Vec<Value> = page["rows"]
            .as_array()
            .into_iter()
            .flatten()
            .map(plain_row)
            .collect();
        let filtered = page["filteredRows"].as_u64().unwrap_or(0);
        Ok(json!({
            "name": page["name"],
            "columns": page["columns"],
            "rows": rows,
            "offset": offset,
            "totalRows": page["totalRows"],
            "filteredRows": filtered,
            "more": offset + (rows.len() as u64) < filtered,
        }))
    }

    async fn list_artifacts(&self, args: &Value) -> ToolResult {
        let id = job_id(args)?;
        let listed = self
            .call(Method::GET, &["v1", "jobs", &id, "artifacts"], &[], None)
            .await?;
        let files: Vec<Value> = listed["artifacts"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|file| pick(file, &["name", "size", "mediaType", "sha256"]))
            .collect();
        Ok(json!({ "artifacts": files }))
    }

    async fn read_artifact(&self, args: &Value) -> ToolResult {
        let id = job_id(args)?;
        let name = text(args, "name")?;
        let offset = number(args, "offset", Some(0), 0, u64::MAX / 2)?;
        let wanted = number(
            args,
            "max_bytes",
            Some(DEFAULT_ARTIFACT_BYTES),
            1,
            MAX_ARTIFACT_BYTES,
        )?;
        let mut segments = vec!["v1", "jobs", id.as_str(), "artifacts"];
        segments.extend(relative_parts("name", &name)?);
        let request = self
            .http
            .get(self.url(&segments, &[]))
            .bearer_auth(&self.config.token)
            .header(
                header::RANGE,
                format!("bytes={offset}-{}", offset + wanted - 1),
            );
        let response = request
            .send()
            .await
            .map_err(|error| self.unreachable(error))?;
        if response.status() == StatusCode::RANGE_NOT_SATISFIABLE {
            let size =
                total_size(&response).map_or_else(|| "?".to_string(), |size| size.to_string());
            return Err(format!(
                "Offset {offset} is past the end of {name}, which is {size} bytes."
            ));
        }
        let response = error_for_status(response).await?;
        let size = total_size(&response);
        let bytes = response
            .bytes()
            .await
            .map_err(|error| self.unreachable(error))?;
        let size = size.unwrap_or(offset + bytes.len() as u64);
        let binary = (offset == 0 && bytes.starts_with(&[0x1f, 0x8b]))
            || bytes.iter().take(8192).any(|byte| *byte == 0);
        // A character cut in half at the end is left for the next call, so
        // only the bytes shown count: the next offset starts on that character.
        let (text, shown) = if binary {
            (None, bytes.len())
        } else {
            let at_end = offset + bytes.len() as u64 >= size;
            let (text, shown) = utf8_prefix(&bytes, at_end);
            (Some(text), shown)
        };
        let more = offset + (shown as u64) < size;
        let mut reply =
            json!({ "name": name, "offset": offset, "bytes": shown, "size": size, "more": more });
        match text {
            None => {
                reply["note"] = json!(format!(
                    "{name} is not text ({size} bytes of binary or compressed data), so it is not shown. A BioLang job can read it and report what it holds."
                ));
            }
            Some(text) => {
                reply["text"] = json!(text);
                if more {
                    reply["next"] = json!(format!(
                        "Call read_artifact with offset {} for more.",
                        offset + shown as u64
                    ));
                }
            }
        }
        Ok(reply)
    }

    // ------------------------------------------------------------ HTTP

    fn url(&self, segments: &[&str], query: &[(&str, String)]) -> Url {
        let mut url = self.base.clone();
        url.path_segments_mut()
            .expect("checked in new")
            .pop_if_empty()
            .extend(segments);
        if !query.is_empty() {
            url.query_pairs_mut()
                .extend_pairs(query.iter().map(|(key, value)| (*key, value.as_str())));
        }
        url
    }

    fn unreachable(&self, error: reqwest::Error) -> String {
        format!(
            "Could not reach SOMER at {}: {error}. Is the server running, and is SOMER_SERVER right?",
            self.config.server
        )
    }

    async fn checked(&self, request: reqwest::RequestBuilder) -> Result<reqwest::Response, String> {
        let response = request
            .send()
            .await
            .map_err(|error| self.unreachable(error))?;
        error_for_status(response).await
    }

    /// A JSON request to SOMER: its JSON answer, or null for no content.
    async fn call(
        &self,
        method: Method,
        segments: &[&str],
        query: &[(&str, String)],
        body: Option<&Value>,
    ) -> ToolResult {
        let mut request = self
            .http
            .request(method, self.url(segments, query))
            .bearer_auth(&self.config.token);
        if let Some(body) = body {
            request = request.json(body);
        }
        let response = self.checked(request).await?;
        if response.status() == StatusCode::NO_CONTENT {
            return Ok(Value::Null);
        }
        response
            .json()
            .await
            .map_err(|error| format!("SOMER sent an answer that is not JSON: {error}"))
    }

    async fn local_file(&self, local_path: &str) -> Result<LocalFile, String> {
        let root = tokio::fs::canonicalize(&self.config.root)
            .await
            .map_err(|error| {
                format!(
                    "Cannot open the folder somer-mcp may read ({}): {error}",
                    self.config.root.display()
                )
            })?;
        let outside = || {
            format!(
                "{local_path} is not a file inside the folder somer-mcp may read, {}. The user can choose that folder with --root.",
                root.display()
            )
        };
        // canonicalize follows links, so a link inside the folder that
        // points out of it is refused too.
        let path = tokio::fs::canonicalize(root.join(local_path))
            .await
            .map_err(|_| outside())?;
        if !path.starts_with(&root) {
            return Err(outside());
        }
        let metadata = tokio::fs::metadata(&path).await.map_err(|_| outside())?;
        if !metadata.is_file() {
            return Err(outside());
        }
        let mut file = tokio::fs::File::open(&path)
            .await
            .map_err(|error| format!("Cannot read {local_path}: {error}"))?;
        let mut digest = Sha256::new();
        let mut buffer = vec![0_u8; 1024 * 1024];
        loop {
            let read = file
                .read(&mut buffer)
                .await
                .map_err(|error| format!("Cannot read {local_path}: {error}"))?;
            if read == 0 {
                break;
            }
            digest.update(&buffer[..read]);
        }
        Ok(LocalFile {
            path,
            size: metadata.len(),
            sha256: format!("{:x}", digest.finalize()),
        })
    }

    async fn upload(&self, id: &str, path: &str, local: &LocalFile) -> Result<(), String> {
        let unreadable =
            |error: std::io::Error| format!("Cannot read {}: {error}", local.path.display());
        let mut file = tokio::fs::File::open(&local.path)
            .await
            .map_err(unreadable)?;
        let mut segments = vec!["v1", "jobs", id, "inputs"];
        segments.extend(relative_parts("path", path)?);
        let mut start = 0;
        while start < local.size {
            let length = UPLOAD_CHUNK.min(local.size - start);
            let mut chunk = vec![0_u8; length as usize];
            file.seek(SeekFrom::Start(start))
                .await
                .map_err(unreadable)?;
            file.read_exact(&mut chunk).await.map_err(unreadable)?;
            let request = self
                .http
                .put(self.url(&segments, &[]))
                .bearer_auth(&self.config.token)
                .header(
                    header::CONTENT_RANGE,
                    format!("bytes {start}-{}/{}", start + length - 1, local.size),
                )
                .body(chunk);
            self.checked(request).await?;
            start += length;
        }
        Ok(())
    }
}

struct LocalFile {
    path: PathBuf,
    size: u64,
    sha256: String,
}

/// The full size from a Content-Range header, `bytes a-b/size` or `bytes */size`.
fn total_size(response: &reqwest::Response) -> Option<u64> {
    response
        .headers()
        .get(header::CONTENT_RANGE)?
        .to_str()
        .ok()?
        .rsplit('/')
        .next()?
        .parse()
        .ok()
}

/// SOMER's error, in words: its message, its code and the HTTP status.
async fn error_for_status(response: reqwest::Response) -> Result<reqwest::Response, String> {
    let status = response.status();
    if status.is_success() {
        return Ok(response);
    }
    let body = response.text().await.unwrap_or_default();
    Err(match serde_json::from_str::<Value>(&body) {
        Ok(error) if error["message"].is_string() => format!(
            "{} ({}, HTTP {})",
            error["message"].as_str().unwrap_or_default(),
            error["error"].as_str().unwrap_or("error"),
            status.as_u16()
        ),
        _ => format!(
            "SOMER answered HTTP {status}{}",
            if body.is_empty() {
                String::new()
            } else {
                format!(": {body}")
            }
        ),
    })
}

// ---------------------------------------------------------------- shaping

fn text(args: &Value, key: &str) -> Result<String, String> {
    optional_text(args, key).ok_or_else(|| format!("{key} is required."))
}

fn optional_text(args: &Value, key: &str) -> Option<String> {
    args.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

/// A whole-number argument in `min..=max`; `default` when it is absent, or
/// an error saying it is required when there is no default.
fn number(
    args: &Value,
    key: &str,
    default: Option<u64>,
    min: u64,
    max: u64,
) -> Result<u64, String> {
    match args.get(key).filter(|value| !value.is_null()) {
        None => default.ok_or_else(|| format!("{key} is required.")),
        Some(value) => match value.as_u64() {
            Some(n) if (min..=max).contains(&n) => Ok(n),
            _ => Err(format!("{key} must be a whole number from {min} to {max}.")),
        },
    }
}

fn pick(value: &Value, keys: &[&str]) -> Value {
    let mut out = Map::new();
    for key in keys {
        if let Some(field) = value.get(*key).filter(|field| !field.is_null()) {
            out.insert((*key).to_string(), field.clone());
        }
    }
    Value::Object(out)
}

/// A job as an assistant needs it: its state, the end of its output, and
/// what each result is.
fn job_summary(job: &Value) -> Value {
    let mut out = pick(
        job,
        &[
            "id",
            "name",
            "executor",
            "status",
            "exitCode",
            "createdAt",
            "startedAt",
            "finishedAt",
            "attempt",
            "retryOf",
            "tags",
            "cancelRequested",
        ],
    );
    for stream in ["stdout", "stderr"] {
        let all = job[stream].as_str().unwrap_or("");
        if all.is_empty() {
            continue;
        }
        let (shown, cut) = tail(all, OUTPUT_TAIL);
        out[stream] = json!(shown);
        if cut || job[format!("{stream}Truncated")].as_bool() == Some(true) {
            out[format!("{stream}Note")] = json!(format!("Only the end of {stream} is shown."));
        }
    }
    let results: Vec<Value> = job["results"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
        .map(|(index, result)| result_summary(index, result))
        .collect();
    if !results.is_empty() {
        out["results"] = json!(results);
    }
    out
}

fn result_summary(index: usize, result: &Value) -> Value {
    let Value::Object(fields) = result else {
        return json!({ "index": index, "value": result });
    };
    let mut out = fields.clone();
    out.insert("index".into(), json!(index));
    if let Some(rows) = result["rows"].as_array() {
        let total = result["totalRows"].as_u64().unwrap_or(rows.len() as u64);
        out.insert(
            "rows".into(),
            json!(
                rows.iter()
                    .take(INLINE_ROWS)
                    .map(plain_row)
                    .collect::<Vec<_>>()
            ),
        );
        if total > INLINE_ROWS as u64 || result["truncated"].as_bool() == Some(true) {
            out.insert(
                "note".into(),
                json!(format!(
                    "{total} rows; read_result with index {index} pages through them."
                )),
            );
        }
    }
    if let Some(data) = result["data"]
        .as_str()
        .filter(|data| data.len() > INLINE_DATA)
    {
        let what = if result["kind"] == "svg" || data.trim_start().starts_with("<svg") {
            "an SVG plot"
        } else {
            "data"
        };
        out.insert(
            "data".into(),
            json!(format!("({what}, {} characters, not shown)", data.len())),
        );
    }
    if let Some(value) = result.get("value") {
        out.insert("value".into(), plain_cell(value));
    }
    Value::Object(out)
}

/// A row with each `{kind, value}` cell as its plain value.
fn plain_row(row: &Value) -> Value {
    match row.as_array() {
        Some(cells) => Value::Array(cells.iter().map(plain_cell).collect()),
        None => row.clone(),
    }
}

fn plain_cell(cell: &Value) -> Value {
    match cell.get("value") {
        Some(value) if cell.get("kind").is_some() => value.clone(),
        _ => cell.clone(),
    }
}

/// The last `limit` characters of `text`, and whether anything was cut.
fn tail(text: &str, limit: usize) -> (&str, bool) {
    let count = text.chars().count();
    if count <= limit {
        return (text, false);
    }
    let start = text
        .char_indices()
        .nth(count - limit)
        .map_or(0, |(at, _)| at);
    (&text[start..], true)
}

/// `bytes` as text, leaving out a character cut in half at the end, and how
/// many bytes that text covers. Other invalid bytes show as U+FFFD.
fn utf8_prefix(bytes: &[u8], at_end: bool) -> (String, usize) {
    // At the end of the file no later page can finish a character, so a
    // broken one is shown (as U+FFFD) rather than held back.
    let shown = if at_end {
        bytes.len()
    } else {
        bytes.len() - cut_character(bytes)
    };
    // A chunk holding only part of one character is shown as it is, so that
    // paging still moves forward.
    let shown = if shown == 0 { bytes.len() } else { shown };
    (String::from_utf8_lossy(&bytes[..shown]).into_owned(), shown)
}

/// How many bytes at the end of `bytes` start a character that does not
/// finish there: 0 when the last character is whole.
fn cut_character(bytes: &[u8]) -> usize {
    // A character starts at most 3 bytes before its last byte.
    for back in 1..=bytes.len().min(4) {
        let byte = bytes[bytes.len() - back];
        if byte & 0b1100_0000 == 0b1000_0000 {
            continue; // a continuation byte
        }
        // Only bytes that can start a valid character: C0, C1 and F5 to FF
        // never do, so they are taken as complete (and shown as U+FFFD).
        let length = match byte {
            0xC2..=0xDF => 2,
            0xE0..=0xEF => 3,
            0xF0..=0xF4 => 4,
            _ => 1,
        };
        return if back < length { back } else { 0 };
    }
    0
}

/// The job id argument. SOMER's ids are UUIDs; anything else, such as `..`
/// or a value with `/`, would change which endpoint the request reaches.
fn job_id(args: &Value) -> Result<String, String> {
    let id = text(args, "id")?;
    let shape_ok = id.len() == 36
        && id.char_indices().all(|(at, c)| {
            if matches!(at, 8 | 13 | 18 | 23) {
                c == '-'
            } else {
                c.is_ascii_hexdigit()
            }
        });
    if shape_ok {
        Ok(id)
    } else {
        Err(format!(
            "id {id:?} is not a SOMER job id. Job ids look like 3f2b6c1e-8a4d-4c7e-9b0a-2d5e6f7a8b9c; get one from submit_job or list_jobs."
        ))
    }
}

/// The parts of a job-relative path such as `results/summary.tsv`. Empty,
/// `.` and `..` parts are refused: the URL would silently drop them and so
/// name a different file than the one asked for.
fn relative_parts<'a>(key: &str, path: &'a str) -> Result<Vec<&'a str>, String> {
    let parts: Vec<&str> = path.split('/').collect();
    // A backslash is a separator on a Windows server and a plain character
    // elsewhere, so `..\x` would mean different files; refuse it everywhere.
    if path.contains('\\')
        || parts
            .iter()
            .any(|part| part.is_empty() || *part == "." || *part == "..")
    {
        return Err(format!(
            "{key} {path:?} must be a path inside the job, like results/summary.tsv, with / between parts and no empty, '.' or '..' parts."
        ));
    }
    Ok(parts)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_tail_of_output_is_cut_on_a_character_boundary() {
        assert_eq!(tail("abc", 5), ("abc", false));
        assert_eq!(tail("αβγδ", 2), ("γδ", true));
    }

    #[test]
    fn a_character_cut_in_half_at_the_end_is_left_out() {
        let bytes = "Gène".as_bytes();
        assert_eq!(utf8_prefix(&bytes[..2], false), ("G".to_string(), 1));
        assert_eq!(utf8_prefix(bytes, false), ("Gène".to_string(), 5));
        // A 4-byte character cut after 1, 2 and 3 of its bytes.
        let bytes = "a🧬".as_bytes();
        for cut in 2..5 {
            assert_eq!(utf8_prefix(&bytes[..cut], false), ("a".to_string(), 1));
        }
    }

    #[test]
    fn a_broken_character_at_the_end_of_the_file_is_shown() {
        // Nothing follows to finish it, so holding it back would leave it
        // unread for good.
        let bytes = "a🧬".as_bytes();
        assert_eq!(utf8_prefix(&bytes[..3], true), ("a\u{FFFD}".to_string(), 3));
        // Bytes that never start a character are not held back either.
        for lead in [0xC0u8, 0xC1, 0xF5, 0xFF] {
            assert_eq!(cut_character(&[b'a', lead]), 0, "{lead:#x}");
        }
        assert_eq!(cut_character(&[b'a', 0xC3]), 1);
        assert_eq!(cut_character(&[b'a', 0xF4, 0x8F]), 2);
    }

    #[test]
    fn paging_by_the_shown_bytes_loses_no_character() {
        let whole = "αβγ Gène 🧬 ok".as_bytes();
        for page in 1..8 {
            let mut offset = 0;
            let mut read = String::new();
            while offset < whole.len() {
                let end = (offset + page).min(whole.len());
                let (text, shown) = utf8_prefix(&whole[offset..end], end == whole.len());
                read.push_str(&text);
                offset += shown;
            }
            if page >= 4 {
                assert_eq!(read, "αβγ Gène 🧬 ok", "page of {page} bytes");
            }
        }
    }

    #[test]
    fn job_ids_must_be_uuids() {
        let id = "3f2b6c1e-8a4d-4c7e-9b0a-2d5e6f7a8b9c";
        assert_eq!(job_id(&json!({ "id": id })), Ok(id.to_string()));
        for bad in [
            "..",
            "a/b",
            "jobs",
            "3f2b6c1e-8a4d-4c7e-9b0a-2d5e6f7a8b9c/x",
        ] {
            assert!(job_id(&json!({ "id": bad })).is_err(), "{bad}");
        }
    }

    #[test]
    fn job_paths_refuse_empty_and_dot_parts() {
        assert_eq!(
            relative_parts("name", "results/summary.tsv"),
            Ok(vec!["results", "summary.tsv"])
        );
        for bad in [
            "../../../me",
            "a/../b",
            "./a",
            "a//b",
            "/a",
            "a/",
            ".",
            "..\\x",
            "a\\b",
        ] {
            assert!(relative_parts("name", bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn numbers_default_and_are_checked() {
        let args = json!({ "limit": 500, "offset": -1 });
        assert_eq!(number(&json!({}), "limit", Some(20), 1, 100), Ok(20));
        assert!(
            number(&args, "limit", Some(20), 1, 100)
                .unwrap_err()
                .contains("1 to 100")
        );
        assert!(number(&args, "offset", Some(0), 0, 10).is_err());
        assert!(
            number(&json!({ "index": null }), "index", None, 0, 9)
                .unwrap_err()
                .contains("required")
        );
    }

    #[test]
    fn a_large_table_shows_a_few_rows_and_says_where_the_rest_are() {
        let rows: Vec<Value> = (0..9)
            .map(|n| json!([{ "kind": "integer", "value": n }]))
            .collect();
        let summary = result_summary(
            2,
            &json!({ "kind": "table", "columns": ["n"], "rows": rows }),
        );
        assert_eq!(summary["rows"], json!([[0], [1], [2], [3], [4]]));
        assert!(summary["note"].as_str().unwrap().contains("index 2"));
    }

    #[test]
    fn a_plot_is_described_not_pasted() {
        let svg = format!("<svg>{}</svg>", "x".repeat(5000));
        let summary = result_summary(0, &json!({ "kind": "svg", "data": svg }));
        assert!(
            summary["data"]
                .as_str()
                .unwrap()
                .starts_with("(an SVG plot")
        );
    }

    #[test]
    fn paths_and_queries_are_encoded_and_bad_addresses_refused() {
        let config = |server: &str| Config {
            server: server.into(),
            token: "t".into(),
            root: ".".into(),
            allow_shell: false,
            read_only: false,
        };
        let server = McpServer::new(config("http://127.0.0.1:8787/")).unwrap();
        let url = server.url(
            &["v1", "jobs", "a b", "inputs:complete"],
            &[("search", "TP53 & co".into())],
        );
        assert_eq!(
            url.as_str(),
            "http://127.0.0.1:8787/v1/jobs/a%20b/inputs:complete?search=TP53+%26+co"
        );
        let under = McpServer::new(config("https://lab.example/somer")).unwrap();
        assert_eq!(
            under.url(&["v1", "jobs"], &[]).as_str(),
            "https://lab.example/somer/v1/jobs"
        );
        assert!(McpServer::new(config("127.0.0.1:8787")).is_err());
        assert!(McpServer::new(config("mailto:x@y")).is_err());
    }
}
