use std::{
    collections::HashSet,
    env,
    path::{Component, Path, PathBuf},
    process::Stdio,
    time::{Duration, Instant},
};

use anyhow::Context;
use futures_util::StreamExt;
use reqwest::{Client, StatusCode, Url};
use somer_protocol::{
    JobStatus, LeasedJob, WorkerCapabilities, WorkerEventRequest, WorkerFinishRequest,
    WorkerHeartbeatRequest, WorkerHeartbeatResponse, WorkerLease, WorkerRegistrationRequest,
};
use tokio::{
    fs,
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::Command,
    sync::watch,
    time::sleep,
};
use tracing::{error, info, warn};
use tokio_util::io::ReaderStream;

const POLL_INTERVAL: Duration = Duration::from_secs(2);
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(15);

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "somer_worker=info".into()),
        )
        .init();

    let server = env::var("SOMER_SERVER").unwrap_or_else(|_| "http://127.0.0.1:8787".to_string());
    let token = env::var("SOMER_WORKER_TOKEN").context(
        "SOMER_WORKER_TOKEN is required: a worker token from SOMER_TOKENS, or the one the server \
         prints when started with SOMER_DEV_MODE=true",
    )?;
    let worker_id = env::var("SOMER_WORKER_ID").unwrap_or_else(|_| hostname());
    let biolang = env::var_os("SOMER_BIOLANG_BIN")
        .map(PathBuf::from)
        .unwrap_or_else(|| "bl".into());
    let executors = configured_executors();
    let owner_ids = configured_owner_ids();
    let work_root = env::var_os("SOMER_WORK_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|| env::temp_dir().join("somer-worker"));
    let client = Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .read_timeout(Duration::from_secs(60))
        .build()
        .context("cannot build HTTP client")?;
    info!(
        "worker {worker_id} polling {server} with executors {}",
        executors.join(",")
    );

    let mut next_registration = Instant::now();
    loop {
        if Instant::now() >= next_registration {
            next_registration =
                match register_worker(&client, &server, &token, &worker_id, &executors, &owner_ids)
                    .await
                {
                    Ok(()) => Instant::now() + Duration::from_secs(60),
                    Err(error) => {
                        warn!("worker registration failed: {error:#}");
                        Instant::now() + Duration::from_secs(5)
                    }
                };
        }
        let response = match client
            .post(format!("{server}/v1/worker/jobs:lease"))
            .bearer_auth(&token)
            .header("x-somer-worker-id", &worker_id)
            .send()
            .await
        {
            Ok(response) => response,
            Err(error) => {
                error!("lease request failed: {error}");
                sleep(POLL_INTERVAL).await;
                continue;
            }
        };
        if response.status() == StatusCode::NO_CONTENT {
            sleep(POLL_INTERVAL).await;
            continue;
        }
        if !response.status().is_success() {
            let status = response.status();
            let message = response
                .text()
                .await
                .unwrap_or_else(|error| format!("cannot read response: {error}"));
            error!("lease failed: {status} {message}");
            sleep(POLL_INTERVAL).await;
            continue;
        }
        let lease: WorkerLease = match response.json().await {
            Ok(lease) => lease,
            Err(error) => {
                error!("invalid lease response: {error}");
                sleep(POLL_INTERVAL).await;
                continue;
            }
        };
        let Some(leased) = lease.job else {
            sleep(POLL_INTERVAL).await;
            continue;
        };
        let id = leased.job.id;
        if let Err(error) = execute(
            &client, &server, &token, &worker_id, &biolang, &work_root, leased,
        )
        .await
        {
            error!("job {id} failed in worker: {error:#}");
            let _ = finish_job(
                &client,
                &server,
                &token,
                &worker_id,
                id,
                JobStatus::Failed,
                None,
            )
            .await;
        }
    }
}

async fn register_worker(
    client: &Client,
    server: &str,
    token: &str,
    worker_id: &str,
    executors: &[String],
    owner_ids: &[String],
) -> anyhow::Result<()> {
    client
        .post(format!("{server}/v1/worker/register"))
        .bearer_auth(token)
        .json(&WorkerRegistrationRequest {
            worker_id: worker_id.to_string(),
            capabilities: WorkerCapabilities {
                executors: executors.to_vec(),
                tools: Vec::new(),
                owner_ids: owner_ids.to_vec(),
            },
        })
        .send()
        .await?
        .error_for_status()?;
    Ok(())
}

async fn execute(
    client: &Client,
    server: &str,
    token: &str,
    worker_id: &str,
    biolang: &Path,
    work_root: &Path,
    leased: LeasedJob,
) -> anyhow::Result<()> {
    let owner = uuid::Uuid::new_v5(&uuid::Uuid::NAMESPACE_OID, leased.owner_id.as_bytes());
    let root = work_root
        .join(owner.to_string())
        .join(leased.job.id.to_string());
    if fs::try_exists(&root).await.unwrap_or(false) {
        fs::remove_dir_all(&root).await.with_context(|| {
            format!(
                "cannot remove stale worker work directory {}",
                root.display()
            )
        })?;
    }
    fs::create_dir_all(&root).await?;
    let result = execute_in_root(client, server, token, worker_id, biolang, &root, leased).await;
    if let Err(error) = fs::remove_dir_all(&root).await {
        warn!(
            "cannot clean worker work directory {}: {error}",
            root.display()
        );
    }
    result
}

async fn execute_in_root(
    client: &Client,
    server: &str,
    token: &str,
    worker_id: &str,
    biolang: &Path,
    root: &Path,
    leased: LeasedJob,
) -> anyhow::Result<()> {
    download_inputs(client, server, token, worker_id, root, &leased).await?;
    write_sources(root, &leased).await?;
    let source = root.join(&leased.job.entrypoint);
    let structured = leased.job.executor == "biolang";
    let source_paths = std::iter::once(PathBuf::from(&leased.job.entrypoint))
        .chain(leased.source_files.iter().map(|source| PathBuf::from(&source.path)))
        .collect::<HashSet<_>>();
    let input_paths = leased
        .input_files
        .iter()
        .map(|input| PathBuf::from(&input.path))
        .collect::<HashSet<_>>();
    let mut command = match leased.job.executor.as_str() {
        "biolang" => {
            let mut command = Command::new(biolang);
            // bl runs inside the job's folder (current_dir below), so the
            // script is named from there; `source` breaks when
            // SOMER_WORK_ROOT is relative.
            command
                .arg("run")
                .arg(&leased.job.entrypoint)
                .arg("--events");
            command
        }
        "shell" => shell_command(
            leased
                .command
                .as_deref()
                .context("shell lease has no command")?,
        ),
        executor => anyhow::bail!("unsupported executor leased to worker: {executor}"),
    };
    command
        .current_dir(root)
        .env_clear()
        .envs(runtime_environment())
        .envs(leased.environment)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    if structured {
        command.env("BIOLANG_RESULT_DIR", "results");
    }
    let mut child = command
        .spawn()
        .with_context(|| format!("cannot start {} executor", leased.job.executor))?;
    let stdout = child.stdout.take().context("stdout pipe unavailable")?;
    let stderr = child.stderr.take().context("stderr pipe unavailable")?;
    let id = leased.job.id;
    let stdout_task = tokio::spawn(forward_output(
        client.clone(),
        server.to_string(),
        token.to_string(),
        worker_id.to_string(),
        id,
        "stdout",
        stdout,
        structured,
    ));
    let stderr_task = tokio::spawn(forward_output(
        client.clone(),
        server.to_string(),
        token.to_string(),
        worker_id.to_string(),
        id,
        "stderr",
        stderr,
        false,
    ));
    let (heartbeat_done, heartbeat_rx) = watch::channel(false);
    let (cancel_tx, mut cancel_rx) = watch::channel(false);
    let heartbeat_task = tokio::spawn(heartbeat_loop(
        client.clone(),
        server.to_string(),
        token.to_string(),
        worker_id.to_string(),
        id,
        heartbeat_rx,
        cancel_tx,
    ));

    let status = tokio::select! {
        status = child.wait() => Some(status?),
        _ = async {
            while cancel_rx.changed().await.is_ok() {
                if *cancel_rx.borrow() {
                    return;
                }
            }
        } => {
            let _ = child.kill().await;
            let _ = child.wait().await;
            None
        }
    };
    let _ = heartbeat_done.send(true);
    stdout_task
        .await
        .context("stdout forwarding task failed")??;
    stderr_task
        .await
        .context("stderr forwarding task failed")??;
    heartbeat_task.await.context("heartbeat task failed")?;
    upload_artifacts(
        client,
        server,
        token,
        worker_id,
        id,
        root,
        &source_paths,
        &input_paths,
    )
    .await?;
    finish_job(
        client,
        server,
        token,
        worker_id,
        id,
        status.map_or(JobStatus::Cancelled, |status| {
            if status.success() {
                JobStatus::Succeeded
            } else {
                JobStatus::Failed
            }
        }),
        status.and_then(|status| status.code()),
    )
    .await?;
    info!("completed job {id}");
    Ok(())
}

async fn forward_output<R>(
    client: Client,
    server: String,
    token: String,
    worker_id: String,
    id: uuid::Uuid,
    stream: &'static str,
    reader: R,
    structured: bool,
) -> anyhow::Result<()>
where
    R: tokio::io::AsyncRead + Unpin,
{
    if structured {
        let mut lines = BufReader::new(reader).lines();
        while let Some(line) = lines.next_line().await? {
            if let Ok(event) = serde_json::from_str::<serde_json::Value>(&line)
                && event.get("protocol").and_then(|value| value.as_str())
                    == Some("biolang.events/v1")
            {
                match event.get("event").and_then(|value| value.as_str()) {
                    Some("output") => {
                        post_event(
                            &client,
                            &server,
                            &token,
                            &worker_id,
                            id,
                            WorkerEventRequest {
                                kind: "output".to_string(),
                                stream: event
                                    .get("stream")
                                    .and_then(|value| value.as_str())
                                    .map(str::to_string),
                                data: event
                                    .get("text")
                                    .and_then(|value| value.as_str())
                                    .unwrap_or_default()
                                    .to_string(),
                            },
                        )
                        .await?;
                    }
                    Some("result") => {
                        if let Some(value) = event.get("value")
                            && value.get("kind").and_then(|kind| kind.as_str()) != Some("nil")
                        {
                            post_event(
                                &client,
                                &server,
                                &token,
                                &worker_id,
                                id,
                                WorkerEventRequest {
                                    kind: "result".to_string(),
                                    stream: None,
                                    data: value.to_string(),
                                },
                            )
                            .await?;
                        }
                    }
                    Some("error") => {
                        post_event(
                            &client,
                            &server,
                            &token,
                            &worker_id,
                            id,
                            WorkerEventRequest {
                                kind: "output".to_string(),
                                stream: Some("stderr".to_string()),
                                data: format!(
                                    "{}\n",
                                    event
                                        .get("message")
                                        .and_then(|value| value.as_str())
                                        .unwrap_or("BioLang execution failed")
                                ),
                            },
                        )
                        .await?;
                    }
                    _ => {}
                }
                continue;
            }
            post_event(
                &client,
                &server,
                &token,
                &worker_id,
                id,
                WorkerEventRequest {
                    kind: "output".to_string(),
                    stream: Some(stream.to_string()),
                    data: format!("{line}\n"),
                },
            )
            .await?;
        }
        return Ok(());
    }
    let mut reader = reader;
    let mut buffer = vec![0_u8; 16 * 1024];
    loop {
        let read = reader.read(&mut buffer).await?;
        if read == 0 {
            return Ok(());
        }
        post_event(
            &client,
            &server,
            &token,
            &worker_id,
            id,
            WorkerEventRequest {
                kind: "output".to_string(),
                stream: Some(stream.to_string()),
                data: String::from_utf8_lossy(&buffer[..read]).into_owned(),
            },
        )
        .await?;
    }
}

async fn upload_artifacts(
    client: &Client,
    server: &str,
    token: &str,
    worker_id: &str,
    id: uuid::Uuid,
    root: &Path,
    source_paths: &HashSet<PathBuf>,
    input_paths: &HashSet<PathBuf>,
) -> anyhow::Result<()> {
    let mut directories = vec![(root.to_path_buf(), PathBuf::new())];
    while let Some((directory, relative_directory)) = directories.pop() {
        let mut entries = fs::read_dir(&directory).await?;
        while let Some(entry) = entries.next_entry().await? {
            let relative = relative_directory.join(entry.file_name());
            let metadata = entry.metadata().await?;
            if metadata.is_dir() {
                directories.push((entry.path(), relative));
                continue;
            }
            if !metadata.is_file()
                || source_paths.contains(&relative)
                || input_paths.contains(&relative)
            {
                continue;
            }
            let url = job_file_url(server, id, "artifacts", &relative)?;
            let file = fs::File::open(entry.path()).await?;
            client
                .put(url)
                .bearer_auth(token)
                .header("x-somer-worker-id", worker_id)
                .body(reqwest::Body::wrap_stream(ReaderStream::new(file)))
                .send()
                .await?
                .error_for_status()?;
        }
    }
    Ok(())
}

async fn post_event(
    client: &Client,
    server: &str,
    token: &str,
    worker_id: &str,
    id: uuid::Uuid,
    event: WorkerEventRequest,
) -> anyhow::Result<()> {
    let mut last_error = None;
    for attempt in 1..=3 {
        match client
            .post(format!("{server}/v1/worker/jobs/{id}/events"))
            .bearer_auth(token)
            .header("x-somer-worker-id", worker_id)
            .json(&event)
            .send()
            .await
        {
            Ok(response) if response.status().is_success() => return Ok(()),
            Ok(response) => {
                last_error = Some(anyhow::anyhow!("event server status {}", response.status()))
            }
            Err(error) => last_error = Some(error.into()),
        }
        sleep(Duration::from_millis(250 * attempt)).await;
    }
    Err(last_error.unwrap_or_else(|| anyhow::anyhow!("event delivery failed")))
}

async fn heartbeat_loop(
    client: Client,
    server: String,
    token: String,
    worker_id: String,
    id: uuid::Uuid,
    mut done: watch::Receiver<bool>,
    cancel: watch::Sender<bool>,
) {
    loop {
        let heartbeat = async {
            client
                .post(format!("{server}/v1/worker/jobs/{id}/heartbeat"))
                .bearer_auth(&token)
                .header("x-somer-worker-id", &worker_id)
                .json(&WorkerHeartbeatRequest {
                    worker_id: Some(worker_id.clone()),
                })
                .send()
                .await
                .and_then(reqwest::Response::error_for_status)?
                .json::<WorkerHeartbeatResponse>()
                .await
        };
        tokio::select! {
            response = heartbeat => {
                match response {
                    Ok(response) if response.cancel_requested => {
                        let _ = cancel.send(true);
                        return;
                    }
                    Ok(_) => {}
                    Err(error) => warn!("heartbeat for job {id} failed: {error}"),
                }
                tokio::select! {
                    _ = sleep(HEARTBEAT_INTERVAL) => {}
                    changed = done.changed() => {
                        if changed.is_err() || *done.borrow() {
                            return;
                        }
                    }
                }
            }
            changed = done.changed() => {
                if changed.is_err() || *done.borrow() {
                    return;
                }
            }
        }
    }
}

async fn download_inputs(
    client: &Client,
    server: &str,
    token: &str,
    worker_id: &str,
    root: &Path,
    leased: &LeasedJob,
) -> anyhow::Result<()> {
    for input in &leased.input_files {
        let relative = safe_relative(&input.path)?;
        let destination = root.join(&relative);
        if let Some(parent) = destination.parent() {
            fs::create_dir_all(parent).await?;
        }
        let url = job_file_url(server, leased.job.id, "inputs", &relative)?;
        let response = client
            .get(url)
            .bearer_auth(token)
            .header("x-somer-worker-id", worker_id)
            .send()
            .await?
            .error_for_status()?;
        let mut stream = response.bytes_stream();
        let mut file = fs::File::create(&destination).await?;
        let mut received = 0_u64;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            received += chunk.len() as u64;
            if received > input.size {
                anyhow::bail!("input '{}' exceeds declared size", input.path);
            }
            file.write_all(&chunk).await?;
        }
        file.flush().await?;
        if received != input.size {
            anyhow::bail!(
                "input '{}' is incomplete: received {received} of {} bytes",
                input.path,
                input.size
            );
        }
    }
    Ok(())
}

async fn finish_job(
    client: &Client,
    server: &str,
    token: &str,
    worker_id: &str,
    id: uuid::Uuid,
    status: JobStatus,
    exit_code: Option<i32>,
) -> anyhow::Result<()> {
    let request = WorkerFinishRequest { status, exit_code };
    let mut last_error = None;
    for attempt in 1..=3 {
        match client
            .post(format!("{server}/v1/worker/jobs/{id}/finish"))
            .bearer_auth(token)
            .header("x-somer-worker-id", worker_id)
            .json(&request)
            .send()
            .await
        {
            Ok(response) if response.status().is_success() => return Ok(()),
            Ok(response) => {
                last_error = Some(anyhow::anyhow!(
                    "finish server status {}",
                    response.status()
                ))
            }
            Err(error) => last_error = Some(error.into()),
        }
        sleep(Duration::from_millis(250 * attempt)).await;
    }
    Err(last_error.unwrap_or_else(|| anyhow::anyhow!("finish delivery failed")))
}

async fn write_sources(root: &Path, leased: &LeasedJob) -> anyhow::Result<()> {
    if !leased.source.is_empty() {
        write_source(root, &leased.job.entrypoint, &leased.source).await?;
    }
    for source in &leased.source_files {
        write_source(root, &source.path, &source.content).await?;
    }
    Ok(())
}

async fn write_source(root: &Path, path: &str, content: &str) -> anyhow::Result<()> {
    let relative = safe_relative(path)?;
    let destination = root.join(relative);
    if let Some(parent) = destination.parent() {
        fs::create_dir_all(parent).await?;
    }
    fs::write(destination, content).await?;
    Ok(())
}

fn safe_relative(path: &str) -> anyhow::Result<PathBuf> {
    let relative = Path::new(path);
    if relative.as_os_str().is_empty()
        || relative.is_absolute()
        || relative
            .components()
            .any(|component| !matches!(component, Component::Normal(_)))
    {
        anyhow::bail!("unsafe job path: {path}");
    }
    Ok(relative.to_path_buf())
}

fn runtime_environment() -> Vec<(&'static str, String)> {
    ["PATH", "HOME", "USERPROFILE", "SYSTEMROOT", "TMP", "TEMP"]
        .into_iter()
        .filter_map(|key| env::var(key).ok().map(|value| (key, value)))
        .collect()
}

fn shell_command(command_text: &str) -> Command {
    #[cfg(windows)]
    {
        let mut command = Command::new("cmd.exe");
        command.args(["/d", "/s", "/c", command_text]);
        command
    }
    #[cfg(not(windows))]
    {
        let mut command = Command::new("/bin/sh");
        command.args(["-c", command_text]);
        command
    }
}

fn configured_executors() -> Vec<String> {
    let value = env::var("SOMER_EXECUTORS").unwrap_or_else(|_| "biolang".to_string());
    let mut executors = value
        .split(',')
        .map(str::trim)
        .filter(|value| matches!(*value, "biolang" | "shell"))
        .map(str::to_string)
        .collect::<Vec<_>>();
    executors.sort();
    executors.dedup();
    if executors.is_empty() {
        executors.push("biolang".to_string());
    }
    executors
}

fn configured_owner_ids() -> Vec<String> {
    let mut owners = env::var("SOMER_OWNER_IDS")
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|owner| !owner.is_empty())
        .map(str::to_string)
        .collect::<Vec<_>>();
    owners.sort();
    owners.dedup();
    owners
}

/// The address of one of a job's files on the server, where `kind` is
/// `inputs` or `artifacts`. Each part of `relative` is its own path segment,
/// encoded as needed.
fn job_file_url(
    server: &str,
    id: impl std::fmt::Display,
    kind: &str,
    relative: &Path,
) -> anyhow::Result<Url> {
    let mut url = Url::parse(server.trim_end_matches('/'))?;
    let id = id.to_string();
    url.path_segments_mut()
        .map_err(|_| anyhow::anyhow!("SOMER server URL cannot contain an opaque path"))?
        // A bare host's path is "/", one empty segment; without this the
        // file would follow a doubled slash, which the server refuses.
        .pop_if_empty()
        .extend(["v1", "worker", "jobs", id.as_str(), kind])
        .extend(relative.components().filter_map(|component| match component {
            Component::Normal(value) => value.to_str(),
            _ => None,
        }));
    Ok(url)
}

fn hostname() -> String {
    env::var("COMPUTERNAME")
        .or_else(|_| env::var("HOSTNAME"))
        .unwrap_or_else(|_| "somer-worker".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_urls_have_one_slash_between_segments() {
        let id = "6f1c2b9e-0000-4000-8000-000000000001";
        let url = job_file_url(
            "http://127.0.0.1:8787",
            id,
            "artifacts",
            Path::new("reports/summary file.txt"),
        )
        .unwrap();
        assert_eq!(
            url.as_str(),
            format!(
                "http://127.0.0.1:8787/v1/worker/jobs/{id}/artifacts/reports/summary%20file.txt"
            )
        );
        let url = job_file_url(
            "https://lab.example/somer/",
            id,
            "inputs",
            Path::new("gc.txt"),
        )
        .unwrap();
        assert_eq!(
            url.as_str(),
            format!("https://lab.example/somer/v1/worker/jobs/{id}/inputs/gc.txt")
        );
    }
}
