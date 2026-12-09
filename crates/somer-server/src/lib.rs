use std::{
    collections::{HashMap, HashSet},
    convert::Infallible,
    path::{Component, Path, PathBuf},
    process::Stdio,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::Context;
use axum::{
    Json, Router,
    body::{Body, to_bytes},
    extract::{Path as AxumPath, Query, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{
        IntoResponse, Response,
        sse::{Event, KeepAlive, Sse},
    },
    routing::{get, post, put},
};
use chrono::Utc;
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use somer_protocol::{
    API_VERSION, Artifact, ArtifactList, ErrorResponse, ExecutionMode, InputFile, Job, JobEvent,
    JobList, JobStatus, LeasedJob, ResourceProfile, ServiceInfo, SourceFile, SubmitJobRequest,
    UserInfo, WorkerCapabilities, WorkerEventRequest, WorkerFinishRequest, WorkerHeartbeatRequest,
    WorkerHeartbeatResponse, WorkerLease, WorkerRegistrationRequest,
};
use tokio::{
    fs,
    io::{AsyncBufReadExt, AsyncReadExt, AsyncSeekExt, AsyncWriteExt, BufReader, SeekFrom},
    process::Command,
    sync::{Mutex, Notify, RwLock, Semaphore, oneshot},
};
use tokio_util::io::ReaderStream;
use tower_http::{
    cors::{
        AllowHeaders, AllowMethods, AllowOrigin, AllowPrivateNetwork, CorsLayer, ExposeHeaders,
    },
    trace::TraceLayer,
};
use uuid::Uuid;

const MAX_OUTPUT_BYTES: usize = 4 * 1024 * 1024;
const MAX_EVENT_BYTES: usize = 2 * 1024 * 1024;
const MAX_RETAINED_EVENTS: usize = 2_048;
const PERSIST_DEBOUNCE: Duration = Duration::from_secs(5);
const WORKER_LEASE_TIMEOUT: chrono::Duration = chrono::Duration::minutes(5);
const MAX_INPUT_FILES: usize = 1_024;
const MAX_INPUT_BYTES: u64 = 16 * 1024 * 1024 * 1024 * 1024;
const MAX_WORKER_ARTIFACT_BYTES: usize = 512 * 1024 * 1024;
const MAX_CHECKSUM_ARTIFACT_BYTES: u64 = 64 * 1024 * 1024;

#[derive(Clone)]
pub struct AppConfig {
    pub data_dir: PathBuf,
    pub biolang_bin: PathBuf,
    pub tokens: String,
    pub execution_mode: ExecutionMode,
    pub allowed_executors: Vec<String>,
    pub max_concurrent_jobs: usize,
    pub default_job_ttl: Option<Duration>,
    pub cleanup_interval: Duration,
    pub shutdown_timeout: Duration,
    pub allow_unsafe_integrated_shell: bool,
    /// Web origins (`https://studio.biolang.dev`) whose pages may call the
    /// API from a browser. Empty: none, and browsers refuse cross-origin
    /// calls; programs other than browsers are not affected.
    pub cors_origins: Vec<String>,
}

#[derive(Debug, Clone)]
struct Principal {
    id: String,
    display_name: String,
    role: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StoredJob {
    owner_id: String,
    source: String,
    #[serde(default)]
    command: Option<String>,
    #[serde(default)]
    environment: HashMap<String, String>,
    #[serde(default)]
    source_files: Vec<SourceFile>,
    job: Job,
    events: Vec<JobEvent>,
}

struct InnerState {
    config: AppConfig,
    tokens: HashMap<String, Principal>,
    jobs: RwLock<HashMap<Uuid, StoredJob>>,
    cancellations: Mutex<HashMap<Uuid, oneshot::Sender<()>>>,
    event_notifiers: RwLock<HashMap<Uuid, Arc<Notify>>>,
    worker_capabilities: RwLock<HashMap<String, WorkerCapabilities>>,
    persist_lock: Mutex<()>,
    scheduled_persists: Mutex<HashSet<Uuid>>,
    integrated_slots: Arc<Semaphore>,
    started_at: Instant,
    accepting: AtomicBool,
    state_changed: Notify,
    /// Each job's artifact checksums, by name, from its last listing.
    artifact_checksums: Mutex<HashMap<Uuid, KnownChecksums>>,
}

/// An artifact's SHA-256, with the size and modification time it had when
/// hashed: while those are unchanged, the file is not read again.
type KnownChecksums = HashMap<String, (u64, Option<std::time::SystemTime>, String)>;

#[derive(Clone)]
struct AppState(Arc<InnerState>);

#[derive(Clone)]
pub struct AppHandle(AppState);

#[derive(Debug)]
struct ApiError {
    status: StatusCode,
    code: &'static str,
    message: String,
}

impl ApiError {
    fn new(status: StatusCode, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status,
            code,
            message: message.into(),
        }
    }

    fn internal(error: impl std::fmt::Display) -> Self {
        Self::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal_error",
            error.to_string(),
        )
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (
            self.status,
            Json(ErrorResponse {
                error: self.code.to_string(),
                message: self.message,
            }),
        )
            .into_response()
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct HealthResponse {
    status: &'static str,
    version: &'static str,
    execution_mode: ExecutionMode,
    queue_depth: usize,
    running_jobs: usize,
    uptime_seconds: u64,
}

pub async fn build_app(config: AppConfig) -> anyhow::Result<Router> {
    Ok(build_app_with_handle(config).await?.0)
}

pub async fn build_app_with_handle(config: AppConfig) -> anyhow::Result<(Router, AppHandle)> {
    let cors = cors_layer(&config.cors_origins)?;
    fs::create_dir_all(config.data_dir.join("jobs")).await?;
    let jobs = load_jobs(&config.data_dir).await?;
    let event_notifiers = jobs
        .keys()
        .map(|id| (*id, Arc::new(Notify::new())))
        .collect();
    let max_concurrent_jobs = config.max_concurrent_jobs.max(1);
    let state = AppState(Arc::new(InnerState {
        tokens: parse_tokens(&config.tokens),
        config,
        jobs: RwLock::new(jobs),
        cancellations: Mutex::new(HashMap::new()),
        event_notifiers: RwLock::new(event_notifiers),
        worker_capabilities: RwLock::new(HashMap::new()),
        persist_lock: Mutex::new(()),
        scheduled_persists: Mutex::new(HashSet::new()),
        integrated_slots: Arc::new(Semaphore::new(max_concurrent_jobs)),
        started_at: Instant::now(),
        accepting: AtomicBool::new(true),
        state_changed: Notify::new(),
        artifact_checksums: Mutex::new(HashMap::new()),
    }));
    tokio::spawn(recover_stale_leases(state.clone()));
    tokio::spawn(cleanup_expired_jobs(state.clone()));
    let failed = state
        .0
        .jobs
        .read()
        .await
        .values()
        .filter(|stored| stored.job.status == JobStatus::Failed)
        .map(|stored| stored.job.id)
        .collect::<Vec<_>>();
    for id in failed {
        let _ = create_retry(&state, id, false).await;
    }
    if state.0.config.execution_mode == ExecutionMode::Integrated {
        let queued = state
            .0
            .jobs
            .read()
            .await
            .values()
            .filter(|stored| stored.job.status == JobStatus::Queued)
            .map(|stored| stored.job.id)
            .collect::<Vec<_>>();
        for id in queued {
            schedule_integrated(state.clone(), id);
        }
    }

    let app = Router::new()
        .route("/healthz", get(health))
        .route("/v1/service-info", get(service_info))
        .route("/v1/me", get(me))
        .route("/v1/resource-profiles", get(resource_profiles))
        .route("/v1/jobs", get(list_jobs).post(submit_job))
        .route("/v1/jobs/{id}", get(get_job))
        .route("/v1/jobs/{id}/results/{index}", get(get_result_page))
        .route("/v1/jobs/{id}/events", get(job_events))
        .route("/v1/jobs/{id}/cancel", post(cancel_job))
        .route("/v1/jobs/{id}/retry", post(retry_job))
        .route("/v1/jobs/{id}/inputs:complete", post(finalize_inputs))
        .route("/v1/jobs/{id}/inputs/{*name}", put(upload_input))
        .route("/v1/jobs/{id}/artifacts", get(list_artifacts))
        .route("/v1/jobs/{id}/artifacts/{*name}", get(download_artifact))
        .route("/v1/worker/register", post(register_worker))
        .route("/v1/worker/jobs:lease", post(lease_job))
        .route("/v1/worker/jobs/{id}/events", post(worker_event))
        .route("/v1/worker/jobs/{id}/finish", post(worker_finish))
        .route("/v1/worker/jobs/{id}/heartbeat", post(worker_heartbeat))
        .route(
            "/v1/worker/jobs/{id}/artifacts/{*name}",
            put(upload_worker_artifact),
        )
        .route(
            "/v1/worker/jobs/{id}/inputs/{*name}",
            get(download_worker_input),
        )
        .layer(cors)
        .layer(TraceLayer::new_for_http())
        .with_state(state.clone());
    Ok((app, AppHandle(state)))
}

/// CORS for the origins in `SOMER_CORS_ORIGINS`, and no other: a page from
/// any other site cannot call the API from a browser, which would otherwise
/// let any site the user visits submit jobs to a server on their machine.
/// A listed origin may send any method and header (Authorization included),
/// and, for Chromium's Private Network Access, call a server on this
/// machine or network from a public HTTPS page.
fn cors_layer(origins: &[String]) -> anyhow::Result<CorsLayer> {
    let origins = origins
        .iter()
        .map(|origin| {
            let origin = origin.trim().trim_end_matches('/');
            anyhow::ensure!(
                origin != "*" && (origin.starts_with("https://") || origin.starts_with("http://")),
                "SOMER_CORS_ORIGINS takes origins such as https://studio.biolang.dev, not {origin:?}"
            );
            HeaderValue::from_str(origin)
                .with_context(|| format!("{origin:?} is not a valid origin"))
        })
        .collect::<anyhow::Result<Vec<_>>>()?;
    let listed = origins.clone();
    Ok(CorsLayer::new()
        .allow_origin(AllowOrigin::list(origins))
        .allow_methods(AllowMethods::mirror_request())
        .allow_headers(AllowHeaders::mirror_request())
        .expose_headers(ExposeHeaders::any())
        .allow_private_network(AllowPrivateNetwork::predicate(move |origin, _| {
            listed.contains(origin)
        }))
        .max_age(Duration::from_secs(600)))
}

async fn health(State(state): State<AppState>) -> Json<HealthResponse> {
    let jobs = state.0.jobs.read().await;
    Json(HealthResponse {
        status: if state.0.accepting.load(Ordering::Acquire) {
            "ok"
        } else {
            "draining"
        },
        version: env!("CARGO_PKG_VERSION"),
        execution_mode: state.0.config.execution_mode,
        queue_depth: jobs
            .values()
            .filter(|stored| stored.job.status == JobStatus::Queued)
            .count(),
        running_jobs: jobs
            .values()
            .filter(|stored| stored.job.status == JobStatus::Running)
            .count(),
        uptime_seconds: state.0.started_at.elapsed().as_secs(),
    })
}

async fn service_info(State(state): State<AppState>) -> Json<ServiceInfo> {
    Json(ServiceInfo {
        name: "SOMER".to_string(),
        version: env!("CARGO_PKG_VERSION").to_string(),
        api_version: API_VERSION.to_string(),
        execution_mode: state.0.config.execution_mode,
        capabilities: state
            .0
            .config
            .allowed_executors
            .iter()
            .cloned()
            .chain([
                "jobs".to_string(),
                "events".to_string(),
                "artifacts".to_string(),
                "workers".to_string(),
            ])
            .collect(),
    })
}

async fn me(State(state): State<AppState>, headers: HeaderMap) -> Result<Json<UserInfo>, ApiError> {
    let principal = authenticate(&state, &headers)?;
    Ok(Json(UserInfo {
        id: principal.id,
        display_name: principal.display_name,
        roles: vec![principal.role],
    }))
}

async fn resource_profiles(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Vec<ResourceProfile>>, ApiError> {
    authenticate(&state, &headers)?;
    Ok(Json(profiles()))
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct JobQuery {
    status: Option<JobStatus>,
    tag: Option<String>,
    limit: Option<usize>,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct EventsQuery {
    /// Send only events after this sequence number. A `Last-Event-ID`
    /// header, which a reconnecting EventSource sends, takes precedence.
    after_sequence: Option<u64>,
}

async fn list_jobs(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<JobQuery>,
) -> Result<Json<JobList>, ApiError> {
    let principal = require_user(&state, &headers)?;
    let jobs = state.0.jobs.read().await;
    let mut visible = jobs
        .values()
        .filter(|stored| stored.owner_id == principal.id)
        .filter(|stored| {
            query
                .status
                .is_none_or(|status| stored.job.status == status)
        })
        .filter(|stored| {
            query.tag.as_deref().is_none_or(|tag| {
                let (key, value) = tag
                    .split_once('=')
                    .or_else(|| tag.split_once(':'))
                    .unwrap_or((tag, ""));
                stored
                    .job
                    .tags
                    .get(key)
                    .is_some_and(|stored_value| value.is_empty() || stored_value == value)
            })
        })
        .map(|stored| stored.job.clone())
        .collect::<Vec<_>>();
    visible.sort_by_key(|job| std::cmp::Reverse(job.created_at));
    visible.truncate(query.limit.unwrap_or(200).min(1_000));
    Ok(Json(JobList { jobs: visible }))
}

async fn submit_job(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<SubmitJobRequest>,
) -> Result<(StatusCode, Json<Job>), ApiError> {
    if !state.0.accepting.load(Ordering::Acquire) {
        return Err(ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "server_draining",
            "Server is draining and is not accepting new jobs",
        ));
    }
    let principal = require_user(&state, &headers)?;
    validate_job(&state, &request)?;
    validate_dependencies(&state, &principal.id, &request.depends_on).await?;
    let now = Utc::now();
    let inputs_ready = request.input_files.is_empty();
    let status = if inputs_ready {
        JobStatus::Queued
    } else {
        JobStatus::Staging
    };
    let job = Job {
        id: Uuid::new_v4(),
        name: request.name,
        executor: request.executor,
        entrypoint: request.entrypoint,
        runtime_version: request.runtime_version,
        resources: request.resources,
        priority: request.priority,
        tags: request.tags,
        depends_on: request.depends_on,
        input_files: request.input_files,
        inputs_ready,
        retry_policy: request.retry_policy,
        attempt: 1,
        retry_of: None,
        root_job_id: None,
        retention_days: request.retention_days,
        status,
        created_at: now,
        available_at: None,
        started_at: None,
        finished_at: None,
        exit_code: None,
        stdout: String::new(),
        stderr: String::new(),
        stdout_offset: 0,
        stderr_offset: 0,
        stdout_truncated: false,
        stderr_truncated: false,
        worker_id: None,
        last_heartbeat: None,
        cancel_requested: false,
        results: Vec::new(),
    };
    let stored = StoredJob {
        owner_id: principal.id,
        source: request.source,
        command: request.command,
        environment: request.environment,
        source_files: request.source_files,
        job: job.clone(),
        events: vec![JobEvent {
            sequence: 1,
            timestamp: now,
            kind: "status".to_string(),
            stream: None,
            data: format!("{status:?}").to_lowercase(),
        }],
    };
    {
        state.0.jobs.write().await.insert(job.id, stored);
        state
            .0
            .event_notifiers
            .write()
            .await
            .insert(job.id, Arc::new(Notify::new()));
    }
    persist_job(&state, job.id).await?;

    if state.0.config.execution_mode == ExecutionMode::Integrated && inputs_ready {
        schedule_integrated(state.clone(), job.id);
    }
    Ok((StatusCode::ACCEPTED, Json(job)))
}

async fn get_job(
    State(state): State<AppState>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<Uuid>,
) -> Result<Json<Job>, ApiError> {
    let principal = require_user(&state, &headers)?;
    let jobs = state.0.jobs.read().await;
    let stored = owned_job(&jobs, id, &principal.id)?;
    Ok(Json(stored.job.clone()))
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ResultPageQuery {
    offset: Option<usize>,
    limit: Option<usize>,
    search: Option<String>,
    sort_column: Option<usize>,
    descending: Option<bool>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ResultPage {
    result_index: usize,
    name: String,
    columns: Vec<String>,
    rows: Vec<serde_json::Value>,
    offset: usize,
    limit: usize,
    total_rows: usize,
    filtered_rows: usize,
}

async fn get_result_page(
    State(state): State<AppState>,
    headers: HeaderMap,
    AxumPath((id, index)): AxumPath<(Uuid, usize)>,
    Query(query): Query<ResultPageQuery>,
) -> Result<Json<ResultPage>, ApiError> {
    let principal = require_user(&state, &headers)?;
    let result = {
        let jobs = state.0.jobs.read().await;
        let stored = owned_job(&jobs, id, &principal.id)?;
        stored.job.results.get(index).cloned().ok_or_else(|| {
            ApiError::new(StatusCode::NOT_FOUND, "result_not_found", "Result not found")
        })?
    };
    let object = result.as_object().ok_or_else(|| {
        ApiError::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "not_tabular",
            "Result is not tabular",
        )
    })?;
    let rows = object
        .get("rows")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| {
            ApiError::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                "not_tabular",
                "Result has no row collection",
            )
        })?;
    let columns = object
        .get("columns")
        .and_then(serde_json::Value::as_array)
        .map(|values| {
            values
                .iter()
                .map(|value| value.as_str().unwrap_or_default().to_string())
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    if let Some(data_ref) = object.get("dataRef").and_then(serde_json::Value::as_str) {
        return page_jsonl_result(&state, id, index, data_ref, object, &query).await;
    }
    let search = query.search.as_deref().map(str::trim).filter(|value| !value.is_empty());
    let mut filtered = rows
        .iter()
        .filter(|row| {
            search.is_none_or(|needle| {
                row.to_string()
                    .to_lowercase()
                    .contains(&needle.to_lowercase())
            })
        })
        .cloned()
        .collect::<Vec<_>>();
    if let Some(column) = query.sort_column {
        filtered.sort_by(|left, right| {
            let ordering = compare_result_rows(left, right, column);
            if query.descending.unwrap_or(false) {
                ordering.reverse()
            } else {
                ordering
            }
        });
    }
    let offset = query.offset.unwrap_or(0).min(filtered.len());
    let limit = query.limit.unwrap_or(100).clamp(1, 1_000);
    let filtered_rows = filtered.len();
    let page = filtered.into_iter().skip(offset).take(limit).collect();
    Ok(Json(ResultPage {
        result_index: index,
        name: object
            .get("name")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("Result")
            .to_string(),
        columns,
        rows: page,
        offset,
        limit,
        total_rows: rows.len(),
        filtered_rows,
    }))
}

fn compare_result_rows(
    left: &serde_json::Value,
    right: &serde_json::Value,
    column: usize,
) -> std::cmp::Ordering {
    let scalar = |row: &serde_json::Value| {
        row.as_array()
            .and_then(|values| values.get(column))
            .map(|value| value.get("value").unwrap_or(value))
            .cloned()
    };
    let left = scalar(left);
    let right = scalar(right);
    match (
        left.as_ref().and_then(serde_json::Value::as_f64),
        right.as_ref().and_then(serde_json::Value::as_f64),
    ) {
        (Some(left), Some(right)) => left.total_cmp(&right),
        _ => left.map(|value| value.to_string()).cmp(&right.map(|value| value.to_string())),
    }
}

/// The first `keep` rows of a result in sort order, read one at a time
/// without holding them all: rows are added until there are twice as many
/// as needed, then sorted and cut back. Ties keep the order rows were read
/// in, as a stable sort of every row would.
struct TopRows {
    column: usize,
    descending: bool,
    keep: usize,
    rows: Vec<(usize, serde_json::Value)>,
    read: usize,
}

impl TopRows {
    fn new(column: usize, descending: bool, keep: usize) -> Self {
        Self {
            column,
            descending,
            keep,
            rows: Vec::new(),
            read: 0,
        }
    }

    fn push(&mut self, row: serde_json::Value) {
        self.rows.push((self.read, row));
        self.read += 1;
        if self.rows.len() >= 2 * self.keep.max(1) {
            self.cut();
        }
    }

    /// Rows held now: at most twice `keep`.
    #[cfg(test)]
    fn held(&self) -> usize {
        self.rows.len()
    }

    fn cut(&mut self) {
        let (column, descending) = (self.column, self.descending);
        self.rows.sort_by(|(left_at, left), (right_at, right)| {
            let ordering = compare_result_rows(left, right, column);
            let ordering = if descending {
                ordering.reverse()
            } else {
                ordering
            };
            ordering.then(left_at.cmp(right_at))
        });
        self.rows.truncate(self.keep);
    }

    fn page(mut self, offset: usize, limit: usize) -> Vec<serde_json::Value> {
        self.cut();
        self.rows
            .into_iter()
            .skip(offset)
            .take(limit)
            .map(|(_, row)| row)
            .collect()
    }
}

async fn page_jsonl_result(
    state: &AppState,
    id: Uuid,
    index: usize,
    data_ref: &str,
    object: &serde_json::Map<String, serde_json::Value>,
    query: &ResultPageQuery,
) -> Result<Json<ResultPage>, ApiError> {
    let relative = Path::new(data_ref);
    if relative.is_absolute()
        || relative.components().any(|component| !matches!(component, Component::Normal(_)))
    {
        return Err(ApiError::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid_result_reference",
            "Result data reference is invalid",
        ));
    }
    let file = fs::File::open(artifacts_dir(state, id).join(relative))
        .await
        .map_err(|_| ApiError::new(StatusCode::NOT_FOUND, "result_data_not_found", "Full result data is not available"))?;
    let mut lines = BufReader::new(file).lines();
    let search = query.search.as_deref().map(str::trim).filter(|value| !value.is_empty());
    let search_lower = search.map(str::to_lowercase);
    let offset = query.offset.unwrap_or(0);
    let limit = query.limit.unwrap_or(100).clamp(1, 1_000);
    let mut total_rows = 0_usize;
    let mut filtered_rows = 0_usize;
    let mut page = Vec::with_capacity(limit);
    let mut sortable = query.sort_column.map(|column| {
        TopRows::new(
            column,
            query.descending.unwrap_or(false),
            offset.saturating_add(limit),
        )
    });
    while let Some(line) = lines.next_line().await.map_err(ApiError::internal)? {
        if line.trim().is_empty() {
            continue;
        }
        total_rows += 1;
        if search_lower
            .as_deref()
            .is_some_and(|needle| !line.to_lowercase().contains(needle))
        {
            continue;
        }
        let row = serde_json::from_str::<serde_json::Value>(&line).map_err(|error| {
            ApiError::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                "invalid_result_data",
                format!("Result row {total_rows} is invalid JSON: {error}"),
            )
        })?;
        if let Some(rows) = sortable.as_mut() {
            rows.push(row);
        } else if filtered_rows >= offset && page.len() < limit {
            page.push(row);
        }
        filtered_rows += 1;
    }
    if let Some(rows) = sortable {
        page = rows.page(offset, limit);
    }
    let columns = object
        .get("columns")
        .and_then(serde_json::Value::as_array)
        .map(|values| values.iter().map(|value| value.as_str().unwrap_or_default().to_string()).collect())
        .unwrap_or_default();
    Ok(Json(ResultPage {
        result_index: index,
        name: object.get("name").and_then(serde_json::Value::as_str).unwrap_or("Result").to_string(),
        columns,
        rows: page,
        offset,
        limit,
        total_rows,
        filtered_rows,
    }))
}

async fn cancel_job(
    State(state): State<AppState>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<Uuid>,
) -> Result<Json<Job>, ApiError> {
    let principal = require_user(&state, &headers)?;
    let immediate = {
        let mut jobs = state.0.jobs.write().await;
        let stored = jobs.get_mut(&id).ok_or_else(not_found)?;
        if stored.owner_id != principal.id {
            return Err(not_found());
        }
        if stored.job.status.terminal() {
            return Ok(Json(stored.job.clone()));
        }
        stored.job.cancel_requested = true;
        push_event(stored, "status", None, "cancel requested");
        matches!(stored.job.status, JobStatus::Staging | JobStatus::Queued)
    };
    notify_event(&state, id).await;
    persist_job(&state, id).await?;
    if immediate {
        update_status(&state, id, JobStatus::Cancelled, None, None).await?;
        let jobs = state.0.jobs.read().await;
        return Ok(Json(jobs.get(&id).expect("job exists").job.clone()));
    }
    let cancel_sent = if let Some(cancel) = state.0.cancellations.lock().await.remove(&id) {
        cancel.send(()).is_ok()
    } else {
        false
    };
    if cancel_sent {
        let notifier = event_notifier(&state, id).await;
        let notified = notifier.notified();
        {
            let jobs = state.0.jobs.read().await;
            let stored = jobs.get(&id).ok_or_else(not_found)?;
            if stored.job.status.terminal() {
                return Ok(Json(stored.job.clone()));
            }
        }
        let _ = tokio::time::timeout(Duration::from_secs(5), notified).await;
    }
    let jobs = state.0.jobs.read().await;
    Ok(Json(jobs.get(&id).expect("job exists").job.clone()))
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct InputUpload {
    path: String,
    received: u64,
    expected: u64,
    complete: bool,
}

async fn upload_input(
    State(state): State<AppState>,
    headers: HeaderMap,
    AxumPath((id, name)): AxumPath<(Uuid, String)>,
    body: Body,
) -> Result<Json<InputUpload>, ApiError> {
    let principal = require_user(&state, &headers)?;
    let relative = safe_relative_path(&name)?;
    let declared = {
        let jobs = state.0.jobs.read().await;
        let stored = owned_job(&jobs, id, &principal.id)?;
        if stored.job.status != JobStatus::Staging {
            return Err(ApiError::new(
                StatusCode::CONFLICT,
                "inputs_closed",
                "Inputs can only be uploaded while the job is staging",
            ));
        }
        stored
            .job
            .input_files
            .iter()
            .find(|input| Path::new(&input.path) == relative)
            .cloned()
            .ok_or_else(|| {
                ApiError::new(
                    StatusCode::NOT_FOUND,
                    "input_not_declared",
                    "Input path was not declared when the job was submitted",
                )
            })?
    };
    let destination = inputs_dir(&state, id).join(&relative);
    if let Some(parent) = destination.parent() {
        fs::create_dir_all(parent)
            .await
            .map_err(ApiError::internal)?;
    }
    let current = fs::metadata(&destination)
        .await
        .map(|metadata| metadata.len())
        .unwrap_or(0);
    let requested_start = parse_content_range_start(&headers, declared.size)?;
    let start = requested_start.unwrap_or(0);
    if start != current && !(start == 0 && current > 0) {
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            "upload_offset_mismatch",
            format!("Expected upload offset {current}, received {start}"),
        ));
    }
    let mut options = fs::OpenOptions::new();
    options.create(true).write(true);
    if start == 0 {
        options.truncate(true);
    } else {
        options.append(true);
    }
    let mut file = options
        .open(&destination)
        .await
        .map_err(ApiError::internal)?;
    let mut received = start;
    let mut stream = body.into_data_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(ApiError::internal)?;
        received = received.checked_add(chunk.len() as u64).ok_or_else(|| {
            ApiError::new(
                StatusCode::PAYLOAD_TOO_LARGE,
                "input_too_large",
                "Input exceeds declared size",
            )
        })?;
        if received > declared.size {
            return Err(ApiError::new(
                StatusCode::PAYLOAD_TOO_LARGE,
                "input_too_large",
                "Input exceeds declared size",
            ));
        }
        file.write_all(&chunk).await.map_err(ApiError::internal)?;
    }
    file.flush().await.map_err(ApiError::internal)?;
    Ok(Json(InputUpload {
        path: declared.path,
        received,
        expected: declared.size,
        complete: received == declared.size,
    }))
}

async fn finalize_inputs(
    State(state): State<AppState>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<Uuid>,
) -> Result<Json<Job>, ApiError> {
    let principal = require_user(&state, &headers)?;
    let inputs = {
        let jobs = state.0.jobs.read().await;
        let stored = owned_job(&jobs, id, &principal.id)?;
        if stored.job.status != JobStatus::Staging {
            return Err(ApiError::new(
                StatusCode::CONFLICT,
                "inputs_closed",
                "Job is not waiting for inputs",
            ));
        }
        stored.job.input_files.clone()
    };
    for input in &inputs {
        let path = inputs_dir(&state, id).join(safe_relative_path(&input.path)?);
        if input.size == 0 && !fs::try_exists(&path).await.unwrap_or(false) {
            if let Some(parent) = path.parent() {
                fs::create_dir_all(parent)
                    .await
                    .map_err(ApiError::internal)?;
            }
            fs::write(&path, []).await.map_err(ApiError::internal)?;
        }
        verify_input(&path, input).await?;
    }
    {
        let mut jobs = state.0.jobs.write().await;
        let stored = jobs.get_mut(&id).ok_or_else(not_found)?;
        stored.job.inputs_ready = true;
        stored.job.status = JobStatus::Queued;
        push_event(stored, "status", None, "queued");
    }
    notify_event(&state, id).await;
    persist_job(&state, id).await?;
    if state.0.config.execution_mode == ExecutionMode::Integrated {
        schedule_integrated(state.clone(), id);
    }
    let jobs = state.0.jobs.read().await;
    Ok(Json(jobs.get(&id).expect("job exists").job.clone()))
}

async fn retry_job(
    State(state): State<AppState>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<Uuid>,
) -> Result<(StatusCode, Json<Job>), ApiError> {
    let principal = require_user(&state, &headers)?;
    {
        let jobs = state.0.jobs.read().await;
        let stored = owned_job(&jobs, id, &principal.id)?;
        if !stored.job.status.terminal() {
            return Err(ApiError::new(
                StatusCode::CONFLICT,
                "job_not_terminal",
                "Only terminal jobs can be retried",
            ));
        }
    }
    let retried = create_retry(&state, id, true).await?;
    Ok((StatusCode::ACCEPTED, Json(retried)))
}

async fn job_events(
    State(state): State<AppState>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<Uuid>,
    Query(resume): Query<EventsQuery>,
) -> Result<Sse<impl futures_core::Stream<Item = Result<Event, Infallible>>>, ApiError> {
    let principal = require_user(&state, &headers)?;
    {
        let jobs = state.0.jobs.read().await;
        owned_job(&jobs, id, &principal.id)?;
    }
    // A reconnecting EventSource sends the id of the last event it saw;
    // other clients can say the same with ?afterSequence=.
    let seen = headers
        .get("last-event-id")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.trim().parse::<u64>().ok())
        .or(resume.after_sequence)
        .unwrap_or(0);
    let notifier = event_notifier(&state, id).await;
    let stream = async_stream::stream! {
        let mut next_sequence = seen.saturating_add(1);
        loop {
            let notified = notifier.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let (events, terminal) = {
                let jobs = state.0.jobs.read().await;
                let Some(stored) = jobs.get(&id) else { break };
                (
                    stored.events.iter().filter(|event| event.sequence >= next_sequence).cloned().collect::<Vec<_>>(),
                    stored.job.status.terminal(),
                )
            };
            for job_event in events {
                next_sequence = job_event.sequence + 1;
                let event = Event::default()
                    .id(job_event.sequence.to_string())
                    .event(job_event.kind.clone())
                    .json_data(job_event)
                    .unwrap_or_else(|_| Event::default().event("error").data("event serialization failed"));
                yield Ok(event);
            }
            if terminal {
                break;
            }
            notified.await;
        }
    };
    Ok(Sse::new(stream).keep_alive(KeepAlive::default()))
}

async fn list_artifacts(
    State(state): State<AppState>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<Uuid>,
) -> Result<Json<ArtifactList>, ApiError> {
    let principal = require_user(&state, &headers)?;
    {
        let jobs = state.0.jobs.read().await;
        owned_job(&jobs, id, &principal.id)?;
    }
    let root = artifacts_dir(&state, id);
    let known = state
        .0
        .artifact_checksums
        .lock()
        .await
        .remove(&id)
        .unwrap_or_default();
    let (artifacts, known) = list_artifact_files(&root, id, &known).await?;
    state.0.artifact_checksums.lock().await.insert(id, known);
    Ok(Json(ArtifactList { artifacts }))
}

async fn download_artifact(
    State(state): State<AppState>,
    headers: HeaderMap,
    AxumPath((id, name)): AxumPath<(Uuid, String)>,
) -> Result<Response, ApiError> {
    let principal = require_user(&state, &headers)?;
    {
        let jobs = state.0.jobs.read().await;
        owned_job(&jobs, id, &principal.id)?;
    }
    let relative = Path::new(&name);
    if name.is_empty()
        || relative.is_absolute()
        || relative
            .components()
            .any(|component| !matches!(component, Component::Normal(_)))
    {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "invalid_artifact",
            "Invalid artifact name",
        ));
    }
    let path = artifacts_dir(&state, id).join(relative);
    let mut file = fs::File::open(&path)
        .await
        .map_err(|_| ApiError::new(StatusCode::NOT_FOUND, "not_found", "Artifact not found"))?;
    let size = file.metadata().await.map_err(ApiError::internal)?.len();
    let range = match headers
        .get(header::RANGE)
        .and_then(|value| value.to_str().ok())
    {
        Some(value) => match byte_range(value, size) {
            ByteRange::Satisfiable(start, end) => Some((start, end)),
            ByteRange::Unsatisfiable => {
                return Response::builder()
                    .status(StatusCode::RANGE_NOT_SATISFIABLE)
                    .header(header::CONTENT_RANGE, format!("bytes */{size}"))
                    .body(Body::empty())
                    .map_err(ApiError::internal);
            }
            ByteRange::Ignored => None,
        },
        None => None,
    };
    let (status, content_range, content_length, body) = if let Some((start, end)) = range {
        file.seek(SeekFrom::Start(start)).await.map_err(ApiError::internal)?;
        let length = end - start + 1;
        (
            StatusCode::PARTIAL_CONTENT,
            Some(format!("bytes {start}-{end}/{size}")),
            length,
            Body::from_stream(ReaderStream::new(file.take(length))),
        )
    } else {
        (StatusCode::OK, None, size, Body::from_stream(ReaderStream::new(file)))
    };
    let mut builder = Response::builder()
        .status(status)
        .header(
            header::CONTENT_TYPE,
            artifact_media_type(relative).unwrap_or("application/octet-stream"),
        )
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::CONTENT_LENGTH, content_length)
        .header(
            header::CONTENT_DISPOSITION,
            content_disposition(
                relative
                    .file_name()
                    .and_then(|value| value.to_str())
                    .unwrap_or("artifact"),
            ),
        );
    if let Some(content_range) = content_range {
        builder = builder.header(header::CONTENT_RANGE, content_range);
    }
    builder
        .body(body)
        .map_err(ApiError::internal)
}

/// The most served for an open-ended range (`bytes=N-`), so a client that
/// asks for "the rest" of a large artifact gets it a piece at a time.
const OPEN_RANGE_LIMIT: u64 = 8 * 1024 * 1024;

/// What a Range header asks of a file of `size` bytes (RFC 9110, 14.1).
#[derive(Debug, PartialEq, Eq)]
enum ByteRange {
    /// Bytes `start..=end`.
    Satisfiable(u64, u64),
    /// A valid range that lies outside the file: 416.
    Unsatisfiable,
    /// Not a single byte range this server reads: served as if absent.
    Ignored,
}

fn byte_range(header: &str, size: u64) -> ByteRange {
    let Some((first, last)) = header
        .trim()
        .strip_prefix("bytes=")
        .filter(|spec| !spec.contains(','))
        .and_then(|spec| spec.split_once('-'))
    else {
        return ByteRange::Ignored;
    };
    let (first, last) = (first.trim(), last.trim());
    if first.is_empty() {
        // The last `last` bytes.
        return match last.parse::<u64>() {
            Ok(0) => ByteRange::Unsatisfiable,
            Ok(_) if size == 0 => ByteRange::Unsatisfiable,
            Ok(count) => ByteRange::Satisfiable(size.saturating_sub(count), size - 1),
            Err(_) => ByteRange::Ignored,
        };
    }
    let Ok(start) = first.parse::<u64>() else {
        return ByteRange::Ignored;
    };
    let end = if last.is_empty() {
        start.saturating_add(OPEN_RANGE_LIMIT - 1)
    } else {
        match last.parse::<u64>() {
            Ok(end) if end >= start => end,
            _ => return ByteRange::Ignored,
        }
    };
    if start >= size {
        return ByteRange::Unsatisfiable;
    }
    ByteRange::Satisfiable(start, end.min(size - 1))
}

/// `Content-Disposition` for a download named `name` (RFC 6266): an ASCII
/// stand-in in `filename`, with quotes, backslashes and anything outside
/// printable ASCII replaced, and the real name, percent-encoded as UTF-8,
/// in `filename*`.
fn content_disposition(name: &str) -> String {
    let fallback: String = name
        .chars()
        .map(|c| {
            if (c.is_ascii_graphic() || c == ' ') && c != '"' && c != '\\' {
                c
            } else {
                '_'
            }
        })
        .collect();
    let mut encoded = String::with_capacity(name.len());
    for byte in name.bytes() {
        if byte.is_ascii_alphanumeric() || b"!#$&+-.^_`|~".contains(&byte) {
            encoded.push(char::from(byte));
        } else {
            encoded.push_str(&format!("%{byte:02X}"));
        }
    }
    format!("attachment; filename=\"{fallback}\"; filename*=UTF-8''{encoded}")
}

async fn register_worker(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<WorkerRegistrationRequest>,
) -> Result<StatusCode, ApiError> {
    let principal = require_worker(&state, &headers)?;
    let worker_id = if request.worker_id.trim().is_empty() {
        principal.id
    } else {
        request.worker_id
    };
    let mut capabilities = request.capabilities;
    capabilities.executors.retain(|executor| {
        state
            .0
            .config
            .allowed_executors
            .iter()
            .any(|allowed| allowed == executor)
    });
    if capabilities.executors.is_empty() {
        capabilities.executors.push("biolang".to_string());
    }
    capabilities.owner_ids.sort();
    capabilities.owner_ids.dedup();
    state
        .0
        .worker_capabilities
        .write()
        .await
        .insert(worker_id, capabilities);
    Ok(StatusCode::NO_CONTENT)
}

async fn lease_job(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, ApiError> {
    let principal = require_worker(&state, &headers)?;
    if state.0.config.execution_mode != ExecutionMode::Worker {
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            "integrated_mode",
            "This server runs jobs itself; set SOMER_EXECUTION_MODE=worker to use workers",
        ));
    }
    if !state.0.accepting.load(Ordering::Acquire) {
        return Ok(StatusCode::NO_CONTENT.into_response());
    }
    fail_blocked_jobs(&state).await;
    let worker_id = headers
        .get("x-somer-worker-id")
        .and_then(|value| value.to_str().ok())
        .unwrap_or(&principal.id)
        .to_string();
    let capabilities = state
        .0
        .worker_capabilities
        .read()
        .await
        .get(&worker_id)
        .cloned()
        .unwrap_or_else(|| WorkerCapabilities {
            executors: vec!["biolang".to_string()],
            tools: Vec::new(),
            owner_ids: Vec::new(),
        });
    let mut jobs = state.0.jobs.write().await;
    let now = Utc::now();
    let next_id = jobs
        .values()
        .filter(|stored| {
            stored.job.status == JobStatus::Queued
                && stored.job.inputs_ready
                && stored
                    .job
                    .available_at
                    .is_none_or(|available| available <= now)
                && dependencies_succeeded(&jobs, stored)
                && capabilities
                    .executors
                    .iter()
                    .any(|executor| executor == &stored.job.executor)
                && (capabilities.owner_ids.is_empty()
                    || capabilities
                        .owner_ids
                        .iter()
                        .any(|owner| owner == &stored.owner_id))
        })
        .min_by(|left, right| {
            right
                .job
                .priority
                .cmp(&left.job.priority)
                .then_with(|| left.job.created_at.cmp(&right.job.created_at))
        })
        .map(|stored| stored.job.id);
    let Some(id) = next_id else {
        return Ok(StatusCode::NO_CONTENT.into_response());
    };
    let stored = jobs.get_mut(&id).expect("leased job exists");
    stored.job.status = JobStatus::Running;
    stored.job.started_at = Some(Utc::now());
    stored.job.worker_id = Some(worker_id);
    stored.job.last_heartbeat = Some(Utc::now());
    push_event(stored, "status", None, "running");
    let lease = WorkerLease {
        job: Some(LeasedJob {
            job: stored.job.clone(),
            owner_id: stored.owner_id.clone(),
            source: stored.source.clone(),
            command: stored.command.clone(),
            environment: stored.environment.clone(),
            source_files: stored.source_files.clone(),
            input_files: stored.job.input_files.clone(),
        }),
    };
    drop(jobs);
    notify_event(&state, id).await;
    state.0.state_changed.notify_waiters();
    persist_job(&state, id).await?;
    Ok((StatusCode::OK, Json(lease)).into_response())
}

async fn fail_blocked_jobs(state: &AppState) {
    let blocked = {
        let jobs = state.0.jobs.read().await;
        jobs.values()
            .filter(|stored| {
                stored.job.status == JobStatus::Queued && dependency_failed(&jobs, stored)
            })
            .map(|stored| stored.job.id)
            .collect::<Vec<_>>()
    };
    for id in blocked {
        let _ = fail_job(state, id, "A dependency did not succeed".to_string()).await;
    }
}

async fn worker_heartbeat(
    State(state): State<AppState>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<Uuid>,
    Json(request): Json<WorkerHeartbeatRequest>,
) -> Result<Json<WorkerHeartbeatResponse>, ApiError> {
    let principal = require_worker(&state, &headers)?;
    let worker_id = request.worker_id.as_deref().unwrap_or(&principal.id);
    {
        let mut jobs = state.0.jobs.write().await;
        let stored = jobs.get_mut(&id).ok_or_else(not_found)?;
        if stored.job.status != JobStatus::Running {
            return Ok(Json(WorkerHeartbeatResponse {
                cancel_requested: stored.job.cancel_requested,
            }));
        }
        if stored.job.worker_id.as_deref() != Some(worker_id) {
            return Err(ApiError::new(
                StatusCode::CONFLICT,
                "lease_owner_mismatch",
                "Job is leased to another worker",
            ));
        }
        stored.job.last_heartbeat = Some(Utc::now());
        let cancel_requested = stored.job.cancel_requested;
        drop(jobs);
        schedule_persist(&state, id).await;
        Ok(Json(WorkerHeartbeatResponse { cancel_requested }))
    }
}

async fn download_worker_input(
    State(state): State<AppState>,
    headers: HeaderMap,
    AxumPath((id, name)): AxumPath<(Uuid, String)>,
) -> Result<Response, ApiError> {
    require_worker_job(&state, &headers, id).await?;
    let relative = safe_relative_path(&name)?;
    {
        let jobs = state.0.jobs.read().await;
        let stored = jobs.get(&id).ok_or_else(not_found)?;
        if !stored
            .job
            .input_files
            .iter()
            .any(|input| Path::new(&input.path) == relative)
        {
            return Err(not_found());
        }
    }
    let file = fs::File::open(inputs_dir(&state, id).join(relative))
        .await
        .map_err(|_| not_found())?;
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/octet-stream")
        .body(Body::from_stream(ReaderStream::new(file)))
        .map_err(ApiError::internal)
}

async fn upload_worker_artifact(
    State(state): State<AppState>,
    headers: HeaderMap,
    AxumPath((id, name)): AxumPath<(Uuid, String)>,
    body: Body,
) -> Result<StatusCode, ApiError> {
    require_worker_job(&state, &headers, id).await?;
    let relative = safe_relative_path(&name)?;
    let destination = artifacts_dir(&state, id).join(&relative);
    if let Some(parent) = destination.parent() {
        fs::create_dir_all(parent).await.map_err(ApiError::internal)?;
    }
    let bytes = to_bytes(body, MAX_WORKER_ARTIFACT_BYTES)
        .await
        .map_err(|_| {
            ApiError::new(
                StatusCode::PAYLOAD_TOO_LARGE,
                "artifact_too_large",
                "Worker artifacts are limited to 512 MiB per upload",
            )
        })?;
    fs::write(&destination, bytes)
        .await
        .map_err(ApiError::internal)?;
    append_event(
        &state,
        id,
        "artifact",
        None,
        &relative.to_string_lossy().replace('\\', "/"),
    )
    .await?;
    Ok(StatusCode::CREATED)
}

async fn worker_event(
    State(state): State<AppState>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<Uuid>,
    Json(request): Json<WorkerEventRequest>,
) -> Result<StatusCode, ApiError> {
    require_worker_job(&state, &headers, id).await?;
    if request.data.len() > MAX_EVENT_BYTES {
        return Err(ApiError::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "event_too_large",
            "Worker events are limited to 2 MiB",
        ));
    }
    append_event(
        &state,
        id,
        &request.kind,
        request.stream.as_deref(),
        &request.data,
    )
    .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn worker_finish(
    State(state): State<AppState>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<Uuid>,
    Json(request): Json<WorkerFinishRequest>,
) -> Result<Json<Job>, ApiError> {
    require_worker_job(&state, &headers, id).await?;
    if !request.status.terminal() {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "invalid_status",
            "Finish status must be terminal",
        ));
    }
    let status = {
        let jobs = state.0.jobs.read().await;
        let stored = jobs.get(&id).ok_or_else(not_found)?;
        if stored.job.cancel_requested {
            JobStatus::Cancelled
        } else {
            request.status
        }
    };
    update_status(&state, id, status, request.exit_code, None).await?;
    let jobs = state.0.jobs.read().await;
    Ok(Json(jobs.get(&id).ok_or_else(not_found)?.job.clone()))
}

async fn execute_integrated(state: AppState, id: Uuid) -> Result<(), ApiError> {
    let _permit = state
        .0
        .integrated_slots
        .clone()
        .acquire_owned()
        .await
        .map_err(ApiError::internal)?;
    if !start_integrated(&state, id).await? {
        return Ok(());
    }
    let (
        owner_id,
        executor,
        entrypoint,
        source,
        shell_command,
        environment,
        source_files,
        input_files,
    ) = {
        let jobs = state.0.jobs.read().await;
        let stored = jobs.get(&id).ok_or_else(not_found)?;
        (
            stored.owner_id.clone(),
            stored.job.executor.clone(),
            stored.job.entrypoint.clone(),
            stored.source.clone(),
            stored.command.clone(),
            stored.environment.clone(),
            stored.source_files.clone(),
            stored.job.input_files.clone(),
        )
    };
    let work = workspace_dir(&state, &owner_id, id);
    write_job_sources(&work, &entrypoint, &source, &source_files).await?;
    stage_inputs(&state, id, &work, &input_files).await?;
    {
        let jobs = state.0.jobs.read().await;
        let stored = jobs.get(&id).ok_or_else(not_found)?;
        if stored.job.status != JobStatus::Running {
            return Ok(());
        }
    }
    // bl runs inside the job's folder, so the script is named from there. A
    // path through the data folder broke when that folder was relative, as
    // the default "data" is.
    let source_path = PathBuf::from(&entrypoint);
    let mut command = integrated_command(
        &state.0.config.biolang_bin,
        &executor,
        &source_path,
        shell_command.as_deref(),
    )?;
    command
        .current_dir(&work)
        .env_clear()
        .envs(runtime_environment())
        .envs(environment)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    if executor == "biolang" {
        command.env("BIOLANG_RESULT_DIR", "results");
    }
    let mut child = command
        .spawn()
        .with_context(|| {
            format!(
                "cannot start BioLang at {}",
                state.0.config.biolang_bin.display()
            )
        })
        .map_err(ApiError::internal)?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| ApiError::internal("stdout pipe unavailable"))?;
    let stderr = child
        .stderr
        .take()
        .ok_or_else(|| ApiError::internal("stderr pipe unavailable"))?;
    let stdout_task = tokio::spawn(stream_integrated_output(
        state.clone(),
        id,
        "stdout",
        stdout,
        executor == "biolang",
    ));
    let stderr_task = tokio::spawn(stream_integrated_output(
        state.clone(),
        id,
        "stderr",
        stderr,
        false,
    ));
    let (cancel_tx, cancel_rx) = oneshot::channel();
    state.0.cancellations.lock().await.insert(id, cancel_tx);
    let already_cancelled = {
        let jobs = state.0.jobs.read().await;
        jobs.get(&id)
            .is_some_and(|stored| stored.job.cancel_requested)
    };
    if already_cancelled && let Some(cancel) = state.0.cancellations.lock().await.remove(&id) {
        let _ = cancel.send(());
    }
    let status = tokio::select! {
        biased;
        status = child.wait() => Some(status.map_err(ApiError::internal)?),
        _ = cancel_rx => {
            let _ = child.kill().await;
            let _ = child.wait().await;
            None
        },
    };
    state.0.cancellations.lock().await.remove(&id);
    stdout_task.await.map_err(ApiError::internal)??;
    stderr_task.await.map_err(ApiError::internal)??;
    let Some(status) = status else {
        update_status(&state, id, JobStatus::Cancelled, None, None).await?;
        return Ok(());
    };
    collect_artifacts(&state, id, &work, &entrypoint, &source_files, &input_files).await?;
    update_status(
        &state,
        id,
        if status.success() {
            JobStatus::Succeeded
        } else {
            JobStatus::Failed
        },
        status.code(),
        None,
    )
    .await
}

fn schedule_integrated(state: AppState, id: Uuid) {
    tokio::spawn(async move {
        loop {
            let decision = {
                let jobs = state.0.jobs.read().await;
                let Some(stored) = jobs.get(&id) else {
                    return;
                };
                if stored.job.status != JobStatus::Queued {
                    return;
                }
                if dependency_failed(&jobs, stored) {
                    Some(Err("A dependency did not succeed".to_string()))
                } else if dependencies_succeeded(&jobs, stored) {
                    let delay = stored
                        .job
                        .available_at
                        .and_then(|available| (available - Utc::now()).to_std().ok())
                        .unwrap_or_default();
                    Some(Ok(delay))
                } else {
                    None
                }
            };
            match decision {
                Some(Err(message)) => {
                    let _ = fail_job(&state, id, message).await;
                    return;
                }
                Some(Ok(delay)) => {
                    if !delay.is_zero() {
                        tokio::time::sleep(delay).await;
                    }
                    if let Err(error) = execute_integrated(state.clone(), id).await {
                        let _ = fail_job(&state, id, error.message).await;
                    }
                    return;
                }
                None => state.0.state_changed.notified().await,
            }
        }
    });
}

fn integrated_command(
    biolang_bin: &Path,
    executor: &str,
    source_path: &Path,
    shell_command: Option<&str>,
) -> Result<Command, ApiError> {
    match executor {
        "biolang" => {
            let mut command = Command::new(biolang_bin);
            command.arg("run").arg(source_path).arg("--events");
            Ok(command)
        }
        "shell" => {
            let command_text = shell_command.ok_or_else(|| {
                ApiError::new(
                    StatusCode::BAD_REQUEST,
                    "invalid_job",
                    "Shell jobs require a command",
                )
            })?;
            #[cfg(windows)]
            let command = {
                let mut value = Command::new("cmd.exe");
                value.args(["/d", "/s", "/c", command_text]);
                value
            };
            #[cfg(not(windows))]
            let command = {
                let mut value = Command::new("/bin/sh");
                value.args(["-c", command_text]);
                value
            };
            Ok(command)
        }
        _ => Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "unsupported_executor",
            format!("Unsupported integrated executor: {executor}"),
        )),
    }
}

async fn stream_integrated_output<R>(
    state: AppState,
    id: Uuid,
    stream: &'static str,
    reader: R,
    structured: bool,
) -> Result<(), ApiError>
where
    R: tokio::io::AsyncRead + Unpin,
{
    if structured {
        let mut lines = BufReader::new(reader).lines();
        while let Some(line) = lines.next_line().await.map_err(ApiError::internal)? {
            if let Ok(event) = serde_json::from_str::<serde_json::Value>(&line)
                && event.get("protocol").and_then(|value| value.as_str())
                    == Some("biolang.events/v1")
            {
                match event.get("event").and_then(|value| value.as_str()) {
                    Some("output") => {
                        append_event(
                            &state,
                            id,
                            "output",
                            event.get("stream").and_then(|value| value.as_str()),
                            event.get("text").and_then(|value| value.as_str()).unwrap_or_default(),
                        )
                        .await?;
                    }
                    Some("result") => {
                        if let Some(value) = event.get("value")
                            && value.get("kind").and_then(|kind| kind.as_str()) != Some("nil")
                        {
                            append_event(&state, id, "result", None, &value.to_string()).await?;
                        }
                    }
                    Some("error") => {
                        append_event(
                            &state,
                            id,
                            "output",
                            Some("stderr"),
                            &format!(
                                "{}\n",
                                event
                                    .get("message")
                                    .and_then(|value| value.as_str())
                                    .unwrap_or("BioLang execution failed")
                            ),
                        )
                        .await?;
                    }
                    _ => {}
                }
                continue;
            }
            append_event(&state, id, "output", Some(stream), &format!("{line}\n")).await?;
        }
        return Ok(());
    }
    let mut reader = reader;
    let mut buffer = vec![0_u8; 16 * 1024];
    loop {
        let read = reader.read(&mut buffer).await.map_err(ApiError::internal)?;
        if read == 0 {
            return Ok(());
        }
        append_event(
            &state,
            id,
            "output",
            Some(stream),
            &String::from_utf8_lossy(&buffer[..read]),
        )
        .await?;
    }
}

async fn start_integrated(state: &AppState, id: Uuid) -> Result<bool, ApiError> {
    let mut jobs = state.0.jobs.write().await;
    let stored = jobs.get_mut(&id).ok_or_else(not_found)?;
    if stored.job.status != JobStatus::Queued
        || !stored.job.inputs_ready
        || stored.job.cancel_requested
        || stored
            .job
            .available_at
            .is_some_and(|available| available > Utc::now())
    {
        return Ok(false);
    }
    stored.job.status = JobStatus::Running;
    stored.job.started_at = Some(Utc::now());
    stored.job.worker_id = Some("integrated".to_string());
    push_event(stored, "status", None, "running");
    drop(jobs);
    state.0.state_changed.notify_waiters();
    persist_job(state, id).await?;
    Ok(true)
}

async fn collect_artifacts(
    state: &AppState,
    id: Uuid,
    work: &Path,
    entrypoint: &str,
    source_files: &[SourceFile],
    input_files: &[InputFile],
) -> Result<(), ApiError> {
    let target = artifacts_dir(state, id);
    fs::create_dir_all(&target)
        .await
        .map_err(ApiError::internal)?;
    let source_paths = std::iter::once(PathBuf::from(entrypoint))
        .chain(
            source_files
                .iter()
                .map(|source| PathBuf::from(&source.path)),
        )
        .collect::<HashSet<_>>();
    let input_paths = input_files
        .iter()
        .map(|input| PathBuf::from(&input.path))
        .collect::<HashSet<_>>();
    let mut directories = vec![(work.to_path_buf(), PathBuf::new())];
    while let Some((directory, relative_directory)) = directories.pop() {
        let mut entries = fs::read_dir(&directory).await.map_err(ApiError::internal)?;
        while let Some(entry) = entries.next_entry().await.map_err(ApiError::internal)? {
            let relative = relative_directory.join(entry.file_name());
            let metadata = entry.metadata().await.map_err(ApiError::internal)?;
            if metadata.is_dir() {
                directories.push((entry.path(), relative));
            } else if metadata.is_file()
                && !source_paths.contains(&relative)
                && !input_paths.contains(&relative)
            {
                let destination = target.join(&relative);
                if let Some(parent) = destination.parent() {
                    fs::create_dir_all(parent)
                        .await
                        .map_err(ApiError::internal)?;
                }
                fs::copy(entry.path(), destination)
                    .await
                    .map_err(ApiError::internal)?;
            }
        }
    }
    Ok(())
}

async fn write_job_sources(
    work: &Path,
    entrypoint: &str,
    source: &str,
    source_files: &[SourceFile],
) -> Result<(), ApiError> {
    fs::create_dir_all(work).await.map_err(ApiError::internal)?;
    let mut files = Vec::with_capacity(source_files.len() + 1);
    if !source.is_empty() {
        files.push(SourceFile {
            path: entrypoint.to_string(),
            content: source.to_string(),
        });
    }
    files.extend_from_slice(source_files);
    for file in files {
        let relative = safe_relative_path(&file.path)?;
        let destination = work.join(relative);
        if let Some(parent) = destination.parent() {
            fs::create_dir_all(parent)
                .await
                .map_err(ApiError::internal)?;
        }
        fs::write(destination, file.content)
            .await
            .map_err(ApiError::internal)?;
    }
    Ok(())
}

async fn stage_inputs(
    state: &AppState,
    id: Uuid,
    work: &Path,
    input_files: &[InputFile],
) -> Result<(), ApiError> {
    for input in input_files {
        let relative = safe_relative_path(&input.path)?;
        let source = inputs_dir(state, id).join(&relative);
        let destination = work.join(&relative);
        if let Some(parent) = destination.parent() {
            fs::create_dir_all(parent)
                .await
                .map_err(ApiError::internal)?;
        }
        if fs::hard_link(&source, &destination).await.is_err() {
            fs::copy(&source, &destination)
                .await
                .map_err(ApiError::internal)?;
        }
    }
    Ok(())
}

fn runtime_environment() -> HashMap<&'static str, String> {
    ["PATH", "HOME", "USERPROFILE", "SYSTEMROOT", "TMP", "TEMP"]
        .into_iter()
        .filter_map(|key| std::env::var(key).ok().map(|value| (key, value)))
        .collect()
}

fn safe_relative_path(path: &str) -> Result<PathBuf, ApiError> {
    let path = Path::new(path);
    if path.as_os_str().is_empty()
        || path.is_absolute()
        || path
            .components()
            .any(|component| !matches!(component, Component::Normal(_)))
    {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "invalid_path",
            "Job file paths must be safe relative paths",
        ));
    }
    Ok(path.to_path_buf())
}

fn parse_content_range_start(
    headers: &HeaderMap,
    declared_size: u64,
) -> Result<Option<u64>, ApiError> {
    let Some(value) = headers.get(header::CONTENT_RANGE) else {
        return Ok(None);
    };
    let value = value.to_str().map_err(|_| {
        ApiError::new(
            StatusCode::BAD_REQUEST,
            "invalid_content_range",
            "Content-Range must be valid ASCII",
        )
    })?;
    let value = value.strip_prefix("bytes ").ok_or_else(|| {
        ApiError::new(
            StatusCode::BAD_REQUEST,
            "invalid_content_range",
            "Content-Range must use byte units",
        )
    })?;
    let (range, total) = value.split_once('/').ok_or_else(|| {
        ApiError::new(
            StatusCode::BAD_REQUEST,
            "invalid_content_range",
            "Content-Range must include the total size",
        )
    })?;
    let (start, _) = range.split_once('-').ok_or_else(|| {
        ApiError::new(
            StatusCode::BAD_REQUEST,
            "invalid_content_range",
            "Content-Range must include a start and end",
        )
    })?;
    let total = total.parse::<u64>().map_err(|_| {
        ApiError::new(
            StatusCode::BAD_REQUEST,
            "invalid_content_range",
            "Content-Range total is invalid",
        )
    })?;
    if total != declared_size {
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            "input_size_mismatch",
            format!("Declared input size is {declared_size}, range total is {total}"),
        ));
    }
    start.parse::<u64>().map(Some).map_err(|_| {
        ApiError::new(
            StatusCode::BAD_REQUEST,
            "invalid_content_range",
            "Content-Range start is invalid",
        )
    })
}

async fn verify_input(path: &Path, input: &InputFile) -> Result<(), ApiError> {
    let metadata = fs::metadata(path).await.map_err(|_| {
        ApiError::new(
            StatusCode::CONFLICT,
            "input_incomplete",
            format!("Input '{}' has not been uploaded", input.path),
        )
    })?;
    if metadata.len() != input.size {
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            "input_incomplete",
            format!(
                "Input '{}' has {} of {} bytes",
                input.path,
                metadata.len(),
                input.size
            ),
        ));
    }
    if let Some(expected) = input.sha256.as_deref() {
        let actual = sha256_file(path).await?;
        if !actual.eq_ignore_ascii_case(expected) {
            return Err(ApiError::new(
                StatusCode::CONFLICT,
                "input_checksum_mismatch",
                format!("SHA-256 mismatch for '{}'", input.path),
            ));
        }
    }
    Ok(())
}

async fn sha256_file(path: &Path) -> Result<String, ApiError> {
    let mut file = fs::File::open(path).await.map_err(ApiError::internal)?;
    let mut digest = Sha256::new();
    let mut buffer = vec![0_u8; 1024 * 1024];
    loop {
        let read = file.read(&mut buffer).await.map_err(ApiError::internal)?;
        if read == 0 {
            break;
        }
        digest.update(&buffer[..read]);
    }
    Ok(format!("{:x}", digest.finalize()))
}

fn dependencies_succeeded(jobs: &HashMap<Uuid, StoredJob>, stored: &StoredJob) -> bool {
    stored.job.depends_on.iter().all(|dependency| {
        jobs.get(dependency)
            .is_some_and(|job| job.job.status == JobStatus::Succeeded)
    })
}

fn dependency_failed(jobs: &HashMap<Uuid, StoredJob>, stored: &StoredJob) -> bool {
    stored.job.depends_on.iter().any(|dependency| {
        jobs.get(dependency)
            .is_none_or(|job| matches!(job.job.status, JobStatus::Failed | JobStatus::Cancelled))
    })
}

/// The artifacts under `root`, and the checksums now known for them: those
/// in `known` are reused for files whose size and modification time match.
async fn list_artifact_files(
    root: &Path,
    id: Uuid,
    known: &KnownChecksums,
) -> Result<(Vec<Artifact>, KnownChecksums), ApiError> {
    let mut artifacts = Vec::new();
    let mut checksums = KnownChecksums::new();
    let mut directories = vec![(root.to_path_buf(), PathBuf::new())];
    while let Some((directory, relative_directory)) = directories.pop() {
        let Ok(mut entries) = fs::read_dir(&directory).await else {
            continue;
        };
        while let Some(entry) = entries.next_entry().await.map_err(ApiError::internal)? {
            let relative = relative_directory.join(entry.file_name());
            let metadata = entry.metadata().await.map_err(ApiError::internal)?;
            if metadata.is_dir() {
                directories.push((entry.path(), relative));
            } else if metadata.is_file() {
                let name = relative.to_string_lossy().replace('\\', "/");
                let size = metadata.len();
                let modified = metadata.modified().ok();
                let unchanged = |(was_size, was_modified, _): &&(
                    u64,
                    Option<std::time::SystemTime>,
                    String,
                )| {
                    *was_size == size && modified.is_some() && *was_modified == modified
                };
                let sha256 = if size > MAX_CHECKSUM_ARTIFACT_BYTES {
                    None
                } else if let Some((_, _, hash)) = known.get(&name).filter(unchanged) {
                    Some(hash.clone())
                } else {
                    Some(sha256_file(&entry.path()).await?)
                };
                if let Some(hash) = &sha256 {
                    checksums.insert(name.clone(), (size, modified, hash.clone()));
                }
                artifacts.push(Artifact {
                    download_url: format!("/v1/jobs/{id}/artifacts/{name}"),
                    name,
                    size,
                    media_type: artifact_media_type(&relative).map(str::to_string),
                    sha256,
                });
            }
        }
    }
    artifacts.sort_by(|left, right| left.name.cmp(&right.name));
    Ok((artifacts, checksums))
}

fn artifact_media_type(path: &Path) -> Option<&'static str> {
    match path.extension()?.to_str()?.to_ascii_lowercase().as_str() {
        "svg" => Some("image/svg+xml"),
        "png" => Some("image/png"),
        "jpg" | "jpeg" => Some("image/jpeg"),
        "html" | "htm" => Some("text/html"),
        "json" => Some("application/json"),
        "jsonl" | "ndjson" => Some("application/x-ndjson"),
        "csv" => Some("text/csv"),
        "tsv" => Some("text/tab-separated-values"),
        "txt" | "log" | "bl" | "md" => Some("text/plain"),
        "pdf" => Some("application/pdf"),
        "bam" => Some("application/vnd.ga4gh.bam"),
        "vcf" => Some("text/vcf"),
        _ => None,
    }
}

async fn append_event(
    state: &AppState,
    id: Uuid,
    kind: &str,
    stream: Option<&str>,
    data: &str,
) -> Result<(), ApiError> {
    {
        let mut jobs = state.0.jobs.write().await;
        let stored = jobs.get_mut(&id).ok_or_else(not_found)?;
        if stream == Some("stdout") {
            stored.job.stdout_offset += append_bounded(
                &mut stored.job.stdout,
                data,
                &mut stored.job.stdout_truncated,
            );
        } else if stream == Some("stderr") {
            stored.job.stderr_offset += append_bounded(
                &mut stored.job.stderr,
                data,
                &mut stored.job.stderr_truncated,
            );
        }
        if kind == "result" {
            let mut result: serde_json::Value = serde_json::from_str(data).map_err(|error| {
                ApiError::new(
                    StatusCode::BAD_REQUEST,
                    "invalid_result",
                    format!("Result event is not valid JSON: {error}"),
                )
            })?;
            if let Some(object) = result.as_object_mut() {
                let result_number = stored.job.results.len() + 1;
                let result_kind = object
                    .get("kind")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("result")
                    .to_string();
                object
                    .entry("id")
                    .or_insert_with(|| serde_json::Value::String(format!("result-{result_number}")));
                object.entry("name").or_insert_with(|| {
                    serde_json::Value::String(format!("{result_kind} {result_number}"))
                });
                if !object.contains_key("totalRows")
                    && let Some(length) = object
                        .get("rows")
                        .and_then(serde_json::Value::as_array)
                        .map(Vec::len)
                {
                    object.insert("totalRows".to_string(), serde_json::json!(length));
                }
            }
            stored.job.results.push(result);
        }
        push_event(stored, kind, stream, data);
    }
    if let Some(stream) = stream {
        append_log_chunk(state, id, stream, data).await?;
    }
    notify_event(state, id).await;
    schedule_persist(state, id).await;
    Ok(())
}

async fn update_status(
    state: &AppState,
    id: Uuid,
    status: JobStatus,
    exit_code: Option<i32>,
    worker_id: Option<String>,
) -> Result<(), ApiError> {
    let mut jobs = state.0.jobs.write().await;
    let stored = jobs.get_mut(&id).ok_or_else(not_found)?;
    if stored.job.status.terminal() && stored.job.status != status {
        return Ok(());
    }
    stored.job.status = status;
    stored.job.exit_code = exit_code;
    if status == JobStatus::Running {
        stored.job.started_at = Some(Utc::now());
    }
    if status.terminal() {
        stored.job.finished_at = Some(Utc::now());
    }
    if worker_id.is_some() {
        stored.job.worker_id = worker_id;
    }
    push_event(
        stored,
        "status",
        None,
        &format!("{status:?}").to_lowercase(),
    );
    drop(jobs);
    notify_event(state, id).await;
    persist_job(state, id).await?;
    state.0.state_changed.notify_waiters();
    if status == JobStatus::Failed {
        let _ = create_retry(state, id, false).await?;
    }
    Ok(())
}

async fn fail_job(state: &AppState, id: Uuid, message: String) -> Result<(), ApiError> {
    append_event(
        state,
        id,
        "output",
        Some("stderr"),
        &format!("SOMER: {message}\n"),
    )
    .await?;
    update_status(state, id, JobStatus::Failed, None, None).await
}

async fn create_retry(state: &AppState, id: Uuid, force: bool) -> Result<Job, ApiError> {
    let source = {
        let jobs = state.0.jobs.read().await;
        jobs.get(&id).cloned().ok_or_else(not_found)?
    };
    if !source.job.status.terminal() {
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            "job_not_terminal",
            "Only terminal jobs can be retried",
        ));
    }
    if !force && source.job.attempt >= source.job.retry_policy.max_attempts {
        return Ok(source.job);
    }
    let next_attempt = source.job.attempt.saturating_add(1);
    let retry_id = Uuid::new_v5(&id, &next_attempt.to_le_bytes());
    if let Some(existing) = state.0.jobs.read().await.get(&retry_id) {
        return Ok(existing.job.clone());
    }
    clone_inputs(state, id, retry_id, &source.job.input_files).await?;
    let now = Utc::now();
    let mut retry = source.clone();
    retry.job.id = retry_id;
    retry.job.status = if retry.job.inputs_ready {
        JobStatus::Queued
    } else {
        JobStatus::Staging
    };
    retry.job.created_at = now;
    retry.job.available_at = Some(
        now + chrono::Duration::seconds(
            source.job.retry_policy.backoff_seconds.min(i64::MAX as u64) as i64,
        ),
    );
    retry.job.started_at = None;
    retry.job.finished_at = None;
    retry.job.exit_code = None;
    retry.job.stdout.clear();
    retry.job.stderr.clear();
    retry.job.stdout_offset = 0;
    retry.job.stderr_offset = 0;
    retry.job.stdout_truncated = false;
    retry.job.stderr_truncated = false;
    retry.job.worker_id = None;
    retry.job.last_heartbeat = None;
    retry.job.cancel_requested = false;
    retry.job.results.clear();
    retry.job.attempt = next_attempt;
    retry.job.retry_of = Some(id);
    retry.job.root_job_id = Some(source.job.root_job_id.unwrap_or(id));
    retry.events = vec![JobEvent {
        sequence: 1,
        timestamp: now,
        kind: "status".to_string(),
        stream: None,
        data: format!("{:?} retry attempt {next_attempt}", retry.job.status).to_lowercase(),
    }];
    let job = retry.job.clone();
    {
        let mut jobs = state.0.jobs.write().await;
        if let Some(existing) = jobs.get(&retry_id) {
            return Ok(existing.job.clone());
        }
        jobs.insert(retry_id, retry);
    }
    state
        .0
        .event_notifiers
        .write()
        .await
        .insert(retry_id, Arc::new(Notify::new()));
    persist_job(state, retry_id).await?;
    state.0.state_changed.notify_waiters();
    if state.0.config.execution_mode == ExecutionMode::Integrated {
        schedule_integrated(state.clone(), retry_id);
    }
    Ok(job)
}

async fn clone_inputs(
    state: &AppState,
    source_id: Uuid,
    target_id: Uuid,
    input_files: &[InputFile],
) -> Result<(), ApiError> {
    for input in input_files {
        let relative = safe_relative_path(&input.path)?;
        let source = inputs_dir(state, source_id).join(&relative);
        let target = inputs_dir(state, target_id).join(&relative);
        if !fs::try_exists(&source).await.unwrap_or(false) {
            continue;
        }
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)
                .await
                .map_err(ApiError::internal)?;
        }
        if fs::hard_link(&source, &target).await.is_err() {
            fs::copy(source, target).await.map_err(ApiError::internal)?;
        }
    }
    Ok(())
}

fn push_event(stored: &mut StoredJob, kind: &str, stream: Option<&str>, data: &str) {
    stored.events.push(JobEvent {
        sequence: stored.events.last().map_or(1, |event| event.sequence + 1),
        timestamp: Utc::now(),
        kind: kind.to_string(),
        stream: stream.map(str::to_string),
        data: data.to_string(),
    });
    if stored.events.len() > MAX_RETAINED_EVENTS {
        let remove = stored.events.len() - MAX_RETAINED_EVENTS;
        stored.events.drain(..remove);
    }
}

async fn persist_job(state: &AppState, id: Uuid) -> Result<(), ApiError> {
    let _persist_guard = state.0.persist_lock.lock().await;
    let stored = {
        let jobs = state.0.jobs.read().await;
        jobs.get(&id).cloned().ok_or_else(not_found)?
    };
    let root = state.0.config.data_dir.join("jobs").join(id.to_string());
    fs::create_dir_all(&root)
        .await
        .map_err(ApiError::internal)?;
    let bytes = serde_json::to_vec_pretty(&stored).map_err(ApiError::internal)?;
    fs::write(root.join("job.json"), bytes)
        .await
        .map_err(ApiError::internal)
}

fn append_bounded(target: &mut String, data: &str, truncated: &mut bool) -> u64 {
    target.push_str(data);
    if target.len() <= MAX_OUTPUT_BYTES {
        return 0;
    }
    let mut remove = target.len() - MAX_OUTPUT_BYTES;
    while remove < target.len() && !target.is_char_boundary(remove) {
        remove += 1;
    }
    let removed_utf16_units = target[..remove].encode_utf16().count() as u64;
    target.drain(..remove);
    *truncated = true;
    removed_utf16_units
}

async fn append_log_chunk(
    state: &AppState,
    id: Uuid,
    stream: &str,
    data: &str,
) -> Result<(), ApiError> {
    if !matches!(stream, "stdout" | "stderr") {
        return Ok(());
    }
    let root = state.0.config.data_dir.join("jobs").join(id.to_string());
    fs::create_dir_all(&root)
        .await
        .map_err(ApiError::internal)?;
    let mut file = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(root.join(format!("{stream}.log")))
        .await
        .map_err(ApiError::internal)?;
    file.write_all(data.as_bytes())
        .await
        .map_err(ApiError::internal)
}

async fn event_notifier(state: &AppState, id: Uuid) -> Arc<Notify> {
    if let Some(notifier) = state.0.event_notifiers.read().await.get(&id).cloned() {
        return notifier;
    }
    let mut notifiers = state.0.event_notifiers.write().await;
    notifiers
        .entry(id)
        .or_insert_with(|| Arc::new(Notify::new()))
        .clone()
}

async fn notify_event(state: &AppState, id: Uuid) {
    event_notifier(state, id).await.notify_waiters();
}

async fn schedule_persist(state: &AppState, id: Uuid) {
    let mut scheduled = state.0.scheduled_persists.lock().await;
    if !scheduled.insert(id) {
        return;
    }
    let state = state.clone();
    tokio::spawn(async move {
        tokio::time::sleep(PERSIST_DEBOUNCE).await;
        state.0.scheduled_persists.lock().await.remove(&id);
        if let Err(error) = persist_job(&state, id).await {
            tracing::error!("cannot persist job {id}: {}", error.message);
        }
    });
}

async fn load_jobs(data_dir: &Path) -> anyhow::Result<HashMap<Uuid, StoredJob>> {
    let mut jobs = HashMap::new();
    let mut entries = fs::read_dir(data_dir.join("jobs")).await?;
    while let Some(entry) = entries.next_entry().await? {
        let path = entry.path().join("job.json");
        if let Ok(bytes) = fs::read(&path).await {
            match serde_json::from_slice::<StoredJob>(&bytes) {
                Ok(mut stored) => {
                    if matches!(stored.job.status, JobStatus::Running) {
                        stored.job.status = JobStatus::Failed;
                        stored.job.finished_at = Some(Utc::now());
                        push_event(&mut stored, "status", None, "failed: server restarted");
                    }
                    jobs.insert(stored.job.id, stored);
                }
                Err(error) => tracing::warn!("cannot load {}: {error}", path.display()),
            }
        }
    }
    Ok(jobs)
}

async fn recover_stale_leases(state: AppState) {
    loop {
        tokio::time::sleep(Duration::from_secs(30)).await;
        if state.0.config.execution_mode != ExecutionMode::Worker {
            continue;
        }
        let cutoff = Utc::now() - WORKER_LEASE_TIMEOUT;
        let stale = {
            let jobs = state.0.jobs.read().await;
            jobs.values()
                .filter(|stored| {
                    stored.job.status == JobStatus::Running
                        && stored
                            .job
                            .last_heartbeat
                            .or(stored.job.started_at)
                            .is_some_and(|heartbeat| heartbeat < cutoff)
                })
                .map(|stored| stored.job.id)
                .collect::<Vec<_>>()
        };
        for id in stale {
            let _ = append_event(
                &state,
                id,
                "output",
                Some("stderr"),
                "SOMER: worker heartbeat expired\n",
            )
            .await;
            let status = {
                let jobs = state.0.jobs.read().await;
                if jobs
                    .get(&id)
                    .is_some_and(|stored| stored.job.cancel_requested)
                {
                    JobStatus::Cancelled
                } else {
                    JobStatus::Failed
                }
            };
            let _ = update_status(&state, id, status, None, None).await;
        }
    }
}

async fn cleanup_expired_jobs(state: AppState) {
    loop {
        tokio::time::sleep(state.0.config.cleanup_interval).await;
        let now = Utc::now();
        let expired = {
            let jobs = state.0.jobs.read().await;
            let active_dependencies = jobs
                .values()
                .filter(|stored| !stored.job.status.terminal())
                .flat_map(|stored| stored.job.depends_on.iter().copied())
                .collect::<HashSet<_>>();
            jobs.values()
                .filter(|stored| stored.job.status.terminal())
                .filter(|stored| !active_dependencies.contains(&stored.job.id))
                .filter(|stored| {
                    let retention = stored
                        .job
                        .retention_days
                        .map(|days| Duration::from_secs(u64::from(days) * 86_400))
                        .or(state.0.config.default_job_ttl);
                    retention.is_some_and(|ttl| {
                        stored
                            .job
                            .finished_at
                            .and_then(|finished| (now - finished).to_std().ok())
                            .is_some_and(|age| age >= ttl)
                    })
                })
                .map(|stored| (stored.job.id, stored.owner_id.clone()))
                .collect::<Vec<_>>()
        };
        for (id, owner_id) in expired {
            state.0.jobs.write().await.remove(&id);
            state.0.event_notifiers.write().await.remove(&id);
            state.0.artifact_checksums.lock().await.remove(&id);
            let _ = fs::remove_dir_all(job_root(&state, id)).await;
            let _ = fs::remove_dir_all(workspace_dir(&state, &owner_id, id)).await;
        }
    }
}

impl AppHandle {
    pub fn begin_draining(&self) {
        self.0.0.accepting.store(false, Ordering::Release);
        self.0.0.state_changed.notify_waiters();
    }

    pub fn shutdown_timeout(&self) -> Duration {
        self.0.0.config.shutdown_timeout
    }

    pub async fn drain(&self) {
        self.begin_draining();
        let deadline = tokio::time::Instant::now() + self.shutdown_timeout();
        loop {
            let running = self
                .0
                .0
                .jobs
                .read()
                .await
                .values()
                .filter(|stored| stored.job.status == JobStatus::Running)
                .map(|stored| stored.job.id)
                .collect::<Vec<_>>();
            if running.is_empty() {
                return;
            }
            if tokio::time::Instant::now() >= deadline {
                for id in &running {
                    if let Some(stored) = self.0.0.jobs.write().await.get_mut(id) {
                        stored.job.cancel_requested = true;
                    }
                    if let Some(cancel) = self.0.0.cancellations.lock().await.remove(id) {
                        let _ = cancel.send(());
                    }
                }
                let forced_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
                loop {
                    let integrated_running = self.0.0.jobs.read().await.values().any(|stored| {
                        stored.job.status == JobStatus::Running
                            && stored.job.worker_id.as_deref() == Some("integrated")
                    });
                    if !integrated_running || tokio::time::Instant::now() >= forced_deadline {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
                let remaining = self
                    .0
                    .0
                    .jobs
                    .read()
                    .await
                    .values()
                    .filter(|stored| stored.job.status == JobStatus::Running)
                    .map(|stored| stored.job.id)
                    .collect::<Vec<_>>();
                for id in remaining {
                    let _ = update_status(&self.0, id, JobStatus::Cancelled, None, None).await;
                }
                return;
            }
            let notified = self.0.0.state_changed.notified();
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            let _ = tokio::time::timeout(remaining.min(Duration::from_secs(1)), notified).await;
        }
    }
}

fn authenticate(state: &AppState, headers: &HeaderMap) -> Result<Principal, ApiError> {
    let token = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .ok_or_else(|| {
            ApiError::new(
                StatusCode::UNAUTHORIZED,
                "unauthorized",
                "Bearer token required",
            )
        })?;
    state.0.tokens.get(token).cloned().ok_or_else(|| {
        ApiError::new(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
            "Invalid bearer token",
        )
    })
}

fn require_user(state: &AppState, headers: &HeaderMap) -> Result<Principal, ApiError> {
    let principal = authenticate(state, headers)?;
    if principal.role != "user" {
        return Err(ApiError::new(
            StatusCode::FORBIDDEN,
            "forbidden",
            "User token required",
        ));
    }
    Ok(principal)
}

fn require_worker(state: &AppState, headers: &HeaderMap) -> Result<Principal, ApiError> {
    let principal = authenticate(state, headers)?;
    if principal.role != "worker" {
        return Err(ApiError::new(
            StatusCode::FORBIDDEN,
            "forbidden",
            "Worker token required",
        ));
    }
    Ok(principal)
}

async fn require_worker_job(
    state: &AppState,
    headers: &HeaderMap,
    id: Uuid,
) -> Result<Principal, ApiError> {
    let principal = require_worker(state, headers)?;
    let worker_id = headers
        .get("x-somer-worker-id")
        .and_then(|value| value.to_str().ok())
        .unwrap_or(&principal.id);
    let jobs = state.0.jobs.read().await;
    let stored = jobs.get(&id).ok_or_else(not_found)?;
    if stored.job.worker_id.as_deref() != Some(worker_id) {
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            "lease_owner_mismatch",
            "Job is leased to another worker",
        ));
    }
    Ok(principal)
}

fn parse_tokens(value: &str) -> HashMap<String, Principal> {
    value
        .split(';')
        .filter_map(|entry| {
            let (token, spec) = entry.split_once('=')?;
            let mut parts = spec.splitn(3, ':');
            let role = parts.next()?.trim();
            let id = parts.next()?.trim();
            let display_name = parts.next().unwrap_or(id).trim();
            if token.trim().is_empty() || id.is_empty() || !matches!(role, "user" | "worker") {
                return None;
            }
            Some((
                token.trim().to_string(),
                Principal {
                    id: id.to_string(),
                    display_name: display_name.to_string(),
                    role: role.to_string(),
                },
            ))
        })
        .collect()
}

fn validate_job(state: &AppState, request: &SubmitJobRequest) -> Result<(), ApiError> {
    if !state
        .0
        .config
        .allowed_executors
        .iter()
        .any(|executor| executor == &request.executor)
    {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "unsupported_executor",
            format!("Executor '{}' is not enabled", request.executor),
        ));
    }
    if request.name.trim().is_empty() {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "invalid_job",
            "Job name is required",
        ));
    }
    if request.name.len() > 256 || request.priority < -100 || request.priority > 100 {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "invalid_job",
            "Job names are limited to 256 characters and priority must be between -100 and 100",
        ));
    }
    if request.retry_policy.max_attempts == 0
        || request.retry_policy.max_attempts > 100
        || request.retry_policy.backoff_seconds > 86_400
    {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "invalid_retry_policy",
            "Retry attempts must be 1..100 and backoff no more than 24 hours",
        ));
    }
    if request
        .retention_days
        .is_some_and(|days| days == 0 || days > 3_650)
    {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "invalid_retention",
            "Retention must be between 1 and 3650 days",
        ));
    }
    if request.depends_on.len() > 64 || request.tags.len() > 32 {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "job_metadata_too_large",
            "Jobs support at most 64 dependencies and 32 tags",
        ));
    }
    if request.tags.iter().any(|(key, value)| {
        key.is_empty() || key.len() > 64 || value.len() > 256 || key.contains(['=', ':'])
    }) {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "invalid_tags",
            "Tag keys must be 1..64 characters without '=' or ':', and values at most 256 characters",
        ));
    }
    let entrypoint = safe_relative_path(&request.entrypoint)?;
    if request.executor == "biolang"
        && entrypoint.extension().and_then(|value| value.to_str()) != Some("bl")
    {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "invalid_entrypoint",
            "Entrypoint must be a relative .bl path",
        ));
    }
    let bundled_entrypoint = request
        .source_files
        .iter()
        .any(|file| file.path == request.entrypoint);
    if request.executor == "biolang" && request.source.is_empty() && !bundled_entrypoint {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "invalid_job",
            "BioLang jobs require source or a bundled entrypoint",
        ));
    }
    if request.executor == "shell"
        && request
            .command
            .as_deref()
            .is_none_or(|command| command.trim().is_empty())
    {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "invalid_job",
            "Shell jobs require a command",
        ));
    }
    if request.executor == "shell"
        && state.0.config.execution_mode == ExecutionMode::Integrated
        && !state.0.config.allow_unsafe_integrated_shell
    {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "unsafe_integrated_executor",
            "Shell execution requires an isolated worker or explicit SOMER_ALLOW_UNSAFE_INTEGRATED_SHELL=true",
        ));
    }
    if request.source_files.len() > 256
        || request.source.len() > 10 * 1024 * 1024
        || request
            .source_files
            .iter()
            .map(|file| file.content.len())
            .sum::<usize>()
            > 10 * 1024 * 1024
    {
        return Err(ApiError::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "source_bundle_too_large",
            "Source bundles are limited to 256 files and 10 MiB",
        ));
    }
    if request
        .command
        .as_deref()
        .is_some_and(|command| command.len() > 64 * 1024)
        || request.environment.len() > 256
        || request
            .environment
            .iter()
            .map(|(key, value)| key.len() + value.len())
            .sum::<usize>()
            > 256 * 1024
    {
        return Err(ApiError::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "job_metadata_too_large",
            "Command and environment metadata exceed service limits",
        ));
    }
    let mut source_paths = HashSet::new();
    for file in &request.source_files {
        let path = safe_relative_path(&file.path)?;
        if !source_paths.insert(path) {
            return Err(ApiError::new(
                StatusCode::BAD_REQUEST,
                "duplicate_source_path",
                "Source bundle contains duplicate paths",
            ));
        }
    }
    if request.input_files.len() > MAX_INPUT_FILES
        || request
            .input_files
            .iter()
            .map(|input| input.size)
            .try_fold(0_u64, u64::checked_add)
            .is_none_or(|size| size > MAX_INPUT_BYTES)
    {
        return Err(ApiError::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "input_manifest_too_large",
            "Input manifests support at most 1024 files and 16 TiB",
        ));
    }
    let mut input_paths = HashSet::new();
    for input in &request.input_files {
        let path = safe_relative_path(&input.path)?;
        if source_paths.contains(&path) || !input_paths.insert(path) {
            return Err(ApiError::new(
                StatusCode::BAD_REQUEST,
                "duplicate_input_path",
                "Input paths must be unique and cannot overwrite source files",
            ));
        }
        if input.sha256.as_deref().is_some_and(|checksum| {
            checksum.len() != 64 || !checksum.bytes().all(|byte| byte.is_ascii_hexdigit())
        }) {
            return Err(ApiError::new(
                StatusCode::BAD_REQUEST,
                "invalid_checksum",
                "Input SHA-256 values must contain 64 hexadecimal characters",
            ));
        }
    }
    if request
        .environment
        .keys()
        .any(|key| key.is_empty() || key.contains('=') || key.contains('\0'))
    {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "invalid_environment",
            "Environment variable names must be non-empty and cannot contain '='",
        ));
    }
    if !profiles()
        .iter()
        .any(|profile| profile.id == request.resources.profile)
    {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "invalid_profile",
            "Unknown resource profile",
        ));
    }
    Ok(())
}

async fn validate_dependencies(
    state: &AppState,
    owner_id: &str,
    dependencies: &[Uuid],
) -> Result<(), ApiError> {
    let mut unique = HashSet::new();
    let jobs = state.0.jobs.read().await;
    for id in dependencies {
        if !unique.insert(*id) {
            return Err(ApiError::new(
                StatusCode::BAD_REQUEST,
                "duplicate_dependency",
                "Dependencies must be unique",
            ));
        }
        let dependency = jobs.get(id).ok_or_else(|| {
            ApiError::new(
                StatusCode::BAD_REQUEST,
                "invalid_dependency",
                format!("Dependency {id} does not exist"),
            )
        })?;
        if dependency.owner_id != owner_id {
            return Err(ApiError::new(
                StatusCode::BAD_REQUEST,
                "invalid_dependency",
                format!("Dependency {id} is not owned by this user"),
            ));
        }
    }
    Ok(())
}

fn owned_job<'a>(
    jobs: &'a HashMap<Uuid, StoredJob>,
    id: Uuid,
    owner_id: &str,
) -> Result<&'a StoredJob, ApiError> {
    let stored = jobs.get(&id).ok_or_else(not_found)?;
    if stored.owner_id != owner_id {
        return Err(not_found());
    }
    Ok(stored)
}

fn not_found() -> ApiError {
    ApiError::new(StatusCode::NOT_FOUND, "not_found", "Job not found")
}

fn artifacts_dir(state: &AppState, id: Uuid) -> PathBuf {
    job_root(state, id).join("artifacts")
}

fn job_root(state: &AppState, id: Uuid) -> PathBuf {
    state.0.config.data_dir.join("jobs").join(id.to_string())
}

fn inputs_dir(state: &AppState, id: Uuid) -> PathBuf {
    job_root(state, id).join("inputs")
}

fn workspace_dir(state: &AppState, owner_id: &str, id: Uuid) -> PathBuf {
    let owner = Uuid::new_v5(&Uuid::NAMESPACE_OID, owner_id.as_bytes());
    state
        .0
        .config
        .data_dir
        .join("workspaces")
        .join(owner.to_string())
        .join(id.to_string())
}

fn profiles() -> Vec<ResourceProfile> {
    vec![
        ResourceProfile {
            id: "standard".to_string(),
            name: "Standard".to_string(),
            description: "Routine scripts and small datasets".to_string(),
            cpu: 2,
            memory_gb: 4,
            gpu: 0,
        },
        ResourceProfile {
            id: "high-memory".to_string(),
            name: "High Memory".to_string(),
            description: "Large genomes, assemblies, and matrix workloads".to_string(),
            cpu: 8,
            memory_gb: 64,
            gpu: 0,
        },
        ResourceProfile {
            id: "gpu".to_string(),
            name: "GPU".to_string(),
            description: "Accelerated models and supported GPU workloads".to_string(),
            cpu: 8,
            memory_gb: 32,
            gpu: 1,
        },
    ]
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use axum::{
        body::{Body, to_bytes},
        http::{HeaderValue, Request, StatusCode, header},
    };
    use serde_json::{Value, json};
    use tempfile::TempDir;
    use tower::ServiceExt;

    use super::{
        AppConfig, ExecutionMode, MAX_OUTPUT_BYTES, append_bounded, build_app, list_artifact_files,
    };

    async fn app() -> (axum::Router, TempDir) {
        let data = TempDir::new().expect("temporary data directory");
        let app = build_app(AppConfig {
            data_dir: data.path().to_path_buf(),
            biolang_bin: "bl".into(),
            tokens: "alice=user:alice:Alice;bob=user:bob:Bob;worker=worker:worker:Worker"
                .to_string(),
            execution_mode: ExecutionMode::Worker,
            allowed_executors: vec!["biolang".to_string(), "shell".to_string()],
            max_concurrent_jobs: 2,
            default_job_ttl: Some(Duration::from_secs(30 * 86_400)),
            cleanup_interval: Duration::from_secs(3_600),
            shutdown_timeout: Duration::from_secs(5),
            allow_unsafe_integrated_shell: false,
            cors_origins: Vec::new(),
        })
        .await
        .expect("app");
        (app, data)
    }

    async fn integrated_app() -> (axum::Router, TempDir) {
        let data = TempDir::new().expect("temporary data directory");
        let app = build_app(AppConfig {
            data_dir: data.path().to_path_buf(),
            biolang_bin: "bl".into(),
            tokens: "alice=user:alice:Alice".to_string(),
            execution_mode: ExecutionMode::Integrated,
            allowed_executors: vec!["biolang".to_string(), "shell".to_string()],
            max_concurrent_jobs: 1,
            default_job_ttl: Some(Duration::from_secs(30 * 86_400)),
            cleanup_interval: Duration::from_secs(3_600),
            shutdown_timeout: Duration::from_secs(5),
            allow_unsafe_integrated_shell: true,
            cors_origins: Vec::new(),
        })
        .await
        .expect("app");
        (app, data)
    }

    fn request(
        method: &str,
        path: &str,
        token: Option<&str>,
        body: Option<Value>,
    ) -> Request<Body> {
        let mut builder = Request::builder().method(method).uri(path);
        if let Some(token) = token {
            builder = builder.header(header::AUTHORIZATION, format!("Bearer {token}"));
        }
        if body.is_some() {
            builder = builder.header(header::CONTENT_TYPE, "application/json");
        }
        builder
            .body(Body::from(
                body.map_or_else(String::new, |value| value.to_string()),
            ))
            .expect("request")
    }

    async fn json_body(response: axum::response::Response) -> Value {
        let bytes = to_bytes(response.into_body(), 1024 * 1024)
            .await
            .expect("body");
        serde_json::from_slice(&bytes).expect("json")
    }

    fn worker(mut request: Request<Body>, id: &str) -> Request<Body> {
        request.headers_mut().insert(
            "x-somer-worker-id",
            HeaderValue::from_str(id).expect("worker header"),
        );
        request
    }

    fn upload_request(path: &str, body: &'static str, range: &str) -> Request<Body> {
        Request::builder()
            .method("PUT")
            .uri(path)
            .header(header::AUTHORIZATION, "Bearer alice")
            .header(header::CONTENT_RANGE, range)
            .body(Body::from(body))
            .expect("upload request")
    }

    #[tokio::test]
    async fn service_info_is_public_but_jobs_require_authentication() {
        let (app, _data) = app().await;
        let health = app
            .clone()
            .oneshot(request("GET", "/healthz", None, None))
            .await
            .expect("health");
        assert_eq!(health.status(), StatusCode::OK);
        let health = json_body(health).await;
        assert_eq!(health["status"], "ok");
        assert_eq!(health["executionMode"], "worker");
        assert_eq!(health["queueDepth"], 0);

        let response = app
            .clone()
            .oneshot(request("GET", "/v1/service-info", None, None))
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::OK);

        let response = app
            .oneshot(request("GET", "/v1/jobs", None, None))
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn jobs_are_scoped_to_the_authenticated_user() {
        let (app, _data) = app().await;
        let response = app
            .clone()
            .oneshot(request(
                "POST",
                "/v1/jobs",
                Some("alice"),
                Some(json!({
                    "name": "analysis.bl",
                    "entrypoint": "analysis.bl",
                    "source": "println(\"private\")",
                    "resources": { "profile": "standard" }
                })),
            ))
            .await
            .expect("submit");
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        let id = json_body(response).await["id"]
            .as_str()
            .expect("job id")
            .to_string();

        let alice = app
            .clone()
            .oneshot(request(
                "GET",
                &format!("/v1/jobs/{id}"),
                Some("alice"),
                None,
            ))
            .await
            .expect("alice job");
        assert_eq!(alice.status(), StatusCode::OK);

        let bob = app
            .clone()
            .oneshot(request("GET", &format!("/v1/jobs/{id}"), Some("bob"), None))
            .await
            .expect("bob job");
        assert_eq!(bob.status(), StatusCode::NOT_FOUND);

        let bob_list = app
            .oneshot(request("GET", "/v1/jobs", Some("bob"), None))
            .await
            .expect("bob list");
        assert_eq!(
            json_body(bob_list).await["jobs"].as_array().unwrap().len(),
            0
        );
    }

    #[tokio::test]
    async fn worker_can_lease_and_complete_a_job() {
        let (app, _data) = app().await;
        let submitted = app
            .clone()
            .oneshot(request(
                "POST",
                "/v1/jobs",
                Some("alice"),
                Some(json!({
                    "name": "leased.bl",
                    "entrypoint": "leased.bl",
                    "source": "println(\"leased\")"
                })),
            ))
            .await
            .expect("submit");
        let id = json_body(submitted).await["id"]
            .as_str()
            .expect("job id")
            .to_string();

        let leased = app
            .clone()
            .oneshot(request(
                "POST",
                "/v1/worker/jobs:lease",
                Some("worker"),
                None,
            ))
            .await
            .expect("lease");
        assert_eq!(leased.status(), StatusCode::OK);
        assert_eq!(json_body(leased).await["job"]["job"]["id"], id);

        let event = app
            .clone()
            .oneshot(request(
                "POST",
                &format!("/v1/worker/jobs/{id}/events"),
                Some("worker"),
                Some(json!({ "kind": "output", "stream": "stdout", "data": "leased\n" })),
            ))
            .await
            .expect("event");
        assert_eq!(event.status(), StatusCode::NO_CONTENT);

        let finished = app
            .clone()
            .oneshot(request(
                "POST",
                &format!("/v1/worker/jobs/{id}/finish"),
                Some("worker"),
                Some(json!({ "status": "succeeded", "exitCode": 0 })),
            ))
            .await
            .expect("finish");
        assert_eq!(finished.status(), StatusCode::OK);

        let job = app
            .oneshot(request(
                "GET",
                &format!("/v1/jobs/{id}"),
                Some("alice"),
                None,
            ))
            .await
            .expect("job");
        let job = json_body(job).await;
        assert_eq!(job["status"], "succeeded");
        assert_eq!(job["stdout"], "leased\n");
    }

    #[tokio::test]
    async fn worker_results_and_artifacts_are_available_to_clients() {
        let (app, _data) = app().await;
        let submitted = app
            .clone()
            .oneshot(request(
                "POST",
                "/v1/jobs",
                Some("alice"),
                Some(json!({
                    "name": "rich.bl",
                    "entrypoint": "rich.bl",
                    "source": "table({gene: [\"TP53\"], count: [4]})"
                })),
            ))
            .await
            .expect("submit");
        let id = json_body(submitted).await["id"].as_str().unwrap().to_string();
        let lease = app
            .clone()
            .oneshot(request("POST", "/v1/worker/jobs:lease", Some("worker"), None))
            .await
            .expect("lease");
        assert_eq!(lease.status(), StatusCode::OK);

        let result = app
            .clone()
            .oneshot(request(
                "POST",
                &format!("/v1/worker/jobs/{id}/events"),
                Some("worker"),
                Some(json!({
                    "kind": "result",
                    "data": "{\"kind\":\"table\",\"columns\":[\"gene\",\"count\"],\"rows\":[[{\"kind\":\"string\",\"value\":\"TP53\"},{\"kind\":\"integer\",\"value\":4}]]}"
                })),
            ))
            .await
            .expect("result");
        assert_eq!(result.status(), StatusCode::NO_CONTENT);

        let paged_result = app
            .clone()
            .oneshot(request(
                "POST",
                &format!("/v1/worker/jobs/{id}/events"),
                Some("worker"),
                Some(json!({
                    "kind": "result",
                    "data": "{\"kind\":\"table\",\"columns\":[\"gene\",\"count\"],\"rows\":[[{\"kind\":\"string\",\"value\":\"preview\"},{\"kind\":\"integer\",\"value\":0}]],\"totalRows\":3,\"truncated\":true,\"dataRef\":\"results/full.jsonl\",\"encoding\":\"jsonl\"}"
                })),
            ))
            .await
            .expect("paged result");
        assert_eq!(paged_result.status(), StatusCode::NO_CONTENT);

        let artifact = Request::builder()
            .method("PUT")
            .uri(format!("/v1/worker/jobs/{id}/artifacts/plots/qc.svg"))
            .header(header::AUTHORIZATION, "Bearer worker")
            .body(Body::from("<svg></svg>"))
            .expect("artifact request");
        let artifact = app.clone().oneshot(artifact).await.expect("artifact upload");
        assert_eq!(artifact.status(), StatusCode::CREATED);
        let result_data = Request::builder()
            .method("PUT")
            .uri(format!("/v1/worker/jobs/{id}/artifacts/results/full.jsonl"))
            .header(header::AUTHORIZATION, "Bearer worker")
            .body(Body::from(
                "[{\"kind\":\"string\",\"value\":\"BRCA1\"},{\"kind\":\"integer\",\"value\":8}]\n\
                 [{\"kind\":\"string\",\"value\":\"TP53\"},{\"kind\":\"integer\",\"value\":4}]\n\
                 [{\"kind\":\"string\",\"value\":\"EGFR\"},{\"kind\":\"integer\",\"value\":12}]\n",
            ))
            .expect("result data request");
        let result_data = app.clone().oneshot(result_data).await.expect("result data upload");
        assert_eq!(result_data.status(), StatusCode::CREATED);

        let job = app
            .clone()
            .oneshot(request("GET", &format!("/v1/jobs/{id}"), Some("alice"), None))
            .await
            .expect("job");
        let job = json_body(job).await;
        assert_eq!(job["results"][0]["kind"], "table");
        assert_eq!(job["results"][0]["id"], "result-1");
        assert_eq!(job["results"][0]["name"], "table 1");
        assert_eq!(job["results"][0]["rows"][0][1]["value"], 4);

        let page = app
            .clone()
            .oneshot(request(
                "GET",
                &format!("/v1/jobs/{id}/results/0?offset=0&limit=10&search=TP53"),
                Some("alice"),
                None,
            ))
            .await
            .expect("result page");
        let page = json_body(page).await;
        assert_eq!(page["name"], "table 1");
        assert_eq!(page["filteredRows"], 1);
        assert_eq!(page["rows"][0][1]["value"], 4);

        let full_page = app
            .clone()
            .oneshot(request(
                "GET",
                &format!("/v1/jobs/{id}/results/1?offset=0&limit=1&search=EGFR"),
                Some("alice"),
                None,
            ))
            .await
            .expect("full result page");
        let full_page = json_body(full_page).await;
        assert_eq!(full_page["totalRows"], 3);
        assert_eq!(full_page["filteredRows"], 1);
        assert_eq!(full_page["rows"][0][0]["value"], "EGFR");

        let range = Request::builder()
            .method("GET")
            .uri(format!("/v1/jobs/{id}/artifacts/plots/qc.svg"))
            .header(header::AUTHORIZATION, "Bearer alice")
            .header(header::RANGE, "bytes=0-3")
            .body(Body::empty())
            .expect("range request");
        let range = app.clone().oneshot(range).await.expect("range download");
        assert_eq!(range.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(range.headers()[header::CONTENT_RANGE], "bytes 0-3/11");
        assert_eq!(to_bytes(range.into_body(), 1024).await.unwrap(), "<svg");

        let artifacts = app
            .oneshot(request(
                "GET",
                &format!("/v1/jobs/{id}/artifacts"),
                Some("alice"),
                None,
            ))
            .await
            .expect("artifacts");
        let artifacts = json_body(artifacts).await;
        assert_eq!(artifacts["artifacts"][0]["name"], "plots/qc.svg");
        assert_eq!(artifacts["artifacts"][0]["mediaType"], "image/svg+xml");
        assert!(artifacts["artifacts"][0]["sha256"].as_str().is_some());
    }

    #[tokio::test]
    async fn leases_only_jobs_supported_by_the_registered_worker() {
        let (app, _data) = app().await;
        let shell = app
            .clone()
            .oneshot(request(
                "POST",
                "/v1/jobs",
                Some("alice"),
                Some(json!({
                    "executor": "shell",
                    "name": "shell task",
                    "entrypoint": "task.sh",
                    "command": "echo shell"
                })),
            ))
            .await
            .expect("shell submit");
        assert_eq!(shell.status(), StatusCode::ACCEPTED);
        let shell_id = json_body(shell).await["id"].as_str().unwrap().to_string();

        let biolang = app
            .clone()
            .oneshot(request(
                "POST",
                "/v1/jobs",
                Some("alice"),
                Some(json!({
                    "name": "analysis.bl",
                    "entrypoint": "analysis.bl",
                    "source": "println(\"bio\")"
                })),
            ))
            .await
            .expect("biolang submit");
        let biolang_id = json_body(biolang).await["id"].as_str().unwrap().to_string();

        let default_lease = app
            .clone()
            .oneshot(request(
                "POST",
                "/v1/worker/jobs:lease",
                Some("worker"),
                None,
            ))
            .await
            .expect("default lease");
        assert_eq!(
            json_body(default_lease).await["job"]["job"]["id"],
            biolang_id
        );

        let registration = app
            .clone()
            .oneshot(request(
                "POST",
                "/v1/worker/register",
                Some("worker"),
                Some(json!({
                    "workerId": "shell-worker",
                    "capabilities": {
                        "executors": ["shell"],
                        "tools": []
                    }
                })),
            ))
            .await
            .expect("register");
        assert_eq!(registration.status(), StatusCode::NO_CONTENT);
        let shell_lease = app
            .oneshot(worker(
                request("POST", "/v1/worker/jobs:lease", Some("worker"), None),
                "shell-worker",
            ))
            .await
            .expect("shell lease");
        assert_eq!(json_body(shell_lease).await["job"]["job"]["id"], shell_id);
    }

    #[tokio::test]
    async fn cancelling_an_already_finished_job_preserves_success() {
        let (app, _data) = app().await;
        let submitted = app
            .clone()
            .oneshot(request(
                "POST",
                "/v1/jobs",
                Some("alice"),
                Some(json!({
                    "name": "done.bl",
                    "entrypoint": "done.bl",
                    "source": "println(\"done\")"
                })),
            ))
            .await
            .expect("submit");
        let id = json_body(submitted).await["id"]
            .as_str()
            .unwrap()
            .to_string();
        app.clone()
            .oneshot(request(
                "POST",
                "/v1/worker/jobs:lease",
                Some("worker"),
                None,
            ))
            .await
            .expect("lease");
        app.clone()
            .oneshot(request(
                "POST",
                &format!("/v1/worker/jobs/{id}/finish"),
                Some("worker"),
                Some(json!({ "status": "succeeded", "exitCode": 0 })),
            ))
            .await
            .expect("finish");
        let cancelled = app
            .oneshot(request(
                "POST",
                &format!("/v1/jobs/{id}/cancel"),
                Some("alice"),
                None,
            ))
            .await
            .expect("cancel");
        assert_eq!(json_body(cancelled).await["status"], "succeeded");
    }

    #[tokio::test]
    async fn nested_artifacts_are_listed_with_relative_paths() {
        let data = TempDir::new().expect("artifact directory");
        tokio::fs::create_dir_all(data.path().join("reports/plots"))
            .await
            .expect("nested directory");
        tokio::fs::write(data.path().join("reports/plots/qc.svg"), "svg")
            .await
            .expect("artifact");
        let id = uuid::Uuid::new_v4();
        let (artifacts, _) = list_artifact_files(data.path(), id, &Default::default())
            .await
            .expect("artifact list");
        assert_eq!(artifacts.len(), 1);
        assert_eq!(artifacts[0].name, "reports/plots/qc.svg");
        assert!(artifacts[0].download_url.ends_with("/reports/plots/qc.svg"));
    }

    #[test]
    fn retained_output_is_bounded_and_reports_truncation() {
        let mut output = String::new();
        let mut truncated = false;
        let offset = append_bounded(
            &mut output,
            &"x".repeat(MAX_OUTPUT_BYTES + 1_024),
            &mut truncated,
        );
        assert_eq!(output.len(), MAX_OUTPUT_BYTES);
        assert_eq!(offset, 1_024);
        assert!(truncated);
    }

    /// A stand-in for `bl` that succeeds only if the script it is given
    /// exists from the folder it runs in, as the real one needs.
    fn stand_in_bl(dir: &std::path::Path) -> std::path::PathBuf {
        #[cfg(windows)]
        {
            let path = dir.join("bl.cmd");
            std::fs::write(
                &path,
                "@if exist \"%~2\" (echo found) else (echo missing %2 & exit /b 1)\r\n",
            )
            .expect("stand-in bl");
            path
        }
        #[cfg(not(windows))]
        {
            use std::os::unix::fs::PermissionsExt;
            let path = dir.join("bl");
            std::fs::write(
                &path,
                "#!/bin/sh\nif [ -f \"$2\" ]; then echo found; else echo \"missing $2\"; exit 1; fi\n",
            )
            .expect("stand-in bl");
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755))
                .expect("make it runnable");
            path
        }
    }

    #[tokio::test]
    async fn a_relative_data_folder_still_gives_bl_a_script_it_can_find() {
        // SOMER_DATA_DIR defaults to the relative "data", and bl runs inside
        // the job's folder, so the script has to be named from there.
        let tools = TempDir::new().expect("tools directory");
        // Tests run in this crate's folder; the workspace's target folder is
        // two up and already ignored.
        let relative = std::path::PathBuf::from("../../target")
            .join(format!("relative-data-{}", uuid::Uuid::new_v4()));
        let app = build_app(AppConfig {
            data_dir: relative.clone(),
            biolang_bin: stand_in_bl(tools.path()),
            tokens: "alice=user:alice:Alice".to_string(),
            execution_mode: ExecutionMode::Integrated,
            allowed_executors: vec!["biolang".to_string()],
            max_concurrent_jobs: 1,
            default_job_ttl: Some(Duration::from_secs(30 * 86_400)),
            cleanup_interval: Duration::from_secs(3_600),
            shutdown_timeout: Duration::from_secs(5),
            allow_unsafe_integrated_shell: false,
            cors_origins: Vec::new(),
        })
        .await
        .expect("app");
        let submitted = app
            .clone()
            .oneshot(request(
                "POST",
                "/v1/jobs",
                Some("alice"),
                Some(json!({
                    "name": "main.bl",
                    "entrypoint": "main.bl",
                    "source": "println(1)"
                })),
            ))
            .await
            .expect("submit");
        assert_eq!(submitted.status(), StatusCode::ACCEPTED);
        let id = json_body(submitted).await["id"]
            .as_str()
            .unwrap()
            .to_string();
        let finished = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let response = app
                    .clone()
                    .oneshot(request(
                        "GET",
                        &format!("/v1/jobs/{id}"),
                        Some("alice"),
                        None,
                    ))
                    .await
                    .expect("job");
                let job = json_body(response).await;
                if job["status"] != "queued" && job["status"] != "running" {
                    break job;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the job did not finish");
        let _ = std::fs::remove_dir_all(&relative);
        assert_eq!(finished["status"], "succeeded", "{finished}");
    }

    #[tokio::test]
    async fn integrated_shell_streams_output_and_collects_nested_artifacts() {
        let (app, _data) = integrated_app().await;
        #[cfg(windows)]
        let command =
            "echo first & ping -n 3 127.0.0.1 >nul & mkdir reports & echo plot>reports\\qc.txt";
        #[cfg(not(windows))]
        let command = "printf 'first\\n'; sleep 2; mkdir -p reports; printf plot > reports/qc.txt";
        let submitted = app
            .clone()
            .oneshot(request(
                "POST",
                "/v1/jobs",
                Some("alice"),
                Some(json!({
                    "executor": "shell",
                    "name": "shell integration",
                    "entrypoint": "task.sh",
                    "command": command
                })),
            ))
            .await
            .expect("submit");
        assert_eq!(submitted.status(), StatusCode::ACCEPTED);
        let id = json_body(submitted).await["id"]
            .as_str()
            .unwrap()
            .to_string();

        let running = tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let response = app
                    .clone()
                    .oneshot(request(
                        "GET",
                        &format!("/v1/jobs/{id}"),
                        Some("alice"),
                        None,
                    ))
                    .await
                    .expect("running job");
                let job = json_body(response).await;
                if job["stdout"].as_str().unwrap().contains("first") {
                    break job;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("streaming output timeout");
        assert_eq!(running["status"], "running");

        let finished = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let response = app
                    .clone()
                    .oneshot(request(
                        "GET",
                        &format!("/v1/jobs/{id}"),
                        Some("alice"),
                        None,
                    ))
                    .await
                    .expect("job");
                let job = json_body(response).await;
                if job["status"] == "succeeded" {
                    break job;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("job timeout");
        assert_eq!(finished["exitCode"], 0);

        let artifacts = app
            .oneshot(request(
                "GET",
                &format!("/v1/jobs/{id}/artifacts"),
                Some("alice"),
                None,
            ))
            .await
            .expect("artifacts");
        assert_eq!(
            json_body(artifacts).await["artifacts"][0]["name"],
            "reports/qc.txt"
        );
    }

    #[tokio::test]
    async fn staged_inputs_support_resumable_upload_and_block_leasing_until_finalized() {
        let (app, _data) = app().await;
        let submitted = app
            .clone()
            .oneshot(request(
                "POST",
                "/v1/jobs",
                Some("alice"),
                Some(json!({
                    "name": "input.bl",
                    "entrypoint": "input.bl",
                    "source": "println(\"input\")",
                    "inputFiles": [{ "path": "data/sample.fa", "size": 5 }]
                })),
            ))
            .await
            .expect("submit");
        let submitted = json_body(submitted).await;
        assert_eq!(submitted["status"], "staging");
        let id = submitted["id"].as_str().unwrap();

        let empty_lease = app
            .clone()
            .oneshot(request(
                "POST",
                "/v1/worker/jobs:lease",
                Some("worker"),
                None,
            ))
            .await
            .expect("empty lease");
        assert_eq!(empty_lease.status(), StatusCode::NO_CONTENT);

        let first = app
            .clone()
            .oneshot(upload_request(
                &format!("/v1/jobs/{id}/inputs/data/sample.fa"),
                "AC",
                "bytes 0-1/5",
            ))
            .await
            .expect("first chunk");
        assert_eq!(json_body(first).await["received"], 2);
        let second = app
            .clone()
            .oneshot(upload_request(
                &format!("/v1/jobs/{id}/inputs/data/sample.fa"),
                "GT\n",
                "bytes 2-4/5",
            ))
            .await
            .expect("second chunk");
        assert_eq!(json_body(second).await["complete"], true);

        let finalized = app
            .clone()
            .oneshot(request(
                "POST",
                &format!("/v1/jobs/{id}/inputs:complete"),
                Some("alice"),
                None,
            ))
            .await
            .expect("finalize");
        assert_eq!(json_body(finalized).await["status"], "queued");
        let lease = app
            .oneshot(request(
                "POST",
                "/v1/worker/jobs:lease",
                Some("worker"),
                None,
            ))
            .await
            .expect("lease");
        assert_eq!(
            json_body(lease).await["job"]["inputFiles"][0]["path"],
            "data/sample.fa"
        );
    }

    #[tokio::test]
    async fn dependencies_priority_tags_and_tenant_capabilities_control_scheduling() {
        let (app, _data) = app().await;
        let prerequisite = app
            .clone()
            .oneshot(request(
                "POST",
                "/v1/jobs",
                Some("alice"),
                Some(json!({
                    "name": "prerequisite",
                    "entrypoint": "first.bl",
                    "source": "println(1)",
                    "priority": -10,
                    "tags": { "project": "genome" }
                })),
            ))
            .await
            .expect("prerequisite");
        let prerequisite_id = json_body(prerequisite).await["id"]
            .as_str()
            .unwrap()
            .to_string();
        app.clone()
            .oneshot(request(
                "POST",
                "/v1/jobs",
                Some("alice"),
                Some(json!({
                    "name": "dependent",
                    "entrypoint": "second.bl",
                    "source": "println(2)",
                    "priority": 100,
                    "dependsOn": [prerequisite_id]
                })),
            ))
            .await
            .expect("dependent");
        app.clone()
            .oneshot(request(
                "POST",
                "/v1/jobs",
                Some("bob"),
                Some(json!({
                    "name": "bob",
                    "entrypoint": "bob.bl",
                    "source": "println(3)",
                    "priority": 50
                })),
            ))
            .await
            .expect("bob");
        app.clone()
            .oneshot(request(
                "POST",
                "/v1/worker/register",
                Some("worker"),
                Some(json!({
                    "workerId": "alice-worker",
                    "capabilities": {
                        "executors": ["biolang"],
                        "tools": [],
                        "ownerIds": ["alice"]
                    }
                })),
            ))
            .await
            .expect("register");
        let lease = app
            .clone()
            .oneshot(worker(
                request("POST", "/v1/worker/jobs:lease", Some("worker"), None),
                "alice-worker",
            ))
            .await
            .expect("lease");
        assert_eq!(json_body(lease).await["job"]["job"]["id"], prerequisite_id);
        let filtered = app
            .oneshot(request(
                "GET",
                "/v1/jobs?tag=project%3Dgenome&limit=1",
                Some("alice"),
                None,
            ))
            .await
            .expect("filtered jobs");
        assert_eq!(
            json_body(filtered).await["jobs"].as_array().unwrap().len(),
            1
        );
    }

    #[tokio::test]
    async fn worker_cancellation_is_durable_and_overrides_a_late_success() {
        let (app, _data) = app().await;
        let submitted = app
            .clone()
            .oneshot(request(
                "POST",
                "/v1/jobs",
                Some("alice"),
                Some(json!({
                    "name": "cancel.bl",
                    "entrypoint": "cancel.bl",
                    "source": "println(1)"
                })),
            ))
            .await
            .expect("submit");
        let id = json_body(submitted).await["id"]
            .as_str()
            .unwrap()
            .to_string();
        app.clone()
            .oneshot(request(
                "POST",
                "/v1/worker/jobs:lease",
                Some("worker"),
                None,
            ))
            .await
            .expect("lease");
        let cancelled = app
            .clone()
            .oneshot(request(
                "POST",
                &format!("/v1/jobs/{id}/cancel"),
                Some("alice"),
                None,
            ))
            .await
            .expect("cancel");
        let cancelled = json_body(cancelled).await;
        assert_eq!(cancelled["status"], "running");
        assert_eq!(cancelled["cancelRequested"], true);
        let heartbeat = app
            .clone()
            .oneshot(request(
                "POST",
                &format!("/v1/worker/jobs/{id}/heartbeat"),
                Some("worker"),
                Some(json!({ "workerId": "worker" })),
            ))
            .await
            .expect("heartbeat");
        assert_eq!(json_body(heartbeat).await["cancelRequested"], true);
        let finished = app
            .oneshot(request(
                "POST",
                &format!("/v1/worker/jobs/{id}/finish"),
                Some("worker"),
                Some(json!({ "status": "succeeded", "exitCode": 0 })),
            ))
            .await
            .expect("finish");
        assert_eq!(json_body(finished).await["status"], "cancelled");
    }

    #[tokio::test]
    async fn failed_attempt_creates_a_linked_retry_without_erasing_history() {
        let (app, _data) = app().await;
        let submitted = app
            .clone()
            .oneshot(request(
                "POST",
                "/v1/jobs",
                Some("alice"),
                Some(json!({
                    "name": "retry.bl",
                    "entrypoint": "retry.bl",
                    "source": "println(1)",
                    "retryPolicy": { "maxAttempts": 2, "backoffSeconds": 0 }
                })),
            ))
            .await
            .expect("submit");
        let id = json_body(submitted).await["id"]
            .as_str()
            .unwrap()
            .to_string();
        app.clone()
            .oneshot(request(
                "POST",
                "/v1/worker/jobs:lease",
                Some("worker"),
                None,
            ))
            .await
            .expect("lease");
        app.clone()
            .oneshot(request(
                "POST",
                &format!("/v1/worker/jobs/{id}/finish"),
                Some("worker"),
                Some(json!({ "status": "failed", "exitCode": 1 })),
            ))
            .await
            .expect("finish");
        let jobs = app
            .oneshot(request("GET", "/v1/jobs", Some("alice"), None))
            .await
            .expect("jobs");
        let jobs = json_body(jobs).await;
        let jobs = jobs["jobs"].as_array().unwrap();
        assert_eq!(jobs.len(), 2);
        let retry = jobs.iter().find(|job| job["attempt"] == 2).unwrap();
        assert_eq!(retry["retryOf"], id);
        assert_eq!(retry["status"], "queued");
    }

    /// Submits a job for alice, leases it to the worker, and uploads one
    /// artifact at `path` (URL-encoded): the job's id.
    async fn job_with_artifact(app: &axum::Router, path: &str, body: &'static str) -> String {
        let submitted = app
            .clone()
            .oneshot(request(
                "POST",
                "/v1/jobs",
                Some("alice"),
                Some(json!({ "name": "a.bl", "entrypoint": "a.bl", "source": "1" })),
            ))
            .await
            .expect("submit");
        let id = json_body(submitted).await["id"]
            .as_str()
            .unwrap()
            .to_string();
        let lease = app
            .clone()
            .oneshot(request(
                "POST",
                "/v1/worker/jobs:lease",
                Some("worker"),
                None,
            ))
            .await
            .expect("lease");
        assert_eq!(lease.status(), StatusCode::OK);
        let upload = Request::builder()
            .method("PUT")
            .uri(format!("/v1/worker/jobs/{id}/artifacts/{path}"))
            .header(header::AUTHORIZATION, "Bearer worker")
            .body(Body::from(body))
            .expect("upload request");
        let upload = app.clone().oneshot(upload).await.expect("upload");
        assert_eq!(upload.status(), StatusCode::CREATED);
        id
    }

    fn download(id: &str, path: &str, range: Option<&str>) -> Request<Body> {
        let mut builder = Request::builder()
            .method("GET")
            .uri(format!("/v1/jobs/{id}/artifacts/{path}"))
            .header(header::AUTHORIZATION, "Bearer alice");
        if let Some(range) = range {
            builder = builder.header(header::RANGE, range);
        }
        builder.body(Body::empty()).expect("download request")
    }

    #[tokio::test]
    async fn an_inline_table_sorts_numbers_as_numbers() {
        let (app, _data) = app().await;
        let id = job_with_artifact(&app, "unused.txt", "").await;
        let table = json!({
            "kind": "table",
            "columns": ["gene", "count"],
            "rows": [
                [{ "kind": "string", "value": "TP53" }, { "kind": "integer", "value": 4 }],
                [{ "kind": "string", "value": "EGFR" }, { "kind": "integer", "value": 12 }],
                [{ "kind": "string", "value": "KRAS" }, { "kind": "integer", "value": 100 }],
            ]
        });
        let sent = app
            .clone()
            .oneshot(request(
                "POST",
                &format!("/v1/worker/jobs/{id}/events"),
                Some("worker"),
                Some(json!({ "kind": "result", "data": table.to_string() })),
            ))
            .await
            .expect("result");
        assert_eq!(sent.status(), StatusCode::NO_CONTENT);
        for (descending, expected) in [
            (false, ["TP53", "EGFR", "KRAS"]),
            (true, ["KRAS", "EGFR", "TP53"]),
        ] {
            let page = app
                .clone()
                .oneshot(request(
                    "GET",
                    &format!("/v1/jobs/{id}/results/0?sortColumn=1&descending={descending}"),
                    Some("alice"),
                    None,
                ))
                .await
                .expect("page");
            let page = json_body(page).await;
            let genes: Vec<&str> = page["rows"]
                .as_array()
                .unwrap()
                .iter()
                .map(|row| row[0]["value"].as_str().unwrap())
                .collect();
            assert_eq!(genes, expected, "descending={descending}");
        }
    }

    #[tokio::test]
    async fn an_artifact_with_any_name_downloads_under_that_name() {
        let (app, _data) = app().await;
        let id = job_with_artifact(&app, "r%C3%A9sultat%20final.csv", "a,b\n").await;
        let response = app
            .clone()
            .oneshot(download(&id, "r%C3%A9sultat%20final.csv", None))
            .await
            .expect("download");
        assert_eq!(response.status(), StatusCode::OK);
        // An ASCII stand-in for old clients, and the real name (RFC 6266).
        assert_eq!(
            response.headers()[header::CONTENT_DISPOSITION],
            "attachment; filename=\"r_sultat final.csv\"; filename*=UTF-8''r%C3%A9sultat%20final.csv"
        );
        assert_eq!(to_bytes(response.into_body(), 1024).await.unwrap(), "a,b\n");
    }

    #[tokio::test]
    async fn ranges_past_the_end_are_refused_and_suffix_ranges_are_served() {
        let (app, _data) = app().await;
        let id = job_with_artifact(&app, "qc.svg", "<svg></svg>").await;

        let past = app
            .clone()
            .oneshot(download(&id, "qc.svg", Some("bytes=50-")))
            .await
            .expect("past the end");
        assert_eq!(past.status(), StatusCode::RANGE_NOT_SATISFIABLE);
        assert_eq!(past.headers()[header::CONTENT_RANGE], "bytes */11");

        let last = app
            .clone()
            .oneshot(download(&id, "qc.svg", Some("bytes=-3")))
            .await
            .expect("suffix");
        assert_eq!(last.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(last.headers()[header::CONTENT_RANGE], "bytes 8-10/11");
        assert_eq!(to_bytes(last.into_body(), 1024).await.unwrap(), "vg>");

        // A Range header that does not parse is ignored, as RFC 9110 says.
        let junk = app
            .oneshot(download(&id, "qc.svg", Some("bytes=abc")))
            .await
            .expect("junk");
        assert_eq!(junk.status(), StatusCode::OK);
        assert_eq!(
            to_bytes(junk.into_body(), 1024).await.unwrap(),
            "<svg></svg>"
        );
    }

    fn preflight(origin: &str) -> Request<Body> {
        Request::builder()
            .method("OPTIONS")
            .uri("/v1/jobs")
            .header(header::ORIGIN, origin)
            .header(header::ACCESS_CONTROL_REQUEST_METHOD, "POST")
            .header(
                header::ACCESS_CONTROL_REQUEST_HEADERS,
                "authorization,content-type",
            )
            // Chromium, for an HTTPS page calling a server on this machine.
            .header("access-control-request-private-network", "true")
            .body(Body::empty())
            .expect("preflight")
    }

    /// With CORS open to every origin, any page in the user's browser could
    /// submit jobs to a server on their machine (and read the answers), for
    /// a token it can guess or one the page was given.
    #[tokio::test]
    async fn pages_from_other_sites_cannot_call_the_api() {
        let (app, _data) = app().await;
        let response = app
            .clone()
            .oneshot(preflight("https://evil.example"))
            .await
            .expect("preflight");
        assert!(
            response
                .headers()
                .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
                .is_none()
        );
        assert!(
            response
                .headers()
                .get("access-control-allow-private-network")
                .is_none()
        );

        let mut listed = request("GET", "/v1/jobs", Some("alice"), None);
        listed.headers_mut().insert(
            header::ORIGIN,
            HeaderValue::from_static("https://evil.example"),
        );
        let response = app.oneshot(listed).await.expect("jobs");
        assert!(
            response
                .headers()
                .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
                .is_none()
        );
    }

    #[tokio::test]
    async fn a_listed_origin_can_call_the_api_from_a_browser() {
        let data = TempDir::new().expect("data");
        let app = build_app(AppConfig {
            data_dir: data.path().to_path_buf(),
            biolang_bin: "bl".into(),
            tokens: "alice=user:alice:Alice".to_string(),
            execution_mode: ExecutionMode::Worker,
            allowed_executors: vec!["biolang".to_string()],
            max_concurrent_jobs: 1,
            default_job_ttl: None,
            cleanup_interval: Duration::from_secs(3_600),
            shutdown_timeout: Duration::from_secs(5),
            allow_unsafe_integrated_shell: false,
            cors_origins: vec!["https://studio.biolang.dev".to_string()],
        })
        .await
        .expect("app");

        let response = app
            .clone()
            .oneshot(preflight("https://studio.biolang.dev"))
            .await
            .expect("preflight");
        let headers = response.headers();
        assert_eq!(
            headers[header::ACCESS_CONTROL_ALLOW_ORIGIN],
            "https://studio.biolang.dev"
        );
        assert_eq!(headers["access-control-allow-private-network"], "true");
        let allowed = headers[header::ACCESS_CONTROL_ALLOW_HEADERS]
            .to_str()
            .unwrap();
        assert!(allowed.contains("authorization"), "{allowed}");

        let response = app
            .oneshot(preflight("https://evil.example"))
            .await
            .expect("preflight");
        assert!(
            response
                .headers()
                .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
                .is_none()
        );
        assert!(
            response
                .headers()
                .get("access-control-allow-private-network")
                .is_none()
        );
    }

    /// The `id:` of each event in a finished job's stream, read with these
    /// extra headers and query.
    async fn event_ids(app: &axum::Router, id: &str, query: &str, last: Option<&str>) -> Vec<u64> {
        let mut builder = Request::builder()
            .method("GET")
            .uri(format!("/v1/jobs/{id}/events{query}"))
            .header(header::AUTHORIZATION, "Bearer alice");
        if let Some(last) = last {
            builder = builder.header("last-event-id", last);
        }
        let response = app
            .clone()
            .oneshot(builder.body(Body::empty()).unwrap())
            .await
            .expect("events");
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        String::from_utf8_lossy(&body)
            .lines()
            .filter_map(|line| {
                line.strip_prefix("id: ")
                    .or_else(|| line.strip_prefix("id:"))
            })
            .map(|value| value.trim().parse().unwrap())
            .collect()
    }

    /// A client that reconnects says which event it saw last; the stream
    /// goes on from there rather than sending everything again.
    #[tokio::test]
    async fn a_reconnecting_client_gets_only_the_events_it_missed() {
        let (app, _data) = app().await;
        let id = job_with_artifact(&app, "x.txt", "x").await;
        for line in ["one\n", "two\n", "three\n"] {
            let event = app
                .clone()
                .oneshot(request(
                    "POST",
                    &format!("/v1/worker/jobs/{id}/events"),
                    Some("worker"),
                    Some(json!({ "kind": "output", "stream": "stdout", "data": line })),
                ))
                .await
                .expect("event");
            assert_eq!(event.status(), StatusCode::NO_CONTENT);
        }
        let finished = app
            .clone()
            .oneshot(request(
                "POST",
                &format!("/v1/worker/jobs/{id}/finish"),
                Some("worker"),
                Some(json!({ "status": "succeeded", "exitCode": 0 })),
            ))
            .await
            .expect("finish");
        assert_eq!(finished.status(), StatusCode::OK);

        let all = event_ids(&app, &id, "", None).await;
        assert!(all.len() >= 4, "{all:?}");
        let seen = all[1];
        let rest: Vec<u64> = all.iter().copied().filter(|n| *n > seen).collect();
        assert_eq!(
            event_ids(&app, &id, "", Some(&seen.to_string())).await,
            rest
        );
        assert_eq!(
            event_ids(&app, &id, &format!("?afterSequence={seen}"), None).await,
            rest
        );
        // A Last-Event-ID that is not a number is ignored, as if absent.
        assert_eq!(event_ids(&app, &id, "", Some("x")).await, all);
    }

    async fn artifact_list(app: &axum::Router, id: &str) -> serde_json::Value {
        let listed = app
            .clone()
            .oneshot(request(
                "GET",
                &format!("/v1/jobs/{id}/artifacts"),
                Some("alice"),
                None,
            ))
            .await
            .expect("artifacts");
        assert_eq!(listed.status(), StatusCode::OK);
        json_body(listed).await
    }

    /// Listing artifacts hashed every file up to 64 MiB each time. A file
    /// whose size and modification time have not changed is not read again.
    #[tokio::test]
    async fn listing_artifacts_hashes_each_file_once() {
        let (app, data) = app().await;
        let id = job_with_artifact(&app, "x.txt", "first").await;
        let first = artifact_list(&app, &id).await;
        let first_hash = first["artifacts"][0]["sha256"]
            .as_str()
            .unwrap()
            .to_string();

        // Different bytes, same size and modification time: still the
        // first hash, so the file was not read again.
        let path = data
            .path()
            .join("jobs")
            .join(&id)
            .join("artifacts")
            .join("x.txt");
        let modified = std::fs::metadata(&path).unwrap().modified().unwrap();
        std::fs::write(&path, "FIRST").unwrap();
        std::fs::File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_modified(modified)
            .unwrap();
        assert_eq!(
            artifact_list(&app, &id).await["artifacts"][0]["sha256"],
            first_hash
        );

        // A change of size is noticed.
        std::fs::write(&path, "second").unwrap();
        let second = artifact_list(&app, &id).await;
        let expected = format!("{:x}", <super::Sha256 as super::Digest>::digest(b"second"));
        assert_eq!(second["artifacts"][0]["sha256"], expected);
    }

    /// Sorting a large result kept every matching row in memory. TopRows
    /// keeps at most twice the rows the page needs and gives the same
    /// rows, in the same order, as a stable sort of them all.
    #[test]
    fn sorted_pages_keep_only_the_rows_they_need() {
        let rows: Vec<serde_json::Value> = (0..500)
            .map(|n| json!([{ "kind": "integer", "value": (n * 37) % 23 }, { "kind": "integer", "value": n }]))
            .collect();
        for descending in [false, true] {
            for (offset, limit) in [(0, 10), (40, 7), (480, 50), (600, 5)] {
                let mut top = super::TopRows::new(0, descending, offset + limit);
                for row in &rows {
                    top.push(row.clone());
                    assert!(top.held() <= 2 * (offset + limit).max(1));
                }
                let mut all = rows.clone();
                all.sort_by(|left, right| {
                    let ordering = super::compare_result_rows(left, right, 0);
                    if descending {
                        ordering.reverse()
                    } else {
                        ordering
                    }
                });
                let expected: Vec<_> = all.into_iter().skip(offset).take(limit).collect();
                assert_eq!(
                    top.page(offset, limit),
                    expected,
                    "{descending} {offset} {limit}"
                );
            }
        }
    }

    #[test]
    fn range_headers_are_read_as_rfc_9110_says() {
        use super::{ByteRange::*, byte_range};
        assert_eq!(byte_range("bytes=0-3", 11), Satisfiable(0, 3));
        assert_eq!(byte_range("bytes=5-", 11), Satisfiable(5, 10));
        assert_eq!(byte_range("bytes=0-99", 11), Satisfiable(0, 10));
        assert_eq!(byte_range("bytes=-3", 11), Satisfiable(8, 10));
        assert_eq!(byte_range("bytes=-50", 11), Satisfiable(0, 10));
        assert_eq!(byte_range("bytes=11-", 11), Unsatisfiable);
        assert_eq!(byte_range("bytes=-0", 11), Unsatisfiable);
        assert_eq!(byte_range("bytes=0-", 0), Unsatisfiable);
        assert_eq!(byte_range("bytes=-5", 0), Unsatisfiable);
        assert_eq!(byte_range("bytes=5-2", 11), Ignored);
        assert_eq!(byte_range("bytes=0-1,4-5", 11), Ignored);
        assert_eq!(byte_range("items=0-1", 11), Ignored);
        assert_eq!(byte_range("bytes=x-1", 11), Ignored);
    }

    #[test]
    fn quotes_and_backslashes_cannot_break_out_of_the_file_name() {
        assert_eq!(
            super::content_disposition("a\"b\\c.txt"),
            "attachment; filename=\"a_b_c.txt\"; filename*=UTF-8''a%22b%5Cc.txt"
        );
    }

    /// A job can leave links in its workspace pointing anywhere the server
    /// can read. Collecting artifacts must not follow them, or the target's
    /// contents would be served as the job's artifacts.
    #[tokio::test]
    async fn collecting_artifacts_does_not_follow_links_out_of_the_workspace() {
        let data = TempDir::new().expect("data");
        let (_app, handle) = super::build_app_with_handle(AppConfig {
            data_dir: data.path().to_path_buf(),
            biolang_bin: "bl".into(),
            tokens: "alice=user:alice:Alice".to_string(),
            execution_mode: ExecutionMode::Worker,
            allowed_executors: vec!["biolang".to_string()],
            max_concurrent_jobs: 1,
            default_job_ttl: None,
            cleanup_interval: Duration::from_secs(3_600),
            shutdown_timeout: Duration::from_secs(5),
            allow_unsafe_integrated_shell: false,
            cors_origins: Vec::new(),
        })
        .await
        .expect("app");

        let outside = TempDir::new().expect("outside");
        std::fs::create_dir(outside.path().join("secrets")).unwrap();
        std::fs::write(outside.path().join("secrets").join("key.txt"), "secret").unwrap();
        std::fs::write(outside.path().join("file.txt"), "secret").unwrap();

        let work = TempDir::new().expect("work");
        std::fs::write(work.path().join("result.txt"), "ok").unwrap();
        // A directory link: a junction on Windows, which needs no privilege
        // to make; a symlink elsewhere, with a file symlink beside it.
        #[cfg(windows)]
        {
            let made = std::process::Command::new("cmd")
                .args(["/C", "mklink", "/J"])
                .arg(work.path().join("linked"))
                .arg(outside.path().join("secrets"))
                .output()
                .expect("mklink");
            assert!(made.status.success(), "mklink /J failed: {made:?}");
        }
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(outside.path().join("secrets"), work.path().join("linked"))
                .unwrap();
            std::os::unix::fs::symlink(
                outside.path().join("file.txt"),
                work.path().join("linked.txt"),
            )
            .unwrap();
        }

        let id = uuid::Uuid::new_v4();
        super::collect_artifacts(&handle.0, id, work.path(), "main.bl", &[], &[])
            .await
            .expect("collect");
        let artifacts = super::artifacts_dir(&handle.0, id);
        assert!(artifacts.join("result.txt").is_file());
        assert!(
            !artifacts.join("linked").join("key.txt").exists(),
            "followed a directory link out of the workspace"
        );
        assert!(
            !artifacts.join("linked.txt").exists(),
            "followed a file link out of the workspace"
        );
    }

    /// The OpenAPI file, as JSON, for checking responses against.
    fn openapi() -> serde_json::Value {
        fn json(yaml: &yaml_rust2::Yaml) -> serde_json::Value {
            use yaml_rust2::Yaml;
            match yaml {
                Yaml::Hash(map) => serde_json::Value::Object(
                    map.iter()
                        .map(|(key, value)| {
                            let key = match key {
                                Yaml::String(text) => text.clone(),
                                Yaml::Integer(number) => number.to_string(),
                                other => panic!("unexpected key {other:?} in the OpenAPI file"),
                            };
                            (key, json(value))
                        })
                        .collect(),
                ),
                Yaml::Array(items) => serde_json::Value::Array(items.iter().map(json).collect()),
                Yaml::String(text) => json!(text),
                Yaml::Integer(number) => json!(number),
                Yaml::Real(text) => json!(text.parse::<f64>().expect("number")),
                Yaml::Boolean(value) => json!(value),
                Yaml::Null => serde_json::Value::Null,
                other => panic!("unexpected {other:?} in the OpenAPI file"),
            }
        }
        let text = include_str!("../../../openapi/somer-v1.yaml");
        let documents =
            yaml_rust2::YamlLoader::load_from_str(text).expect("the OpenAPI file parses");
        json(&documents[0])
    }

    /// Problems with `value` against `schema`: types, formats, enums,
    /// required fields, and fields the schema does not describe.
    fn schema_problems(
        spec: &serde_json::Value,
        schema: &serde_json::Value,
        value: &serde_json::Value,
        at: &str,
        problems: &mut Vec<String>,
    ) {
        use serde_json::Value;
        if let Some(reference) = schema.get("$ref").and_then(Value::as_str) {
            let name = reference.rsplit('/').next().unwrap();
            let target = &spec["components"]["schemas"][name];
            assert!(!target.is_null(), "{at}: no schema {name}");
            return schema_problems(spec, target, value, at, problems);
        }
        if let Some(options) = schema.get("anyOf").and_then(Value::as_array) {
            let fits = options.iter().any(|option| {
                let mut found = Vec::new();
                schema_problems(spec, option, value, at, &mut found);
                found.is_empty()
            });
            if !fits {
                problems.push(format!("{at}: {value} fits none of anyOf"));
            }
            return;
        }
        if let Some(types) = schema.get("type") {
            let types: Vec<&str> = match types {
                Value::String(one) => vec![one.as_str()],
                Value::Array(many) => many.iter().filter_map(Value::as_str).collect(),
                _ => vec![],
            };
            let fits = types.iter().any(|kind| match *kind {
                "null" => value.is_null(),
                "string" => value.is_string(),
                "integer" => value.is_i64() || value.is_u64(),
                "number" => value.is_number(),
                "boolean" => value.is_boolean(),
                "object" => value.is_object(),
                "array" => value.is_array(),
                _ => false,
            });
            if !fits {
                problems.push(format!("{at}: {value} is not {types:?}"));
                return;
            }
        }
        if let Some(choices) = schema.get("enum").and_then(Value::as_array)
            && !value.is_null()
            && !choices.contains(value)
        {
            problems.push(format!("{at}: {value} is not one of {choices:?}"));
        }
        if let (Some(format), Some(text)) =
            (schema.get("format").and_then(Value::as_str), value.as_str())
        {
            let ok = match format {
                "uuid" => uuid::Uuid::parse_str(text).is_ok(),
                "date-time" => chrono::DateTime::parse_from_rfc3339(text).is_ok(),
                _ => true,
            };
            if !ok {
                problems.push(format!("{at}: {text:?} is not a {format}"));
            }
        }
        if let Some(object) = value.as_object()
            && (schema.get("properties").is_some() || schema.get("additionalProperties").is_some())
        {
            let properties = schema.get("properties").and_then(Value::as_object);
            for name in schema
                .get("required")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
            {
                let name = name.as_str().unwrap();
                if !object.contains_key(name) {
                    problems.push(format!("{at}: {name} is missing"));
                }
            }
            for (name, field) in object {
                let at = format!("{at}.{name}");
                match properties.and_then(|properties| properties.get(name)) {
                    Some(described) => schema_problems(spec, described, field, &at, problems),
                    None => match schema.get("additionalProperties") {
                        Some(Value::Bool(true)) => {}
                        Some(extra @ Value::Object(_)) => {
                            schema_problems(spec, extra, field, &at, problems)
                        }
                        _ => problems.push(format!("{at} is not in the schema")),
                    },
                }
            }
        }
        if let (Some(items), Some(values)) = (schema.get("items"), value.as_array()) {
            for (index, item) in values.iter().enumerate() {
                schema_problems(spec, items, item, &format!("{at}[{index}]"), problems);
            }
        }
    }

    /// Checks a response against what the OpenAPI file says `method path`
    /// answers with that status: the status must be listed, and a JSON body
    /// must fit the listed schema. Errors are checked against Error.
    async fn conforms(
        spec: &serde_json::Value,
        method: &str,
        path: &str,
        response: axum::response::Response,
    ) -> serde_json::Value {
        let status = response.status();
        let is_json = response
            .headers()
            .get(header::CONTENT_TYPE)
            .is_some_and(|value| value.as_bytes().starts_with(b"application/json"));
        let body = to_bytes(response.into_body(), 16 * 1024 * 1024)
            .await
            .unwrap();
        let value: serde_json::Value = if is_json {
            serde_json::from_slice(&body).expect("JSON body")
        } else {
            serde_json::Value::Null
        };
        let at = format!("{} {path} -> {}", method.to_uppercase(), status.as_u16());
        let schema = if status.is_client_error() || status.is_server_error() {
            json!({ "$ref": "#/components/schemas/Error" })
        } else {
            let listed = &spec["paths"][path][method]["responses"][status.as_str()];
            assert!(
                !listed.is_null(),
                "{at}: the OpenAPI file does not list this status"
            );
            let schema = &listed["content"]["application/json"]["schema"];
            if is_json {
                assert!(
                    !schema.is_null(),
                    "{at}: the OpenAPI file gives no schema for this JSON body"
                );
            }
            schema.clone()
        };
        if is_json {
            let mut problems = Vec::new();
            schema_problems(spec, &schema, &value, &at, &mut problems);
            assert!(problems.is_empty(), "{}", problems.join("\n"));
        }
        value
    }

    /// Every endpoint answers as the OpenAPI file says it does. One job goes
    /// all the way through: inputs, a worker, output and a paged result, an
    /// artifact, a retry and a cancel.
    #[tokio::test]
    async fn every_response_matches_the_openapi_file() {
        let spec = openapi();
        let (app, _data) = app().await;
        let call = |method: &'static str,
                    uri: String,
                    token: Option<&'static str>,
                    body: Option<serde_json::Value>| {
            let app = app.clone();
            async move {
                app.oneshot(request(method, &uri, token, body))
                    .await
                    .expect("response")
            }
        };

        conforms(
            &spec,
            "get",
            "/healthz",
            call("GET", "/healthz".into(), None, None).await,
        )
        .await;
        conforms(
            &spec,
            "get",
            "/v1/service-info",
            call("GET", "/v1/service-info".into(), None, None).await,
        )
        .await;
        conforms(
            &spec,
            "get",
            "/v1/me",
            call("GET", "/v1/me".into(), Some("alice"), None).await,
        )
        .await;
        conforms(
            &spec,
            "get",
            "/v1/resource-profiles",
            call("GET", "/v1/resource-profiles".into(), Some("alice"), None).await,
        )
        .await;

        let submitted = call(
            "POST",
            "/v1/jobs".into(),
            Some("alice"),
            Some(json!({
                "name": "contract",
                "entrypoint": "main.bl",
                "source": "1",
                "tags": { "study": "contract" },
                "retryPolicy": { "maxAttempts": 2, "backoffSeconds": 0 },
                "inputFiles": [{ "path": "data/sample.fa", "size": 5 }]
            })),
        )
        .await;
        let job = conforms(&spec, "post", "/v1/jobs", submitted).await;
        let id = job["id"].as_str().unwrap().to_string();

        let lease = call("POST", "/v1/worker/jobs:lease".into(), Some("worker"), None).await;
        conforms(&spec, "post", "/v1/worker/jobs:lease", lease).await;
        let uploaded = app
            .clone()
            .oneshot(upload_request(
                &format!("/v1/jobs/{id}/inputs/data/sample.fa"),
                "ACGT\n",
                "bytes 0-4/5",
            ))
            .await
            .unwrap();
        conforms(&spec, "put", "/v1/jobs/{id}/inputs/{name}", uploaded).await;
        let complete = call(
            "POST",
            format!("/v1/jobs/{id}/inputs:complete"),
            Some("alice"),
            None,
        )
        .await;
        conforms(&spec, "post", "/v1/jobs/{id}/inputs:complete", complete).await;
        let listed = call("GET", "/v1/jobs".into(), Some("alice"), None).await;
        conforms(&spec, "get", "/v1/jobs", listed).await;

        let registered = call(
            "POST",
            "/v1/worker/register".into(),
            Some("worker"),
            Some(json!({ "workerId": "worker", "capabilities": { "executors": ["biolang"], "tools": [{ "name": "bl", "version": "1.8.0" }] } })),
        )
        .await;
        conforms(&spec, "post", "/v1/worker/register", registered).await;
        let lease = call("POST", "/v1/worker/jobs:lease".into(), Some("worker"), None).await;
        let lease = conforms(&spec, "post", "/v1/worker/jobs:lease", lease).await;
        assert_eq!(lease["job"]["job"]["id"], id.as_str());
        let input = app
            .clone()
            .oneshot(request(
                "GET",
                &format!("/v1/worker/jobs/{id}/inputs/data/sample.fa"),
                Some("worker"),
                None,
            ))
            .await
            .unwrap();
        conforms(&spec, "get", "/v1/worker/jobs/{id}/inputs/{name}", input).await;
        let beat = call(
            "POST",
            format!("/v1/worker/jobs/{id}/heartbeat"),
            Some("worker"),
            Some(json!({})),
        )
        .await;
        conforms(&spec, "post", "/v1/worker/jobs/{id}/heartbeat", beat).await;
        for event in [
            json!({ "kind": "output", "stream": "stdout", "data": "working\n" }),
            json!({ "kind": "result", "data": "{\"kind\":\"table\",\"columns\":[\"gene\",\"count\"],\"rows\":[[{\"kind\":\"string\",\"value\":\"TP53\"},{\"kind\":\"integer\",\"value\":4}]],\"totalRows\":2,\"truncated\":true,\"dataRef\":\"results/full.jsonl\",\"encoding\":\"jsonl\"}" }),
        ] {
            let sent = call(
                "POST",
                format!("/v1/worker/jobs/{id}/events"),
                Some("worker"),
                Some(event),
            )
            .await;
            conforms(&spec, "post", "/v1/worker/jobs/{id}/events", sent).await;
        }
        let artifact = Request::builder()
            .method("PUT")
            .uri(format!("/v1/worker/jobs/{id}/artifacts/results/full.jsonl"))
            .header(header::AUTHORIZATION, "Bearer worker")
            .body(Body::from(
                "[{\"kind\":\"string\",\"value\":\"TP53\"},{\"kind\":\"integer\",\"value\":4}]\n[{\"kind\":\"string\",\"value\":\"EGFR\"},{\"kind\":\"integer\",\"value\":12}]\n",
            ))
            .unwrap();
        let artifact = app.clone().oneshot(artifact).await.unwrap();
        conforms(
            &spec,
            "put",
            "/v1/worker/jobs/{id}/artifacts/{name}",
            artifact,
        )
        .await;
        let finished = call(
            "POST",
            format!("/v1/worker/jobs/{id}/finish"),
            Some("worker"),
            Some(json!({ "status": "failed", "exitCode": 1 })),
        )
        .await;
        conforms(&spec, "post", "/v1/worker/jobs/{id}/finish", finished).await;

        let job = conforms(
            &spec,
            "get",
            "/v1/jobs/{id}",
            call("GET", format!("/v1/jobs/{id}"), Some("alice"), None).await,
        )
        .await;
        assert_eq!(job["results"][0]["kind"], "table");
        let page = call(
            "GET",
            format!("/v1/jobs/{id}/results/0?limit=1&sortColumn=1&descending=true"),
            Some("alice"),
            None,
        )
        .await;
        let page = conforms(&spec, "get", "/v1/jobs/{id}/results/{index}", page).await;
        assert_eq!(page["rows"][0][0]["value"], "EGFR");
        let artifacts = call(
            "GET",
            format!("/v1/jobs/{id}/artifacts"),
            Some("alice"),
            None,
        )
        .await;
        conforms(&spec, "get", "/v1/jobs/{id}/artifacts", artifacts).await;

        // Each event in the stream is a JobEvent.
        let events = call("GET", format!("/v1/jobs/{id}/events"), Some("alice"), None).await;
        assert!(!spec["paths"]["/v1/jobs/{id}/events"]["get"]["responses"]["200"].is_null());
        let body = to_bytes(events.into_body(), 1024 * 1024).await.unwrap();
        let mut problems = Vec::new();
        let mut seen = 0;
        for line in String::from_utf8_lossy(&body).lines() {
            if let Some(data) = line
                .strip_prefix("data: ")
                .or_else(|| line.strip_prefix("data:"))
            {
                let event: serde_json::Value = serde_json::from_str(data).expect("event JSON");
                schema_problems(
                    &spec,
                    &json!({ "$ref": "#/components/schemas/JobEvent" }),
                    &event,
                    "event",
                    &mut problems,
                );
                seen += 1;
            }
        }
        assert!(seen >= 3, "only {seen} events");
        assert!(problems.is_empty(), "{}", problems.join("\n"));

        let retried = call("POST", format!("/v1/jobs/{id}/retry"), Some("alice"), None).await;
        let retry = conforms(&spec, "post", "/v1/jobs/{id}/retry", retried).await;
        let retry_id = retry["id"].as_str().unwrap().to_string();
        let cancelled = call(
            "POST",
            format!("/v1/jobs/{retry_id}/cancel"),
            Some("alice"),
            None,
        )
        .await;
        conforms(&spec, "post", "/v1/jobs/{id}/cancel", cancelled).await;

        // An error has the Error shape.
        let missing = call(
            "GET",
            format!("/v1/jobs/{}", uuid::Uuid::new_v4()),
            Some("alice"),
            None,
        )
        .await;
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);
        conforms(&spec, "get", "/v1/jobs/{id}", missing).await;
    }
}
