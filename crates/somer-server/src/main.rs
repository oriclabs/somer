use std::{env, net::SocketAddr, path::PathBuf};

use anyhow::Context;
use somer_protocol::ExecutionMode;
use somer_server::{AppConfig, build_app_with_handle};
use tracing::info;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| "somer_server=info".into()),
        )
        .init();

    let bind: SocketAddr = env::var("SOMER_BIND")
        .unwrap_or_else(|_| "127.0.0.1:8787".to_string())
        .parse()
        .context("SOMER_BIND must be a socket address")?;
    let execution_mode = match env::var("SOMER_EXECUTION_MODE").as_deref() {
        Ok("worker") => ExecutionMode::Worker,
        _ => ExecutionMode::Integrated,
    };
    let tokens = match env::var("SOMER_TOKENS") {
        Ok(tokens) => tokens,
        Err(_) if env::var("SOMER_DEV_MODE").as_deref() == Ok("true") => {
            // New random tokens on every start. Fixed ones, as these once
            // were, work for anything that has read this file: a page that
            // reaches the server by DNS rebinding, another user's process.
            let user = format!("dev-user-{}", uuid::Uuid::new_v4().simple());
            let worker = format!("dev-worker-{}", uuid::Uuid::new_v4().simple());
            info!("SOMER_DEV_MODE: this run's user token is {user}");
            info!(
                "SOMER_DEV_MODE: this run's worker token is {worker} (SOMER_WORKER_TOKEN for somer-worker)"
            );
            format!("{user}=user:developer:Developer;{worker}=worker:local-worker:Local Worker")
        }
        Err(_) => anyhow::bail!("SOMER_TOKENS is required unless SOMER_DEV_MODE=true"),
    };
    let mut allowed_executors = env::var("SOMER_EXECUTORS")
        .unwrap_or_else(|_| "biolang".to_string())
        .split(',')
        .map(str::trim)
        .filter(|value| matches!(*value, "biolang" | "shell"))
        .map(str::to_string)
        .collect::<Vec<_>>();
    if allowed_executors.is_empty() {
        allowed_executors.push("biolang".to_string());
    }
    let config = AppConfig {
        data_dir: env::var_os("SOMER_DATA_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("data")),
        biolang_bin: env::var_os("SOMER_BIOLANG_BIN")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("bl")),
        tokens,
        execution_mode,
        allowed_executors,
        max_concurrent_jobs: env::var("SOMER_MAX_CONCURRENT_JOBS")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or_else(|| {
                std::thread::available_parallelism()
                    .map(usize::from)
                    .unwrap_or(1)
            }),
        default_job_ttl: env::var("SOMER_JOB_TTL_DAYS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .map(|days| std::time::Duration::from_secs(days.saturating_mul(86_400)))
            .or(Some(std::time::Duration::from_secs(30 * 86_400))),
        cleanup_interval: std::time::Duration::from_secs(
            env::var("SOMER_CLEANUP_INTERVAL_SECONDS")
                .ok()
                .and_then(|value| value.parse().ok())
                .unwrap_or(3_600),
        ),
        shutdown_timeout: std::time::Duration::from_secs(
            env::var("SOMER_SHUTDOWN_TIMEOUT_SECONDS")
                .ok()
                .and_then(|value| value.parse().ok())
                .unwrap_or(300),
        ),
        allow_unsafe_integrated_shell: env::var("SOMER_ALLOW_UNSAFE_INTEGRATED_SHELL").as_deref()
            == Ok("true"),
        cors_origins: env::var("SOMER_CORS_ORIGINS")
            .unwrap_or_default()
            .split(',')
            .map(str::trim)
            .filter(|origin| !origin.is_empty())
            .map(str::to_string)
            .collect(),
    };
    let (app, handle) = build_app_with_handle(config).await?;
    let listener = tokio::net::TcpListener::bind(bind).await?;
    info!("SOMER listening on http://{bind}");
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            shutdown_signal().await;
            handle.drain().await;
        })
        .await?;
    Ok(())
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut terminate =
            match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
                Ok(signal) => signal,
                Err(error) => {
                    tracing::error!("cannot listen for SIGTERM: {error}");
                    let _ = tokio::signal::ctrl_c().await;
                    return;
                }
            };
        tokio::select! {
            result = tokio::signal::ctrl_c() => {
                if let Err(error) = result {
                    tracing::error!("cannot listen for Ctrl+C: {error}");
                }
            }
            _ = terminate.recv() => {}
        }
    }
    #[cfg(not(unix))]
    if let Err(error) = tokio::signal::ctrl_c().await {
        tracing::error!("cannot listen for Ctrl+C: {error}");
    }
    info!("SOMER is draining running jobs before shutdown");
}
