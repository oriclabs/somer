//! somer-mcp: an MCP server over standard input and output, for AI
//! assistants to run jobs on a SOMER server.

use std::{env, path::PathBuf};

use anyhow::Context;
use serde_json::{Value, json};
use somer_mcp::{Config, McpServer};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tracing_subscriber::EnvFilter;

const HELP: &str = "somer-mcp: lets an AI assistant run jobs on a SOMER server (Model Context Protocol, over stdio)

Usage: somer-mcp [--root DIR] [--allow-shell] [--read-only]

  --root DIR      the folder whose files the assistant may upload as job inputs (default: the current folder)
  --allow-shell   let it submit shell commands, not only BioLang
  --read-only     let it read jobs, but not submit or cancel them

Environment:
  SOMER_TOKEN     a user token for the server (required)
  SOMER_SERVER    the server's address (default http://127.0.0.1:8787)
  RUST_LOG        log detail, written to stderr (default somer_mcp=info)
";

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Standard output carries only replies, so logs go to stderr.
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| "somer_mcp=info".into()),
        )
        .init();

    let mut root = None;
    let mut allow_shell = false;
    let mut read_only = false;
    let mut args = env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--root" => root = Some(PathBuf::from(args.next().context("--root needs a folder")?)),
            "--allow-shell" => allow_shell = true,
            "--read-only" => read_only = true,
            "-h" | "--help" => {
                eprint!("{HELP}");
                return Ok(());
            }
            "-V" | "--version" => {
                eprintln!("somer-mcp {}", env!("CARGO_PKG_VERSION"));
                return Ok(());
            }
            other => anyhow::bail!("unknown argument {other}\n\n{HELP}"),
        }
    }
    let token = env::var("SOMER_TOKEN")
        .ok()
        .map(|token| token.trim().to_string())
        .filter(|token| !token.is_empty())
        .context("SOMER_TOKEN is required: a user token for your SOMER server")?;
    let server = env::var("SOMER_SERVER").unwrap_or_else(|_| "http://127.0.0.1:8787".to_string());
    let root = match root {
        Some(root) => root,
        None => env::current_dir().context("cannot read the current folder")?,
    };
    tracing::info!(
        "somer-mcp {} for {server}, reading inputs from {}{}{}",
        env!("CARGO_PKG_VERSION"),
        root.display(),
        if allow_shell {
            ", shell jobs allowed"
        } else {
            ""
        },
        if read_only { ", read-only" } else { "" }
    );
    let mcp = McpServer::new(Config {
        server,
        token,
        root,
        allow_shell,
        read_only,
    })?;

    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    let mut stdout = tokio::io::stdout();
    while let Some(line) = lines.next_line().await? {
        if line.trim().is_empty() {
            continue;
        }
        let reply = match serde_json::from_str::<Value>(&line) {
            Ok(message) => mcp.handle_message(&message).await,
            Err(error) => Some(json!({
                "jsonrpc": "2.0",
                "id": Value::Null,
                "error": { "code": -32700, "message": format!("Parse error: {error}") }
            })),
        };
        if let Some(reply) = reply {
            let mut text = serde_json::to_string(&reply)?;
            text.push('\n');
            stdout.write_all(text.as_bytes()).await?;
            stdout.flush().await?;
        }
    }
    Ok(())
}
