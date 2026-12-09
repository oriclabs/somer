# SOMER

SOMER runs BioLang jobs for BioLang Studio and Desktop, on your own computer or
on a lab server, and keeps their output, results and files after the window
that started them has closed. You run it yourself; documentation is at
[somer.biolang.dev](https://somer.biolang.dev), built from the
[somer-website](https://github.com/oriclabs/somer-website) repository. When
`openapi/somer-v1.yaml` changes, run `node sync-openapi.mjs` there so the
site's API reference follows.

The name stands for Scalable Omics Management and Execution Runtime. SOMER is a
separate program from BioLang: BioLang is one executor (shell commands are
another), while SOMER owns authenticated jobs, resource selection, durable
state, logs, cancellation and artifacts. The single-node service also supports
resumable input staging, dependencies, priority and tags, linked retries,
retention cleanup, and graceful executor draining.

## Components

- `somer-server`: versioned HTTP API and durable job store.
- Integrated execution: by default the server runs jobs itself, suitable for a desktop or lab server.
- `somer-worker`: optional remote worker for jobs that must survive a client closing.
- `somer-mcp`: lets an AI assistant submit jobs and read their results, over
  the Model Context Protocol.
- `somer-protocol`: shared Rust request and response models.
- `@somer/client`: shared TypeScript client used by Desktop and Studio.
- `openapi/somer-v1.yaml`: language-neutral API contract.

The server derives job ownership from the bearer token. API callers cannot
provide a `userId`, and jobs owned by another identity return `404`.

## Run locally

From this directory, with [BioLang](https://biolang.dev) installed (leave out
the first line if `bl` is on your `PATH`):

```powershell
$env:SOMER_BIOLANG_BIN = "C:\tools\bl.exe"
$env:SOMER_DEV_MODE = "true"
cargo run -p somer-server
```

The API listens on `http://127.0.0.1:8787`. In dev mode, with no
`SOMER_TOKENS`, the server makes a new user token and worker token each time it
starts and logs them: use the user token in local Desktop or Studio connection
settings, and the worker token as `SOMER_WORKER_TOKEN` for `somer-worker`. Set
`SOMER_TOKENS` to strong random tokens in any shared environment, and terminate
TLS at a trusted reverse proxy.

Browsers may call the API only from the origins in `SOMER_CORS_ORIGINS`
(comma-separated, for example `https://studio.biolang.dev`); with none set,
pages from other sites cannot call it at all. A listed origin may also call a
server on this machine or network from a public HTTPS page (Chromium's Private
Network Access). Programs other than browsers, such as the desktop app, are
not affected.

Integrated execution defaults to BioLang only. Enable the shell executor and
set a process limit explicitly on trusted execution hosts:

```powershell
$env:SOMER_EXECUTORS = "biolang,shell"
$env:SOMER_MAX_CONCURRENT_JOBS = "4"
$env:SOMER_ALLOW_UNSAFE_INTEGRATED_SHELL = "true"
```

The shell executor runs with the server or worker account's operating-system
permissions. Do not enable it on a shared host without OS or container
isolation.

## Run with a separate worker

Start the server with worker scheduling:

```powershell
$env:SOMER_EXECUTION_MODE = "worker"
$env:SOMER_TOKENS = "user-token=user:researcher:Researcher;worker-token=worker:lab-worker:Lab Worker"
cargo run -p somer-server
```

Then start a worker on the execution machine:

```powershell
$env:SOMER_SERVER = "https://somer.example.org"
$env:SOMER_WORKER_TOKEN = "worker-token"
$env:SOMER_BIOLANG_BIN = "C:\tools\bl.exe"
$env:SOMER_EXECUTORS = "biolang"
cargo run -p somer-worker
```

Workers register executor capabilities, stream output while jobs run, heartbeat
active leases, and remove their temporary work directory after completion.
Set `SOMER_EXECUTORS=biolang,shell` only on workers intended to run allowlisted
shell jobs. Set `SOMER_OWNER_IDS=researcher-a,researcher-b` to restrict an
worker to those job owners and `SOMER_WORK_ROOT` to a dedicated execution
volume. Work directories are partitioned by an opaque owner identifier.

Large inputs are declared in `inputFiles`, uploaded in byte ranges to
`PUT /v1/jobs/{id}/inputs/{path}`, and finalized with
`POST /v1/jobs/{id}/inputs:complete`. A job remains in `staging` and cannot be
leased until every file matches its declared size and optional SHA-256.

Configure lifecycle behavior with `SOMER_JOB_TTL_DAYS` (default 30),
`SOMER_CLEANUP_INTERVAL_SECONDS`, and `SOMER_SHUTDOWN_TIMEOUT_SECONDS`.

Jobs the server runs itself and jobs a worker runs share the same user-facing API. Scheduler,
container, Galaxy, and Nextflow adapters should implement the same internal
executor boundary without changing Desktop or Studio.

## Use from an AI assistant

`somer-mcp` is an MCP server: an assistant such as Claude Code, Claude Desktop,
Copilot or Cursor starts it and talks to it over standard input and output. It
calls SOMER's user API with a user token, so the assistant can submit BioLang,
wait for the job, and read its output, tables and files, in this conversation
or a later one.

```powershell
cargo build --release -p somer-mcp
claude mcp add somer -e SOMER_TOKEN=user-token -- C:\tools\somer-mcp.exe --root C:\data\outbreak
```

Copy `target\release\somer-mcp.exe` where it should live first (`C:\tools`
here). `SOMER_SERVER` defaults to `http://127.0.0.1:8787`. `--root` names the folder
whose files the assistant may upload as job inputs (default: the current
folder). Shell jobs are refused unless it is started with `--allow-shell`, and
`--read-only` leaves out the tools that submit or cancel jobs. For quick work on
local data with no server, BioLang's own `bl mcp` is simpler.

## Production boundary

The current durable JSON repository is appropriate for local and single-node
deployments. A multi-node deployment should replace it with PostgreSQL and
object storage, use OIDC access tokens, run each tenant worker with dedicated
OS credentials or container isolation,
and place scheduling behind a queue. The v1 client contract remains unchanged.

See `docs/architecture.md` for topology, trust boundaries, lifecycle, and the
explicit limits of the current implementation.

## License

Apache-2.0; see `LICENSE`.
