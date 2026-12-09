# SOMER Architecture

## Purpose

SOMER is the execution plane shared by BioLang Desktop, BioLang Studio, command
line clients, and future workflow integrations. It is not part of the BioLang
language implementation and does not change local BioLang execution.

```text
BioLang Desktop -- LocalNativeBackend --> bl
        |
        +-- SomerBackend ----+
                             |
BioLang Studio  -- WASM      +--> SOMER v1 API --> repository
        |                    |         |
        +-- SomerBackend ----+         +--> runs jobs itself --> bl
                                       |
                                       +--> worker queue --> somer-worker --> bl
```

Desktop uses Tauri IPC for local work and HTTP only after the user selects a
SOMER profile. Studio uses WASM locally and the same SOMER v1 request and
response model remotely.

## Trust and Identity

- Every user route requires a bearer token.
- The token resolves to a server-side principal.
- Submission requests never contain a user identifier.
- Read, cancel, event, and artifact routes return `404` for another user's job.
- Worker credentials cannot call user routes, and user credentials cannot lease jobs.
- Desktop and Studio keep tokens in process/session memory. They do not persist
  tokens in browser local storage.

The token map is a local/single-node bootstrap mechanism. Shared deployments
must use OIDC validation, TLS, rotation, short token lifetimes, and an audited
secret store.

## Job Lifecycle

`staging -> queued -> running -> succeeded | failed | cancelled`

Job state and events are durable under `SOMER_DATA_DIR/jobs/<uuid>`. A server
restart marks an interrupted running job failed instead of silently rerunning
it and can create a linked retry attempt. Integrated cancellation kills the
child process; worker cancellation is persisted and delivered in heartbeat
responses. Dependencies gate eligibility, then priority and creation time
determine lease order.

Declared datasets stream into per-job input storage in resumable byte ranges.
Finalization validates size and optional SHA-256 before making a job runnable.
Integrated and remote workers stage those inputs into an opaque per-owner
workspace.

## Results and Artifacts

BioLang executors use the `biolang.events/v1` JSON Lines protocol. Human-readable
stdout and stderr remain bounded log streams, while scalar, record, table,
matrix, and SVG values are retained separately as typed job results. This keeps
rendering clients from reparsing terminal text.

Large tables and matrices keep a bounded inline preview and stream their complete
rows to a JSONL result artifact. The authenticated result-page endpoint applies
offsets, limits, filtering, and optional sorting without sending the complete
dataset to Desktop. Result IDs and names are stable so run comparison does not
depend on emission order.

When the server runs a job itself, it collects generated files recursively. Workers upload generated
files before deleting their temporary workspace. User artifact routes require
the same owner-scoped authentication as job routes and return media type,
size, download URL, and SHA-256 for files small enough to checksum without
blocking large-data listings. Downloads support HTTP byte ranges so viewers can
inspect headers and metadata from BAM, CRAM, HDF5, AnnData, Parquet, and other
large artifacts without buffering the entire file.

## Deployment Modes

### Integrated

The server starts BioLang itself. This is the default for a workstation or a
single lab server and has no separate local daemon.

### Worker

The server leases queued jobs to `somer-worker`. This keeps execution independent
from Desktop or Studio and allows a worker to run on another machine. The
worker runs BioLang or explicitly enabled shell commands. Workers can advertise
an owner allowlist. In shared environments, deploy each worker under a dedicated
OS account or container because path partitioning and environment clearing are
defense in depth, not a hostile-code sandbox.

### Scaled Service

The stable `/v1` API remains in front. Replace the JSON repository with
PostgreSQL, artifacts with object storage, and direct leasing with a durable
queue. Slurm, Kubernetes, container, Nextflow, and Galaxy adapters belong behind
the executor boundary. They are not emulated by the current single-node worker.

## Current Limits

- Uploaded inputs are local to one server; object-store dataset references are
  still required for a multi-node deployment.
- Retry decisions currently use terminal failure status rather than structured
  retry-safe failure categories.
- OS/container isolation and CPU, memory, network, and filesystem enforcement
  remain deployment responsibilities.
- JSON storage is single-node and must not be shared by multiple server processes.
