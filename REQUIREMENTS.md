# SOMER Requirements

**Name:** Scalable Omics Management and Execution Runtime

**Purpose:** Provide a stable, authenticated execution service for BioLang
Desktop, BioLang Studio, command-line clients, workflow systems, and remote
compute infrastructure.

**Product boundary:** SOMER is independent from the BioLang language and its
editors. BioLang is one executor supported by SOMER. Clients use the versioned
SOMER API and do not depend on server implementation details.

## Status Key

- **Done:** Implemented and validated in the current project.
- **Next:** Required for the next usable service milestone.
- **Later:** Production scaling or ecosystem work after the next milestone.

## Current Milestone

### API and Protocol

- **Done:** Versioned `/v1` HTTP API.
- **Done:** OpenAPI contract at `openapi/somer-v1.yaml`.
- **Done:** Shared Rust protocol crate.
- **Done:** Shared TypeScript client and browser ESM client.
- **Done:** Service information and capability discovery.
- **Done:** Resource profile discovery.
- **Done:** Submit, list, inspect, cancel, and watch jobs.
- **Done:** Server-sent lifecycle and output event endpoint.
- **Done:** Artifact listing and authenticated download.
- **Done:** Browser clients bypass HTTP and service-worker caches for API reads.
- **Done:** Job status/tag filtering and bounded result limits.
- **Next:** Stable continuation tokens and configurable sorting.
- **Next:** Explicit API compatibility and deprecation policy.
- **Next:** Idempotency keys for submission and mutation requests.
- **Next:** Structured validation errors with field paths.
- **Later:** Generated SDKs for Python, R, Rust, and additional languages.

### Identity and Security

- **Done:** Bearer-token authentication.
- **Done:** Server-derived user identity; requests cannot supply `userId`.
- **Done:** Job, event, cancellation, and artifact access scoped to the owner.
- **Done:** Separate user and worker roles.
- **Done:** No implicit development credentials unless explicitly enabled.
- **Next:** OIDC/OAuth 2.1 access-token validation.
- **Next:** Configurable CORS allowlist instead of permissive development CORS.
- **Next:** Secret rotation, token expiration, and revocation.
- **Next:** Audit log for authentication, job actions, worker actions, and downloads.
- **Next:** Request size, rate, and concurrency limits.
- **Later:** Organization, team, project, and delegated service-account policies.
- **Later:** Fine-grained RBAC and administrator APIs.

### Job Lifecycle

- **Done:** `staging -> queued -> running -> succeeded | failed | cancelled`.
- **Done:** Durable per-job metadata and event history.
- **Done:** Integrated worker execution.
- **Done:** Optional remote worker leasing and completion reporting.
- **Done:** Integrated process cancellation.
- **Done:** Interrupted running jobs fail explicitly after server restart.
- **Done:** Standard, high-memory, and GPU resource profile requests.
- **Done:** Incremental stdout and stderr streaming for integrated and worker jobs.
- **Done:** Worker heartbeat, capability registration, lease timeout, and orphan failure.
- **Done:** Lease renewal, heartbeat expiry, and retryable orphan attempt creation.
- **Done:** Retry policy with linked, durable attempt records.
- **Done:** Queue priority and dependency-aware scheduling.
- **Next:** Retry-safe failure categories, quotas, and per-user concurrency.
- **Next:** Job timeout and resource enforcement.
- **Done:** Durable cancellation delivery to workers through heartbeat responses.
- **Done:** Job dependencies.
- **Later:** Arrays, workflows, schedules, and recurring jobs.

### Inputs, Outputs, and Reproducibility

- **Done:** Inline BioLang source submission.
- **Done:** Recursive generated-file artifact collection.
- **Done:** Bounded in-memory output tails with append-only full log files.
- **Done:** Persisted stdout and stderr.
- **Done:** Streaming, resumable byte-range dataset upload.
- **Done:** Declared input manifests with size and optional SHA-256 checksums.
- **Next:** Artifact MIME metadata.
- **Done:** Per-job/default retention and terminal-job deletion lifecycle.
- **Next:** Runtime, package lockfile, environment, and executor provenance.
- **Next:** Input/output manifests and reproducibility bundle export.
- **Later:** Shared datasets, catalogs, lineage, and object-storage lifecycle tiers.

### Persistence and Scaling

- **Done:** Single-node durable JSON repository.
- **Done:** Per-job working and artifact directories.
- **Next:** Repository trait with PostgreSQL implementation.
- **Next:** Object-storage artifact implementation.
- **Next:** Durable queue suitable for multiple API and worker instances.
- **Next:** Database migrations, backups, and recovery procedures.
- **Later:** Multi-region control plane, replication, and disaster recovery.

### Executors and Infrastructure

- **Done:** Native BioLang executor.
- **Done:** Integrated and separate-worker deployment modes.
- **Next:** Process isolation and configurable filesystem/network policy.
- **Next:** Container executor with image allowlists and resource limits.
- **Done:** Worker executor/tool capability registration and executor-aware scheduling.
- **Done:** Worker owner allowlists and opaque per-owner work directories.
- **Next:** Enforced OS-account or container boundary for hostile multi-user code.
- **Next:** Profile-aware scheduling against measured worker resources.
- **Later:** Slurm adapter.
- **Later:** Kubernetes adapter.
- **Later:** Galaxy adapter.
- **Later:** Nextflow executor and workflow import.
- **Later:** GPU scheduling and accelerator capability matching.

### Operations

- **Done:** Structured health endpoint with mode, version, queue depth, running jobs, and uptime.
- **Done:** Environment-based local configuration.
- **Done:** Local run documentation and architecture document.
- **Next:** Readiness endpoint that verifies repository and executor health.
- **Next:** Prometheus metrics and OpenTelemetry traces.
- **Next:** Structured JSON logging and correlation IDs.
- **Next:** Configuration file format with environment overrides.
- **Done:** HTTP graceful shutdown and full executor drain with a configurable deadline.
- **Next:** Release packaging, signed binaries, containers, and SBOM.
- **Later:** Administrative dashboard, usage accounting, and chargeback reports.

## Validation Requirements

- **Done:** Authentication-required route coverage.
- **Done:** Cross-user isolation coverage.
- **Done:** Worker lease, output, and completion coverage.
- **Done:** Live Studio-to-SOMER-to-BioLang execution validation.
- **Done:** TypeScript client compilation and browser-copy synchronization check.
- **Done:** Integrated execution, cancellation-race, input staging, dependency,
  priority, tenant lease, retry-chain, and recursive artifact tests.
- **Next:** Restart and SSE disconnect/reconnect tests.
- **Next:** Worker lease expiry and duplicate-report tests.
- **Next:** API contract tests generated from OpenAPI.
- **Next:** Load, soak, fault-injection, and security tests.

## Next Milestone Acceptance Criteria

The next SOMER milestone is complete when:

1. OIDC-authenticated users can submit and reconnect to jobs.
2. Inputs can be uploaded or referenced without embedding large files in JSON.
3. Output streams incrementally and artifacts preserve nested paths and metadata.
4. Worker leases recover safely after worker or server failure.
5. PostgreSQL, object storage, and a durable queue support multiple instances.
6. Jobs run in an isolated process or container with enforced resource limits.
7. Metrics, audit events, backups, migrations, and signed deployment artifacts exist.
8. Existing Desktop and Studio clients continue using the compatible `/v1` contract.
