export type ExecutionMode = "integrated" | "worker";
export type JobStatus = "staging" | "queued" | "running" | "succeeded" | "failed" | "cancelled";

export interface SomerClientOptions {
  baseUrl: string;
  token: string;
  fetch?: typeof fetch;
}

export interface ServiceInfo {
  name: string;
  version: string;
  apiVersion: string;
  executionMode: ExecutionMode;
  capabilities: string[];
}

export interface UserInfo {
  id: string;
  displayName: string;
  roles: string[];
}

export interface ResourceProfile {
  id: string;
  name: string;
  description: string;
  cpu: number;
  memoryGb: number;
  gpu: number;
}

export interface ResourceRequest {
  profile?: string;
  cpu?: number;
  memoryGb?: number;
  gpu?: number;
}

export interface SubmitJobRequest {
  executor?: "biolang" | "shell" | string;
  name: string;
  entrypoint: string;
  source?: string;
  command?: string;
  environment?: Record<string, string>;
  sourceFiles?: SourceFile[];
  inputFiles?: InputFile[];
  priority?: number;
  tags?: Record<string, string>;
  dependsOn?: string[];
  retryPolicy?: RetryPolicy;
  retentionDays?: number;
  runtimeVersion?: string;
  resources?: ResourceRequest;
}

export interface SourceFile {
  path: string;
  content: string;
}

export interface InputFile {
  path: string;
  size: number;
  sha256?: string;
}

export interface RetryPolicy {
  maxAttempts?: number;
  backoffSeconds?: number;
}

export interface JobFilter {
  status?: JobStatus;
  tag?: string;
  limit?: number;
}

export interface InputUpload {
  path: string;
  received: number;
  expected: number;
  complete: boolean;
}

export interface ToolVersion {
  name: string;
  version: string;
  path?: string;
}

export interface WorkerCapabilities {
  executors: string[];
  tools: ToolVersion[];
  ownerIds?: string[];
}

export interface Job {
  id: string;
  name: string;
  executor: string;
  entrypoint: string;
  runtimeVersion?: string;
  resources: ResourceRequest;
  priority: number;
  tags: Record<string, string>;
  dependsOn: string[];
  inputFiles: InputFile[];
  inputsReady: boolean;
  retryPolicy: RetryPolicy;
  attempt: number;
  retryOf?: string;
  rootJobId?: string;
  retentionDays?: number;
  status: JobStatus;
  createdAt: string;
  availableAt?: string;
  startedAt?: string;
  finishedAt?: string;
  exitCode?: number;
  stdout: string;
  stderr: string;
  stdoutOffset?: number;
  stderrOffset?: number;
  stdoutTruncated?: boolean;
  stderrTruncated?: boolean;
  workerId?: string;
  lastHeartbeat?: string;
  cancelRequested?: boolean;
  results?: StructuredResult[];
}

export interface StructuredResult {
  kind: string;
  id?: string;
  name?: string;
  value?: unknown;
  format?: string;
  data?: string;
  columns?: string[];
  rows?: unknown[][];
  [key: string]: unknown;
}

export interface ResultPageOptions {
  offset?: number;
  limit?: number;
  search?: string;
  sortColumn?: number;
  descending?: boolean;
}

export interface ResultPage {
  resultIndex: number;
  name: string;
  columns: string[];
  rows: unknown[][];
  offset: number;
  limit: number;
  totalRows: number;
  filteredRows: number;
}

export interface JobEvent {
  sequence: number;
  timestamp: string;
  kind: string;
  stream?: "stdout" | "stderr";
  data: string;
}

export interface Artifact {
  name: string;
  size: number;
  downloadUrl: string;
  mediaType?: string;
  sha256?: string;
}

export class SomerApiError extends Error {
  constructor(
    public readonly status: number,
    public readonly code: string,
    message: string,
  ) {
    super(message);
    this.name = "SomerApiError";
  }
}

export class SomerClient {
  readonly baseUrl: string;
  private readonly token: string;
  private readonly fetcher: typeof fetch;

  constructor(options: SomerClientOptions) {
    this.baseUrl = options.baseUrl.replace(/\/+$/, "");
    this.token = options.token;
    this.fetcher = options.fetch ?? globalThis.fetch.bind(globalThis);
  }

  serviceInfo(): Promise<ServiceInfo> {
    return this.request("/v1/service-info", {}, false);
  }

  me(): Promise<UserInfo> {
    return this.request("/v1/me");
  }

  resourceProfiles(): Promise<ResourceProfile[]> {
    return this.request("/v1/resource-profiles");
  }

  async listJobs(filter: JobFilter = {}): Promise<Job[]> {
    const query = new URLSearchParams();
    if (filter.status) query.set("status", filter.status);
    if (filter.tag) query.set("tag", filter.tag);
    if (filter.limit !== undefined) query.set("limit", String(filter.limit));
    const suffix = query.size ? `?${query}` : "";
    const response = await this.request<{ jobs: Job[] }>(`/v1/jobs${suffix}`);
    return response.jobs;
  }

  submitJob(request: SubmitJobRequest): Promise<Job> {
    return this.request("/v1/jobs", {
      method: "POST",
      body: JSON.stringify(request),
    });
  }

  getJob(id: string): Promise<Job> {
    return this.request(`/v1/jobs/${encodeURIComponent(id)}`);
  }

  resultPage(id: string, index: number, options: ResultPageOptions = {}): Promise<ResultPage> {
    const query = new URLSearchParams();
    if (options.offset !== undefined) query.set("offset", String(options.offset));
    if (options.limit !== undefined) query.set("limit", String(options.limit));
    if (options.search) query.set("search", options.search);
    if (options.sortColumn !== undefined) query.set("sortColumn", String(options.sortColumn));
    if (options.descending !== undefined) query.set("descending", String(options.descending));
    const suffix = query.size ? `?${query}` : "";
    return this.request(`/v1/jobs/${encodeURIComponent(id)}/results/${index}${suffix}`);
  }

  cancelJob(id: string): Promise<Job> {
    return this.request(`/v1/jobs/${encodeURIComponent(id)}/cancel`, { method: "POST" });
  }

  retryJob(id: string): Promise<Job> {
    return this.request(`/v1/jobs/${encodeURIComponent(id)}/retry`, { method: "POST" });
  }

  async uploadInput(
    id: string,
    path: string,
    body: BodyInit,
    options: { offset?: number; chunkSize: number; totalSize: number },
  ): Promise<InputUpload> {
    const offset = options.offset ?? 0;
    const end = offset + options.chunkSize - 1;
    const response = await this.fetcher(
      `${this.baseUrl}/v1/jobs/${encodeURIComponent(id)}/inputs/${encodePath(path)}`,
      {
        method: "PUT",
        body,
        headers: {
          ...this.headers(),
          "content-range": `bytes ${offset}-${end}/${options.totalSize}`,
        },
      },
    );
    await this.ensureSuccess(response);
    return response.json() as Promise<InputUpload>;
  }

  finalizeInputs(id: string): Promise<Job> {
    return this.request(`/v1/jobs/${encodeURIComponent(id)}/inputs:complete`, {
      method: "POST",
    });
  }

  async artifacts(id: string): Promise<Artifact[]> {
    const response = await this.request<{ artifacts: Artifact[] }>(
      `/v1/jobs/${encodeURIComponent(id)}/artifacts`,
    );
    return response.artifacts;
  }

  async downloadArtifact(id: string, artifact: Artifact | string): Promise<Uint8Array> {
    const path = typeof artifact === "string"
      ? `/v1/jobs/${encodeURIComponent(id)}/artifacts/${encodePath(artifact)}`
      : artifact.downloadUrl;
    const url = /^https?:\/\//i.test(path) ? path : `${this.baseUrl}${path}`;
    const response = await this.fetcher(url, { headers: this.headers() });
    await this.ensureSuccess(response);
    return new Uint8Array(await response.arrayBuffer());
  }

  async downloadArtifactRange(
    id: string,
    artifact: Artifact | string,
    start = 0,
    length = 1024 * 1024,
  ): Promise<Uint8Array> {
    const path = typeof artifact === "string"
      ? `/v1/jobs/${encodeURIComponent(id)}/artifacts/${encodePath(artifact)}`
      : artifact.downloadUrl;
    const url = /^https?:\/\//i.test(path) ? path : `${this.baseUrl}${path}`;
    const response = await this.fetcher(url, {
      headers: {
        ...this.headers(),
        Range: `bytes=${Math.max(0, start)}-${Math.max(0, start) + Math.max(1, length) - 1}`,
      },
    });
    await this.ensureSuccess(response);
    return new Uint8Array(await response.arrayBuffer());
  }

  async waitForJob(
    id: string,
    onUpdate?: (job: Job) => void,
    signal?: AbortSignal,
    intervalMs = 400,
  ): Promise<Job> {
    while (true) {
      if (signal?.aborted) throw new DOMException("Aborted", "AbortError");
      const job = await this.getJob(id);
      onUpdate?.(job);
      if (isTerminal(job.status)) return job;
      await delay(intervalMs, signal);
    }
  }

  async streamEvents(
    id: string,
    onEvent: (event: JobEvent) => void,
    signal?: AbortSignal,
  ): Promise<void> {
    const response = await this.fetcher(
      `${this.baseUrl}/v1/jobs/${encodeURIComponent(id)}/events`,
      { headers: this.headers(), signal },
    );
    await this.ensureSuccess(response);
    if (!response.body) return;

    const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
    let buffer = "";
    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      buffer += value;
      const chunks = buffer.split(/\r?\n\r?\n/);
      buffer = chunks.pop() ?? "";
      for (const chunk of chunks) {
        const data = chunk
          .split(/\r?\n/)
          .filter((line) => line.startsWith("data:"))
          .map((line) => line.slice(5).trimStart())
          .join("\n");
        if (data) onEvent(JSON.parse(data) as JobEvent);
      }
    }
  }

  private async request<T>(
    path: string,
    init: RequestInit = {},
    authenticated = true,
  ): Promise<T> {
    const response = await this.fetcher(`${this.baseUrl}${path}`, {
      ...init,
      cache: init.cache ?? "no-store",
      headers: {
        "content-type": "application/json",
        ...(authenticated ? this.headers() : {}),
        ...init.headers,
      },
    });
    await this.ensureSuccess(response);
    return response.json() as Promise<T>;
  }

  private headers(): Record<string, string> {
    return { authorization: `Bearer ${this.token}` };
  }

  private async ensureSuccess(response: Response): Promise<void> {
    if (response.ok) return;
    let code = "request_failed";
    let message = `${response.status} ${response.statusText}`;
    try {
      const payload = await response.json() as { error?: string; message?: string };
      code = payload.error ?? code;
      message = payload.message ?? message;
    } catch {
      // Preserve the HTTP fallback when an intermediary returns a non-JSON response.
    }
    throw new SomerApiError(response.status, code, message);
  }
}

export function isTerminal(status: JobStatus): boolean {
  return status === "succeeded"
    || status === "failed"
    || status === "cancelled";
}

function delay(milliseconds: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    const timer = globalThis.setTimeout(resolve, milliseconds);
    signal?.addEventListener("abort", () => {
      globalThis.clearTimeout(timer);
      reject(new DOMException("Aborted", "AbortError"));
    }, { once: true });
  });
}

function encodePath(path: string): string {
  return path.split("/").map(encodeURIComponent).join("/");
}
