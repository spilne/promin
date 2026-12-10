import type { ContainerResult, ContainerRuntime, ContainerSpec } from "./container-runtime.ts";

export type SandboxLifecycle =
  | "requested"
  | "started"
  | "completed"
  | "failed"
  | "cancelled"
  | "expired"
  | "destroyed";

export interface SandboxAuditEvent {
  at: string;
  event: SandboxLifecycle;
  namespace: string;
  sessionId: string;
  image: string;
  durationMs?: number;
  exitCode?: number;
}

export interface SandboxRequest {
  namespace: string;
  sessionId: string;
  image: string;
  command: string[];
  input: string;
  env?: Record<string, string>;
  memoryLimit: string;
  cpuLimit: string;
  ephemeralStorageLimit: string;
  pidsLimit?: number;
  ttlMs: number;
}

export interface SandboxSessionCredential {
  endpoint: string;
  token: string;
}

export interface SandboxRunnerConfig {
  runtime: ContainerRuntime;
  maxConcurrentPerNamespace?: number;
  maxTtlMs?: number;
  issueCredential?: (
    request: Pick<SandboxRequest, "namespace" | "sessionId">,
  ) => Promise<SandboxSessionCredential>;
  audit?: (event: SandboxAuditEvent) => void | Promise<void>;
  /** Only for local development. Production refuses non-sandbox runtimes. */
  allowContainerBoundary?: boolean;
  /** Only for local development. Production requires digest-pinned images. */
  allowMutableImages?: boolean;
}

export class SandboxRunner {
  private readonly active = new Map<string, number>();
  private readonly sessions = new Set<string>();
  private readonly maxConcurrent: number;
  private readonly maxTtlMs: number;

  constructor(private readonly config: SandboxRunnerConfig) {
    if (config.runtime.isolation !== "sandbox" && !config.allowContainerBoundary) {
      throw new Error("SandboxRunner requires a VM-grade sandbox runtime");
    }
    this.maxConcurrent = config.maxConcurrentPerNamespace ?? 4;
    this.maxTtlMs = config.maxTtlMs ?? 15 * 60_000;
  }

  async run(request: SandboxRequest, signal?: AbortSignal): Promise<ContainerResult> {
    this.validate(request);
    const key = `${request.namespace}\0${request.sessionId}`;
    if (this.sessions.has(key)) throw new Error("Sandbox session IDs cannot be replayed");
    const active = this.active.get(request.namespace) ?? 0;
    if (active >= this.maxConcurrent)
      throw new Error(`Sandbox quota exceeded for namespace ${request.namespace}`);
    this.sessions.add(key);
    this.active.set(request.namespace, active + 1);
    const startedAt = Date.now();
    await this.emit("requested", request);
    const controller = new AbortController();
    let expired = false;
    let cancelled = false;
    const onAbort = () => {
      cancelled = true;
      controller.abort(signal?.reason);
    };
    signal?.addEventListener("abort", onAbort, { once: true });
    if (signal?.aborted) onAbort();
    const timer = setTimeout(() => {
      expired = true;
      controller.abort(new Error("Sandbox TTL expired"));
    }, request.ttlMs);
    try {
      const credential = await this.config.issueCredential?.({
        namespace: request.namespace,
        sessionId: request.sessionId,
      });
      const env = { ...request.env };
      if (credential) {
        env.PROMIN_SESSION_ENDPOINT = credential.endpoint;
        env.PROMIN_SESSION_TOKEN = credential.token;
      }
      await this.emit("started", request);
      const spec: ContainerSpec = {
        image: request.image,
        command: request.command,
        env,
        memoryLimit: request.memoryLimit,
        cpuLimit: request.cpuLimit,
        ephemeralStorageLimit: request.ephemeralStorageLimit,
        pidsLimit: request.pidsLimit ?? 128,
        timeoutMs: request.ttlMs,
      };
      const result = await this.config.runtime.run({
        spec,
        input: request.input,
        stepName: request.sessionId,
        workflowId: request.namespace,
        signal: controller.signal,
      });
      const event: SandboxLifecycle = expired
        ? "expired"
        : cancelled
          ? "cancelled"
          : result.exitCode === 0
            ? "completed"
            : "failed";
      await this.emit(event, request, {
        durationMs: Date.now() - startedAt,
        exitCode: result.exitCode,
      });
      return result;
    } catch (error) {
      await this.emit(expired ? "expired" : cancelled ? "cancelled" : "failed", request, {
        durationMs: Date.now() - startedAt,
      });
      throw error;
    } finally {
      clearTimeout(timer);
      signal?.removeEventListener("abort", onAbort);
      this.active.set(
        request.namespace,
        Math.max(0, (this.active.get(request.namespace) ?? 1) - 1),
      );
      await this.emit("destroyed", request, { durationMs: Date.now() - startedAt });
    }
  }

  private validate(request: SandboxRequest): void {
    if (!request.namespace || !request.sessionId || request.command.length === 0)
      throw new Error("Invalid sandbox request");
    if (!this.config.allowMutableImages && !/@sha256:[a-f0-9]{64}$/i.test(request.image)) {
      throw new Error("Sandbox images must be pinned by sha256 digest");
    }
    if (
      !Number.isSafeInteger(request.ttlMs) ||
      request.ttlMs < 1 ||
      request.ttlMs > this.maxTtlMs
    ) {
      throw new Error(`Sandbox TTL must be between 1 and ${this.maxTtlMs}ms`);
    }
  }

  private async emit(
    event: SandboxLifecycle,
    request: SandboxRequest,
    extra?: Pick<SandboxAuditEvent, "durationMs" | "exitCode">,
  ): Promise<void> {
    await this.config.audit?.({
      at: new Date().toISOString(),
      event,
      namespace: request.namespace,
      sessionId: request.sessionId,
      image: request.image,
      ...extra,
    });
  }
}

export function createSandboxRunnerFetchHandler(params: {
  runner: SandboxRunner;
  authenticate: (request: Request) => boolean | Promise<boolean>;
  maxBodyBytes?: number;
}): (request: Request) => Promise<Response> {
  const maxBodyBytes = params.maxBodyBytes ?? 1_048_576;
  return async (request) => {
    const url = new URL(request.url);
    if (request.method === "GET" && url.pathname === "/health") return Response.json({ ok: true });
    if (request.method !== "POST" || url.pathname !== "/v1/sandboxes/run")
      return new Response("Not found", { status: 404 });
    if (!(await params.authenticate(request))) return new Response("Unauthorized", { status: 401 });
    const declared = Number(request.headers.get("content-length") ?? "0");
    if (declared > maxBodyBytes) return new Response("Request too large", { status: 413 });
    const bytes = await request.arrayBuffer();
    if (bytes.byteLength > maxBodyBytes) return new Response("Request too large", { status: 413 });
    try {
      const payload = JSON.parse(new TextDecoder().decode(bytes)) as SandboxRequest;
      const result = await params.runner.run(payload, request.signal);
      return Response.json(result);
    } catch (error) {
      return Response.json(
        { error: error instanceof Error ? error.message : "Sandbox failed" },
        { status: 400 },
      );
    }
  };
}
