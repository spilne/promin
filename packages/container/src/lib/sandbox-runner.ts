import { createHash } from "node:crypto";
import type { ContainerResult, ContainerRuntime, ContainerSpec } from "./container-runtime.ts";
import {
  InMemorySandboxCoordinator,
  type SandboxCoordinator,
  type SandboxReservation,
} from "./sandbox-coordinator.ts";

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
  /** Shared admission coordinator. Production should always supply a durable implementation. */
  coordinator?: SandboxCoordinator;
  maxConcurrentPerNamespace?: number;
  maxTtlMs?: number;
  maxReplayEntries?: number;
  /** Duplicate-suppression window. This is not durable idempotency. Default: 24 hours. */
  replayTtlMs?: number;
  /** Extra time before a crashed execution releases quota. Default: 60 seconds. */
  leaseCleanupMarginMs?: number;
  maxMemoryBytes?: number;
  maxCpuMillicores?: number;
  maxEphemeralStorageBytes?: number;
  maxPids?: number;
  maxCommandArgs?: number;
  maxEnvVars?: number;
  maxInputBytes?: number;
  now?: () => number;
  issueCredential?: (
    request: Pick<SandboxRequest, "namespace" | "sessionId">,
    signal?: AbortSignal,
  ) => Promise<SandboxSessionCredential>;
  audit?: (event: SandboxAuditEvent) => void | Promise<void>;
  /** Only for local development. Production refuses non-sandbox runtimes. */
  allowContainerBoundary?: boolean;
  /** Only for local development. Production requires digest-pinned images. */
  allowMutableImages?: boolean;
}

export class SandboxRunner {
  private readonly coordinator: SandboxCoordinator;
  private readonly maxConcurrent: number;
  private readonly maxTtlMs: number;
  private readonly replayTtlMs: number;
  private readonly leaseCleanupMarginMs: number;
  private readonly now: () => number;

  constructor(private readonly config: SandboxRunnerConfig) {
    if (config.runtime.isolation !== "sandbox" && !config.allowContainerBoundary) {
      throw new Error("SandboxRunner requires a VM-grade sandbox runtime");
    }
    this.maxConcurrent = positiveSafeInteger(
      config.maxConcurrentPerNamespace ?? 4,
      "maximum concurrent sandboxes",
    );
    this.maxTtlMs = positiveSafeInteger(config.maxTtlMs ?? 15 * 60_000, "maximum TTL");
    this.replayTtlMs = positiveSafeInteger(config.replayTtlMs ?? 24 * 60 * 60_000, "replay TTL");
    this.leaseCleanupMarginMs = nonNegativeSafeInteger(
      config.leaseCleanupMarginMs ?? 60_000,
      "lease cleanup margin",
    );
    positiveSafeInteger(this.maxTtlMs + this.leaseCleanupMarginMs, "active lease TTL");
    const maxReplayEntries =
      config.maxReplayEntries === undefined
        ? undefined
        : nonNegativeSafeInteger(config.maxReplayEntries, "maximum replay entries");
    this.now = config.now ?? Date.now;
    this.coordinator =
      config.coordinator ??
      new InMemorySandboxCoordinator({
        maxEntries: maxReplayEntries,
        now: this.now,
      });
  }

  async run(request: SandboxRequest, signal?: AbortSignal): Promise<ContainerResult> {
    try {
      this.validate(request);
    } catch (error) {
      throw new SandboxValidationError(
        error instanceof Error ? error.message : "Invalid sandbox request",
      );
    }
    request = snapshotSandboxRequest(request);
    const leaseToken = crypto.randomUUID();
    const reservation = await this.coordinator.reserve({
      namespace: request.namespace,
      sessionId: request.sessionId,
      requestHash: sandboxRequestHash(request),
      leaseToken,
      maxConcurrent: this.maxConcurrent,
      activeTtlMs: request.ttlMs + this.leaseCleanupMarginMs,
      replayTtlMs: this.replayTtlMs,
    });
    requireAcquired(reservation, request.namespace);
    const startedAt = this.now();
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
      await this.emit("requested", request);
      const credential = await this.config.issueCredential?.(
        {
          namespace: request.namespace,
          sessionId: request.sessionId,
        },
        controller.signal,
      );
      if (controller.signal.aborted)
        throw controller.signal.reason ?? new Error("Sandbox cancelled");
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
      const runtimeResult = await this.config.runtime.run({
        spec,
        input: request.input,
        stepName: request.sessionId,
        workflowId: request.namespace,
        signal: controller.signal,
      });
      const result = controller.signal.aborted
        ? {
            exitCode: -1,
            stdout: runtimeResult.stdout,
            stderr: expired ? "Sandbox TTL expired" : "Sandbox cancelled",
            durationMs: runtimeResult.durationMs,
          }
        : runtimeResult;
      const event: SandboxLifecycle = expired
        ? "expired"
        : cancelled
          ? "cancelled"
          : result.exitCode === 0
            ? "completed"
            : "failed";
      await this.emit(event, request, {
        durationMs: this.now() - startedAt,
        exitCode: result.exitCode,
      });
      return result;
    } catch (error) {
      await this.emit(expired ? "expired" : cancelled ? "cancelled" : "failed", request, {
        durationMs: this.now() - startedAt,
      });
      throw error;
    } finally {
      clearTimeout(timer);
      signal?.removeEventListener("abort", onAbort);
      try {
        await this.emit("destroyed", request, {
          durationMs: this.now() - startedAt,
        });
      } finally {
        await this.coordinator.settle({
          namespace: request.namespace,
          sessionId: request.sessionId,
          leaseToken,
        });
      }
    }
  }

  private validate(request: SandboxRequest): void {
    if (
      typeof request.namespace !== "string" ||
      request.namespace.length === 0 ||
      request.namespace.length > 256 ||
      typeof request.sessionId !== "string" ||
      request.sessionId.length === 0 ||
      request.sessionId.length > 256 ||
      typeof request.image !== "string" ||
      request.image.length > 2_048 ||
      !Array.isArray(request.command) ||
      request.command.length === 0 ||
      request.command.some((argument) => typeof argument !== "string" || argument.length > 4_096) ||
      typeof request.input !== "string"
    )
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
    requireLimit(
      "memory",
      parseByteQuantity(request.memoryLimit),
      this.config.maxMemoryBytes ?? 2 * 1024 ** 3,
    );
    requireLimit(
      "ephemeral storage",
      parseByteQuantity(request.ephemeralStorageLimit),
      this.config.maxEphemeralStorageBytes ?? 10 * 1024 ** 3,
    );
    requireLimit(
      "CPU",
      parseCpuMillicores(request.cpuLimit),
      this.config.maxCpuMillicores ?? 2_000,
    );
    const pids = request.pidsLimit ?? 128;
    if (!Number.isSafeInteger(pids) || pids < 1 || pids > (this.config.maxPids ?? 256)) {
      throw new Error(`Sandbox process limit must be between 1 and ${this.config.maxPids ?? 256}`);
    }
    if (request.command.length > (this.config.maxCommandArgs ?? 64)) {
      throw new Error("Sandbox command has too many arguments");
    }
    if (
      request.env !== undefined &&
      (typeof request.env !== "object" ||
        request.env === null ||
        Array.isArray(request.env) ||
        Object.entries(request.env).some(
          ([name, value]) =>
            !/^[A-Za-z_][A-Za-z0-9_]*$/.test(name) ||
            typeof value !== "string" ||
            value.length > 16_384,
        ))
    ) {
      throw new Error("Sandbox environment is invalid");
    }
    if (Object.keys(request.env ?? {}).length > (this.config.maxEnvVars ?? 64)) {
      throw new Error("Sandbox environment has too many variables");
    }
    if (Buffer.byteLength(request.input, "utf8") > (this.config.maxInputBytes ?? 1_048_576)) {
      throw new Error("Sandbox input is too large");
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

export type SandboxAdmissionCode = "duplicate" | "mismatch" | "quota" | "ledger_full";

export class SandboxAdmissionError extends Error {
  constructor(
    readonly code: SandboxAdmissionCode,
    message: string,
  ) {
    super(message);
    this.name = "SandboxAdmissionError";
  }
}

export class SandboxValidationError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "SandboxValidationError";
  }
}

function requireAcquired(reservation: SandboxReservation, namespace: string): void {
  switch (reservation.outcome) {
    case "acquired":
      return;
    case "duplicate":
      throw new SandboxAdmissionError(
        "duplicate",
        "Sandbox session ID was already used inside the replay window",
      );
    case "mismatch":
      throw new SandboxAdmissionError(
        "mismatch",
        "Sandbox session ID was already used for a different request",
      );
    case "quota":
      throw new SandboxAdmissionError("quota", `Sandbox quota exceeded for namespace ${namespace}`);
    case "ledger_full":
      throw new SandboxAdmissionError("ledger_full", "Sandbox replay ledger is full");
  }
}

function sandboxRequestHash(request: SandboxRequest): string {
  const canonical = {
    namespace: request.namespace,
    sessionId: request.sessionId,
    image: request.image,
    command: request.command,
    input: request.input,
    env: Object.entries(request.env ?? {}).sort(([left], [right]) =>
      compareCodePoints(left, right),
    ),
    memoryLimit: request.memoryLimit,
    cpuLimit: request.cpuLimit,
    ephemeralStorageLimit: request.ephemeralStorageLimit,
    pidsLimit: request.pidsLimit ?? 128,
    ttlMs: request.ttlMs,
  };
  return createHash("sha256").update(JSON.stringify(canonical)).digest("hex");
}

function snapshotSandboxRequest(request: SandboxRequest): SandboxRequest {
  return {
    ...request,
    command: [...request.command],
    env: request.env === undefined ? undefined : { ...request.env },
  };
}

function compareCodePoints(left: string, right: string): number {
  return left < right ? -1 : left > right ? 1 : 0;
}

function positiveSafeInteger(value: number, label: string): number {
  if (!Number.isSafeInteger(value) || value < 1) {
    throw new TypeError(`SandboxRunner ${label} must be a positive safe integer`);
  }
  return value;
}

function nonNegativeSafeInteger(value: number, label: string): number {
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new TypeError(`SandboxRunner ${label} must be a non-negative safe integer`);
  }
  return value;
}

function parseByteQuantity(value: string): number | undefined {
  if (typeof value !== "string") return undefined;
  const match = /^(\d+(?:\.\d+)?)(Ki|Mi|Gi|Ti|k|m|g|t|K|M|G|T)?$/.exec(value.trim());
  if (!match) return undefined;
  const amount = Number(match[1]);
  const unit = match[2] ?? "";
  const factors: Record<string, number> = {
    "": 1,
    Ki: 1024,
    Mi: 1024 ** 2,
    Gi: 1024 ** 3,
    Ti: 1024 ** 4,
    k: 1_000,
    K: 1_000,
    m: 1_000_000,
    M: 1_000_000,
    g: 1_000_000_000,
    G: 1_000_000_000,
    t: 1_000_000_000_000,
    T: 1_000_000_000_000,
  };
  const bytes = amount * factors[unit]!;
  return Number.isSafeInteger(bytes) && bytes > 0 ? bytes : undefined;
}

function parseCpuMillicores(value: string): number | undefined {
  if (typeof value !== "string") return undefined;
  const match = /^(\d+(?:\.\d+)?)(m)?$/.exec(value.trim());
  if (!match) return undefined;
  const amount = Number(match[1]);
  const millicores = match[2] ? amount : amount * 1_000;
  return Number.isFinite(millicores) && millicores > 0 ? millicores : undefined;
}

function requireLimit(name: string, value: number | undefined, maximum: number): void {
  if (value === undefined || value > maximum) {
    throw new Error(`Sandbox ${name} limit is invalid or exceeds ${maximum}`);
  }
}

export function createSandboxRunnerFetchHandler(params: {
  runner: SandboxRunner;
  authenticate: (request: Request) => boolean | Promise<boolean>;
  maxBodyBytes?: number;
  reportUnexpectedError?: (error: unknown, requestId: string) => void;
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
    let payload: SandboxRequest;
    try {
      payload = JSON.parse(new TextDecoder().decode(bytes)) as SandboxRequest;
    } catch {
      return Response.json({ error: "invalid_sandbox_request" }, { status: 400 });
    }
    try {
      const result = await params.runner.run(payload, request.signal);
      return Response.json(result);
    } catch (error) {
      if (error instanceof SandboxValidationError) {
        return Response.json(
          { error: "invalid_sandbox_request", message: error.message },
          { status: 400 },
        );
      }
      if (error instanceof SandboxAdmissionError) {
        const mapped = admissionResponse(error.code);
        return Response.json({ error: mapped.error }, { status: mapped.status });
      }
      const requestId = crypto.randomUUID();
      (params.reportUnexpectedError ?? defaultUnexpectedErrorReporter)(error, requestId);
      return Response.json({ error: "sandbox_unavailable", requestId }, { status: 503 });
    }
  };
}

function defaultUnexpectedErrorReporter(error: unknown, requestId: string): void {
  console.error(`[sandbox-runner] request failed requestId=${requestId}`, error);
}

function admissionResponse(code: SandboxAdmissionCode): { error: string; status: number } {
  switch (code) {
    case "duplicate":
      return { error: "sandbox_session_reused", status: 409 };
    case "mismatch":
      return { error: "sandbox_session_mismatch", status: 409 };
    case "quota":
      return { error: "sandbox_quota_exceeded", status: 429 };
    case "ledger_full":
      return { error: "sandbox_unavailable", status: 503 };
  }
}
