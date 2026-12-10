import type {
  Guardrail,
  GuardrailContext,
  GuardrailDecision,
  GuardrailMetadata,
  GuardrailMetadataValue,
  GuardrailObservation,
  GuardrailObservationRecorder,
  GuardrailStage,
  SafeGuardrailMetadata,
} from "./types.ts";

const MAX_REASON_CHARS = 256;
const MAX_METADATA_KEYS = 16;
const MAX_METADATA_KEY_CHARS = 64;
const MAX_METADATA_STRING_CHARS = 256;
const MAX_GUARDRAIL_ID_CHARS = 128;

function bounded(value: string, maxChars: number): string {
  return value.slice(0, maxChars);
}

function safeGuardrailId(value: string): string {
  return bounded(value.trim() || "unnamed-guardrail", MAX_GUARDRAIL_ID_CHARS);
}

function safeReason(value: string | undefined, fallback: string): string {
  return bounded(value?.trim() || fallback, MAX_REASON_CHARS);
}

function safeMetadataValue(value: unknown): GuardrailMetadataValue | undefined {
  if (value === null || typeof value === "boolean") return value;
  if (typeof value === "string") return bounded(value, MAX_METADATA_STRING_CHARS);
  if (typeof value === "number" && Number.isFinite(value)) return value;
  return undefined;
}

export function normalizeGuardrailMetadata(
  metadata: GuardrailMetadata | undefined,
): SafeGuardrailMetadata {
  if (!metadata) return {};

  const safe: SafeGuardrailMetadata = {};
  for (const [rawKey, rawValue] of Object.entries(metadata)) {
    if (Object.keys(safe).length >= MAX_METADATA_KEYS) break;
    const value = safeMetadataValue(rawValue);
    if (value === undefined) continue;
    const key = bounded(rawKey, MAX_METADATA_KEY_CHARS);
    if (!key || Object.hasOwn(safe, key)) continue;
    safe[key] = value;
  }
  return safe;
}

export class GuardrailBlockedError extends Error {
  readonly guardrailId: string;
  readonly stage: GuardrailStage;
  readonly reason: string;
  readonly metadata: SafeGuardrailMetadata;

  constructor(params: {
    guardrailId: string;
    stage: GuardrailStage;
    reason: string;
    metadata?: GuardrailMetadata;
  }) {
    const guardrailId = safeGuardrailId(params.guardrailId);
    const reason = safeReason(params.reason, "blocked_by_guardrail");
    super(`Guardrail ${guardrailId} blocked ${params.stage} content: ${reason}`);
    this.name = "GuardrailBlockedError";
    this.guardrailId = guardrailId;
    this.stage = params.stage;
    this.reason = reason;
    this.metadata = normalizeGuardrailMetadata(params.metadata);
  }
}

export class GuardrailExecutionError extends Error {
  readonly guardrailId: string;
  readonly stage: GuardrailStage;

  constructor(params: { guardrailId: string; stage: GuardrailStage }) {
    const guardrailId = safeGuardrailId(params.guardrailId);
    super(`Guardrail ${guardrailId} failed while checking ${params.stage} content.`);
    this.name = "GuardrailExecutionError";
    this.guardrailId = guardrailId;
    this.stage = params.stage;
  }
}

export interface ExecuteGuardrailsParams<T> {
  value: T;
  stage: GuardrailStage;
  guardrails: readonly Guardrail<T>[];
  context: GuardrailContext;
  onObservation?: GuardrailObservationRecorder;
  /** Test seam for deterministic duration measurements. */
  now?: () => number;
}

export async function executeGuardrails<T>(params: ExecuteGuardrailsParams<T>): Promise<T> {
  const now = params.now ?? Date.now;
  let current = params.value;

  for (const guardrail of params.guardrails) {
    if (guardrail.stage !== params.stage) continue;

    const guardrailId = safeGuardrailId(guardrail.id);
    const startedAt = now();
    let decision: GuardrailDecision<T>;
    try {
      decision = await guardrail.evaluate(current, params.context);
    } catch {
      const errorMode = guardrail.onError ?? "block";
      await record(params.onObservation, {
        guardrailId,
        stage: params.stage,
        action: "error",
        startedAt,
        durationMs: elapsed(now, startedAt),
        reason: "guardrail_evaluation_failed",
        metadata: {},
        errorMode,
      });
      if (errorMode === "allow") continue;
      throw new GuardrailExecutionError({ guardrailId, stage: params.stage });
    }

    if (decision.action === "allow") {
      if (guardrail.recordAllows) {
        await record(params.onObservation, {
          guardrailId,
          stage: params.stage,
          action: "allow",
          startedAt,
          durationMs: elapsed(now, startedAt),
          metadata: normalizeGuardrailMetadata(decision.metadata),
        });
      }
      continue;
    }

    if (decision.action === "transform") {
      current = decision.value;
      await record(params.onObservation, {
        guardrailId,
        stage: params.stage,
        action: "transform",
        startedAt,
        durationMs: elapsed(now, startedAt),
        reason: decision.reason ? safeReason(decision.reason, "content_transformed") : undefined,
        metadata: normalizeGuardrailMetadata(decision.metadata),
      });
      continue;
    }

    const error = new GuardrailBlockedError({
      guardrailId,
      stage: params.stage,
      reason: decision.reason,
      metadata: decision.metadata,
    });
    await record(params.onObservation, {
      guardrailId,
      stage: params.stage,
      action: "block",
      startedAt,
      durationMs: elapsed(now, startedAt),
      reason: error.reason,
      metadata: error.metadata,
    });
    throw error;
  }

  return current;
}

function elapsed(now: () => number, startedAt: number): number {
  return Math.max(0, now() - startedAt);
}

async function record(
  recorder: GuardrailObservationRecorder | undefined,
  observation: GuardrailObservation,
): Promise<void> {
  await recorder?.(observation);
}
