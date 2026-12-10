import type {
  Guardrail,
  GuardrailContext,
  GuardrailDecision,
  GuardrailErrorMode,
  GuardrailStage,
} from "./types.ts";

export interface ModerationGuardrailOptions<T> {
  id?: string;
  stage: GuardrailStage;
  moderate: (
    value: T,
    context: GuardrailContext,
  ) => GuardrailDecision<T> | Promise<GuardrailDecision<T>>;
  onError?: GuardrailErrorMode;
  recordAllows?: boolean;
}

/** Wrap a host-owned moderation classifier without adding a provider dependency. */
export function moderationGuardrail<T>(options: ModerationGuardrailOptions<T>): Guardrail<T> {
  return {
    id: options.id ?? "moderation",
    stage: options.stage,
    evaluate: options.moderate,
    ...(options.onError !== undefined && { onError: options.onError }),
    ...(options.recordAllows !== undefined && { recordAllows: options.recordAllows }),
  };
}
