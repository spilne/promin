import type { LLMResponse } from "../llm-provider.ts";
import type { Message } from "../message.ts";

export type GuardrailStage = "input" | "stream" | "output";

export type GuardrailAction = "allow" | "transform" | "block";
export type GuardrailObservationAction = GuardrailAction | "error";
export type GuardrailErrorMode = "block" | "allow";

export type GuardrailMetadataValue = string | number | boolean | null;
export type GuardrailMetadata = Record<string, unknown>;
/**
 * Bounded, JSON-safe operator metadata. String values are public telemetry:
 * policy authors must not copy inspected content or secrets into them.
 */
export type SafeGuardrailMetadata = Record<string, GuardrailMetadataValue>;

export interface GuardrailContext {
  /** Zero-based model-call index within the current turn. */
  step: number;
  /** Turn index — currently always zero for one engine workflow turn. */
  turn: number;
  workflowId: string;
  /** Whether the workflow body is running over pre-existing journal entries. */
  isReplay: boolean;
}

export type GuardrailDecision<T> =
  | {
      action: "allow";
      metadata?: GuardrailMetadata;
    }
  | {
      action: "transform";
      value: T;
      /** Public operator code/message. Never copy the inspected value here. */
      reason?: string;
      /** Public telemetry. Never copy inspected content or secrets here. */
      metadata?: GuardrailMetadata;
    }
  | {
      action: "block";
      /** Public operator code/message. Never copy the inspected value here. */
      reason: string;
      /** Public telemetry. Never copy inspected content or secrets here. */
      metadata?: GuardrailMetadata;
    };

export interface Guardrail<T> {
  /** Stable, operator-visible policy identifier. */
  id: string;
  stage: GuardrailStage;
  evaluate: (
    value: T,
    context: GuardrailContext,
  ) => GuardrailDecision<T> | Promise<GuardrailDecision<T>>;
  /** Policy exceptions stop the call unless fail-open is explicitly selected. */
  onError?: GuardrailErrorMode;
  /** Successful allows are quiet by default to keep event streams compact. */
  recordAllows?: boolean;
}

/** Policies applied around every model call of an agent turn. */
export interface AgentGuardrailsConfig {
  /** Runs after `beforeLLM` processors and before the provider sees messages. */
  input?: ReadonlyArray<Guardrail<Message[]>>;
  /** Runs on each text delta before callbacks and event subscribers see it. */
  stream?: ReadonlyArray<Guardrail<string>>;
  /** Runs after `afterLLM` processors and before the response enters history. */
  output?: ReadonlyArray<Guardrail<LLMResponse>>;
}

export interface GuardrailObservation {
  guardrailId: string;
  stage: GuardrailStage;
  action: GuardrailObservationAction;
  startedAt: number;
  durationMs: number;
  reason?: string;
  metadata: SafeGuardrailMetadata;
  /** Present only when `action` is `error`. */
  errorMode?: GuardrailErrorMode;
}

export type GuardrailObservationRecorder = (
  observation: GuardrailObservation,
) => void | Promise<void>;
