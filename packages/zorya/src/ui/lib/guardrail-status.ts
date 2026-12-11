import type { GuardrailStatus } from "../api/client.ts";

export const MAX_VISIBLE_GUARDRAIL_STATUSES = 50;

/** Append one status while bounding per-turn dashboard memory and DOM rows. */
export function appendGuardrailStatus(
  current: ReadonlyArray<GuardrailStatus>,
  status: GuardrailStatus,
): GuardrailStatus[] {
  const next = [...current, status];
  return next.length <= MAX_VISIBLE_GUARDRAIL_STATUSES
    ? next
    : next.slice(-MAX_VISIBLE_GUARDRAIL_STATUSES);
}

/** Compact, content-free operator label for a guardrail decision. */
export function guardrailStatusLabel(status: GuardrailStatus): string {
  const parts = [`Guardrail ${status.action}`, status.guardrailId, status.stage];
  if (status.reason) parts.push(status.reason);
  for (const [key, value] of Object.entries(status.metadata)) {
    parts.push(`${key}=${String(value)}`);
  }
  return parts.join(" · ");
}
