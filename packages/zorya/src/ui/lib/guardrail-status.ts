import type { GuardrailStatus } from "../api/client.ts";

/** Compact, content-free operator label for a guardrail decision. */
export function guardrailStatusLabel(status: GuardrailStatus): string {
  const parts = [`Guardrail ${status.action}`, status.guardrailId, status.stage];
  if (status.reason) parts.push(status.reason);
  for (const [key, value] of Object.entries(status.metadata)) {
    parts.push(`${key}=${String(value)}`);
  }
  return parts.join(" · ");
}
