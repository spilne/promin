import { describe, expect, it } from "bun:test";
import {
  appendGuardrailStatus,
  guardrailStatusLabel,
  MAX_VISIBLE_GUARDRAIL_STATUSES,
} from "../guardrail-status.ts";

describe("guardrailStatusLabel", () => {
  it("formats transform and block decisions from safe fields only", () => {
    expect(
      guardrailStatusLabel({
        guardrailId: "pii",
        stage: "input",
        action: "transform",
        reason: "pii_redacted",
        metadata: { categories: "email", matchCount: 1 },
      }),
    ).toBe("Guardrail transform · pii · input · pii_redacted · categories=email · matchCount=1");
    expect(
      guardrailStatusLabel({
        guardrailId: "prompt-injection",
        stage: "input",
        action: "block",
        reason: "prompt_injection_detected",
        metadata: { matchCount: 1 },
      }),
    ).toBe("Guardrail block · prompt-injection · input · prompt_injection_detected · matchCount=1");
  });
});

describe("appendGuardrailStatus", () => {
  it("keeps a bounded tail of the newest decisions", () => {
    let statuses: Parameters<typeof appendGuardrailStatus>[0] = [];
    for (let index = 0; index < MAX_VISIBLE_GUARDRAIL_STATUSES + 5; index += 1) {
      statuses = appendGuardrailStatus(statuses, {
        guardrailId: `policy-${index}`,
        stage: "stream",
        action: "transform",
        metadata: {},
      });
    }

    expect(statuses).toHaveLength(MAX_VISIBLE_GUARDRAIL_STATUSES);
    expect(statuses[0]?.guardrailId).toBe("policy-5");
    expect(statuses.at(-1)?.guardrailId).toBe(`policy-${MAX_VISIBLE_GUARDRAIL_STATUSES + 4}`);
  });
});
