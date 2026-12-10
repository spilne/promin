import { describe, expect, it } from "bun:test";
import { guardrailStatusLabel } from "../guardrail-status.ts";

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
