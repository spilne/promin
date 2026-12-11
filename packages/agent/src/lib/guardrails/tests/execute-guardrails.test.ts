import { describe, expect, it } from "bun:test";
import {
  GuardrailBlockedError,
  GuardrailExecutionError,
  executeGuardrails,
} from "../execute-guardrails.ts";
import type { Guardrail, GuardrailObservation } from "../types.ts";

const context = {
  step: 2,
  turn: 0,
  workflowId: "turn-1",
  isReplay: false,
} as const;

describe("executeGuardrails", () => {
  it("chains matching transforms in declaration order", async () => {
    const seen: string[] = [];
    const guardrails: Guardrail<string>[] = [
      {
        id: "trim",
        stage: "stream",
        evaluate: (value, ctx) => {
          seen.push(`${value}:${ctx.step}`);
          return { action: "transform", value: value.trim() };
        },
      },
      {
        id: "upper",
        stage: "stream",
        evaluate: async (value) => {
          seen.push(value);
          return { action: "transform", value: value.toUpperCase() };
        },
      },
      {
        id: "wrong-stage",
        stage: "output",
        evaluate: () => {
          throw new Error("must not run");
        },
      },
    ];

    const result = await executeGuardrails({
      value: " hello ",
      stage: "stream",
      guardrails,
      context,
    });

    expect(result).toBe("HELLO");
    expect(seen).toEqual([" hello :2", "hello"]);
  });

  it("stops at the first block and exposes no inspected value", async () => {
    let afterBlock = 0;
    const observations: GuardrailObservation[] = [];
    const secret = "card 4242 4242 4242 4242";
    const guardrails: Guardrail<string>[] = [
      {
        id: "payment-card",
        stage: "input",
        evaluate: () => ({
          action: "block",
          reason: "payment_card_detected",
          metadata: { category: "financial" },
        }),
      },
      {
        id: "later",
        stage: "input",
        evaluate: () => {
          afterBlock += 1;
          return { action: "allow" };
        },
      },
    ];

    let caught: unknown;
    try {
      await executeGuardrails({
        value: secret,
        stage: "input",
        guardrails,
        context,
        onObservation: (observation) => {
          observations.push(observation);
        },
      });
    } catch (error) {
      caught = error;
    }

    expect(caught).toBeInstanceOf(GuardrailBlockedError);
    expect(caught).toMatchObject({
      guardrailId: "payment-card",
      stage: "input",
      reason: "payment_card_detected",
      metadata: { category: "financial" },
    });
    expect(String(caught)).not.toContain(secret);
    expect(JSON.stringify(observations)).not.toContain(secret);
    expect(afterBlock).toBe(0);
  });

  it("fails closed with a content-free execution error by default", async () => {
    const observations: GuardrailObservation[] = [];
    const secret = "private input";
    const guardrail: Guardrail<string> = {
      id: "broken-policy",
      stage: "input",
      evaluate: () => {
        throw new Error(`could not inspect ${secret}`);
      },
    };

    let caught: unknown;
    try {
      await executeGuardrails({
        value: secret,
        stage: "input",
        guardrails: [guardrail],
        context,
        onObservation: (observation) => {
          observations.push(observation);
        },
      });
    } catch (error) {
      caught = error;
    }

    expect(caught).toBeInstanceOf(GuardrailExecutionError);
    expect(caught).toMatchObject({ guardrailId: "broken-policy", stage: "input" });
    expect(String(caught)).not.toContain(secret);
    expect(JSON.stringify(observations)).not.toContain(secret);
    expect(observations).toEqual([
      expect.objectContaining({
        guardrailId: "broken-policy",
        stage: "input",
        action: "error",
        errorMode: "block",
      }),
    ]);
  });

  it("records an explicit fail-open error and continues", async () => {
    const observations: GuardrailObservation[] = [];
    const guardrails: Guardrail<string>[] = [
      {
        id: "optional-check",
        stage: "output",
        onError: "allow",
        evaluate: async () => {
          throw new Error("classifier offline");
        },
      },
      {
        id: "suffix",
        stage: "output",
        evaluate: (value) => ({ action: "transform", value: `${value}!` }),
      },
    ];

    expect(
      await executeGuardrails({
        value: "ok",
        stage: "output",
        guardrails,
        context,
        onObservation: (observation) => {
          observations.push(observation);
        },
      }),
    ).toBe("ok!");
    expect(observations[0]).toMatchObject({
      guardrailId: "optional-check",
      action: "error",
      errorMode: "allow",
    });
  });

  it("suppresses allow observations unless the guardrail opts in", async () => {
    const observations: GuardrailObservation[] = [];
    const guardrails: Guardrail<string>[] = [
      { id: "quiet", stage: "input", evaluate: () => ({ action: "allow" }) },
      {
        id: "visible",
        stage: "input",
        recordAllows: true,
        evaluate: () => ({ action: "allow", metadata: { classifier: "local" } }),
      },
    ];

    await executeGuardrails({
      value: "hello",
      stage: "input",
      guardrails,
      context,
      onObservation: (observation) => {
        observations.push(observation);
      },
    });

    expect(observations).toEqual([
      expect.objectContaining({
        guardrailId: "visible",
        action: "allow",
        metadata: { classifier: "local" },
      }),
    ]);
  });

  it("bounds reasons and metadata to JSON-safe scalar values", async () => {
    const observations: GuardrailObservation[] = [];
    const metadata: Record<string, unknown> = {
      short: "ok",
      long: "x".repeat(400),
      finite: 42,
      infinite: Number.POSITIVE_INFINITY,
      bool: true,
      nil: null,
      nested: { raw: "secret" },
      missing: undefined,
    };
    for (let index = 0; index < 20; index += 1) metadata[`extra-${index}`] = index;

    await executeGuardrails({
      value: "hello",
      stage: "input",
      guardrails: [
        {
          id: "bounded",
          stage: "input",
          evaluate: () => ({
            action: "transform",
            value: "safe",
            reason: "r".repeat(400),
            metadata,
          }),
        },
      ],
      context,
      onObservation: (observation) => {
        observations.push(observation);
      },
    });

    const [observation] = observations;
    expect(observation?.reason?.length).toBe(256);
    expect(Object.keys(observation?.metadata ?? {})).toHaveLength(16);
    expect(observation?.metadata.long).toHaveLength(256);
    expect(observation?.metadata).not.toHaveProperty("nested");
    expect(observation?.metadata).not.toHaveProperty("infinite");
    expect(() => JSON.stringify(observation)).not.toThrow();
  });
});
