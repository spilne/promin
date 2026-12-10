// ---------------------------------------------------------------------------
// executeToolCall — what a tool hands back.
//
//   - `outputSchema` validates the output; the model reads the parsed value,
//     so a schema also trims fields the model does not need.
//   - Output that fails the schema is an error result that says the tool ran.
//   - `ToolConflictError` becomes one uniform "conflict" result carrying the
//     current state, so the model can re-read and propose again.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { z } from "zod";
import { executeToolCall } from "../agent-shared.ts";
import { ToolConflictError, tool } from "../tool.ts";

const call = { id: "call-1", name: "t", input: {} };

describe("tool output schema", () => {
  it("gives the model the parsed output, without undeclared fields", async () => {
    const seen: unknown[] = [];
    const result = await executeToolCall({
      call,
      tool: tool({
        name: "t",
        description: "t",
        parameters: z.object({}),
        outputSchema: z.object({ ref: z.string(), status: z.string() }),
        execute: async () => ({ ref: "J-1", status: "open", internalNotes: "secret" }),
      }),
      onResult: (_call, output) => seen.push(output),
    });

    expect(result.isError).toBeUndefined();
    expect(JSON.parse(result.content)).toEqual({ ref: "J-1", status: "open" });
    expect(seen).toEqual([{ ref: "J-1", status: "open" }]);
  });

  it("reports output that fails the schema as an error that says the tool ran", async () => {
    const affected: string[][] = [];
    const result = await executeToolCall({
      call,
      tool: tool({
        name: "t",
        description: "t",
        parameters: z.object({}),
        outputSchema: z.object({ ref: z.string() }),
        affects: ["jobs"],
        execute: async () => ({ ref: 7 }) as unknown as { ref: string },
      }),
      onAffects: (names) => affected.push([...names]),
    });

    expect(result.isError).toBe(true);
    expect(result.content).toContain("The tool ran, but its output did not match its schema");
    expect(result.content).toContain("ref");
    // It ran, so what it declares as changed is still reported.
    expect(affected).toEqual([["jobs"]]);
  });
});

describe("ToolConflictError", () => {
  it("becomes a conflict result with the current state", async () => {
    const result = await executeToolCall({
      call,
      tool: tool({
        name: "t",
        description: "t",
        parameters: z.object({}),
        execute: async (): Promise<string> => {
          throw new ToolConflictError({
            message: "job J-1 was changed by someone else",
            current: { status: "resolved", version: 4 },
          });
        },
      }),
    });

    expect(result.isError).toBe(true);
    expect(result.content).toBe(
      "Conflict: job J-1 was changed by someone else. The change was not applied.\n" +
        'Current state: {"status":"resolved","version":4}\n' +
        "Use the current state to decide what to do next.",
    );
    expect(result.metadata).toEqual({ conflict: true });
  });

  it("works without a current state", async () => {
    const result = await executeToolCall({
      call,
      tool: tool({
        name: "t",
        description: "t",
        parameters: z.object({}),
        execute: async (): Promise<string> => {
          throw new ToolConflictError({ message: "already closed" });
        },
      }),
    });

    expect(result.content).toBe(
      "Conflict: already closed. The change was not applied.\n" +
        "Read the current state again before proposing it again.",
    );
  });
});
