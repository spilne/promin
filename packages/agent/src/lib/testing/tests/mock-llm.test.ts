import { expect, test } from "bun:test";
import { streamingMockLLM } from "../../../testing.ts";

test("invalid chunk sizes cannot stall the simulated stream", () => {
  for (const chunkSize of [0, -1, 0.5, NaN, Infinity])
    expect(() => streamingMockLLM([], { chunkSize })).toThrow("positive integer chunkSize");
});
