import type { LLMChatParams, LLMProvider, LLMResponse } from "../llm-provider.ts";

export type ScriptedLLMReply = LLMResponse | string;

/** An LLM that replays replies in order and records every call's params. */
export function scriptedLLM(responses: ReadonlyArray<ScriptedLLMReply>): LLMProvider & {
  calls: LLMChatParams[];
  assertDone(): void;
  reset(): void;
} {
  const calls: LLMChatParams[] = [];
  let index = 0;
  return {
    calls,
    chat: async (params) => {
      calls.push(params);
      const r = responses[index++];
      if (r === undefined)
        throw new Error(`scripted LLM exhausted after ${responses.length} calls`);
      return typeof r === "string" ? { content: r, finishReason: "stop" } : r;
    },
    assertDone() {
      if (index > responses.length) {
        throw new Error(`scripted LLM received ${index - responses.length} extra call(s)`);
      }
      if (index < responses.length) {
        throw new Error(`scripted LLM has ${responses.length - index} unused response(s)`);
      }
    },
    reset() {
      index = 0;
      calls.length = 0;
    },
  };
}
