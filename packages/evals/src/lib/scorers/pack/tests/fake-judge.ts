// A scripted judge LLM for the pack tests: answers canned replies in order
// and records every `chat` call's parameters.

import {
  buildAgentTrace,
  type LLMChatParams,
  type LLMProvider,
  type LLMResponse,
  type Message,
} from "@promin/agent";
import type { EvalOutput } from "../../../types.ts";

export interface FakeJudge extends LLMProvider {
  readonly calls: LLMChatParams[];
  /** The system and user text of call `index`. */
  prompt(index?: number): { readonly system: string; readonly user: string };
}

export function fakeJudge(replies: ReadonlyArray<string>): FakeJudge {
  const calls: LLMChatParams[] = [];
  return {
    calls,
    async chat(params): Promise<LLMResponse> {
      calls.push(params);
      const content = replies[calls.length - 1];
      if (content === undefined)
        throw new Error(`fake judge: no reply scripted for call ${calls.length}`);
      return { content, finishReason: "stop" };
    },
    prompt(index = 0) {
      const call = calls[index];
      if (call === undefined) throw new Error(`fake judge: no call ${index}`);
      const textOf = (role: Message["role"]): string =>
        call.messages
          .filter((m) => m.role === role)
          .map((m) => m.content ?? "")
          .join("\n");
      return { system: textOf("system"), user: textOf("user") };
    },
  };
}

/** A judge reply in the pack's contract. */
export function verdict(params: { score: number; verdict: string; reason: string }): string {
  return JSON.stringify(params);
}

/**
 * An output whose trace holds a user question, one assistant move calling
 * `calls`, their results, and the final answer.
 */
export function runOutput(params: {
  readonly question: string;
  readonly answer: string;
  readonly calls?: ReadonlyArray<{
    readonly name: string;
    readonly input: unknown;
    readonly result: string;
    readonly isError?: boolean;
  }>;
  readonly error?: string;
}): EvalOutput {
  const calls = params.calls ?? [];
  const messages: Message[] = [{ role: "user", content: params.question }];
  if (calls.length > 0) {
    messages.push({
      role: "assistant",
      content: null,
      toolCalls: calls.map((c, i) => ({ id: `call-${i}`, name: c.name, input: c.input })),
    });
    calls.forEach((c, i) =>
      messages.push({
        role: "tool",
        toolCallId: `call-${i}`,
        content: c.result,
        ...(c.isError === true && { isError: true }),
      }),
    );
  }
  messages.push({ role: "assistant", content: params.answer });
  return {
    output: params.answer,
    trace: buildAgentTrace(messages),
    metrics: { latencyMs: 5 },
    ...(params.error !== undefined && { error: params.error }),
  };
}
