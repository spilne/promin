import {
  httpErrorFromResponse,
  type LLMHttpOptions,
  resolveHttpOptions,
  startLLMRequest,
} from "../adapters/llm-http.ts";
import { z } from "zod";
import {
  checkAnswers,
  DecisionAnswerError,
  normalizedScore,
  type DecisionAnswer,
  type DecisionProvider,
  type DecisionQuestion,
  type DecisionRequest,
  type DecisionUsage,
} from "./types.ts";

/** Default wall-clock limit for one System One request. */
export const DEFAULT_DECISION_TIMEOUT_MS = 30_000;

export interface SystemOneOptions extends LLMHttpOptions {
  readonly baseUrl: string;
  readonly model: string;
  readonly apiKey?: string;
}

const Probability = z.number().finite().min(0).max(1);
const TokenCount = z.number().int().nonnegative().finite();

const WireAnswerSchema = z.discriminatedUnion("type", [
  z.object({
    type: z.literal("choice"),
    choice: z.string(),
    confidence: Probability.optional(),
    probabilities: z.record(z.string(), Probability).optional(),
  }),
  z.object({
    type: z.literal("score"),
    score: z.number().finite(),
    confidence: Probability.optional(),
    probabilities: z.record(z.string(), Probability).optional(),
  }),
  z.object({ type: z.literal("noul"), noul: Probability }),
]);

const WireUsageSchema = z.object({
  input_tokens: TokenCount,
  output_tokens: TokenCount.optional(),
});

const WireResponseSchema = z.object({
  model: z.string(),
  answers: z.record(z.string(), WireAnswerSchema),
  usage: WireUsageSchema.optional(),
});

type WireAnswer = z.infer<typeof WireAnswerSchema>;
type WireResponse = z.infer<typeof WireResponseSchema>;

const WIRE_TYPE: Readonly<Record<DecisionQuestion["type"], WireAnswer["type"]>> = {
  choice: "choice",
  score: "score",
  yesno: "noul",
};

function wireQuestion(question: DecisionQuestion): Record<string, unknown> {
  if (question.type === "choice") {
    return {
      type: "choice",
      instructions: question.instructions,
      criteria: Object.fromEntries(
        question.options.map((option) => [option.name, option.description ?? null]),
      ),
    };
  }
  if (question.type === "score") {
    return {
      type: "score",
      instructions: question.instructions,
      criteria: question.levels,
    };
  }
  return { type: "noul", instructions: question.instructions };
}

function wireQuestions(
  questions: DecisionRequest["questions"],
): Readonly<Record<string, Record<string, unknown>>> {
  return Object.fromEntries(
    Object.entries(questions).map(([name, question]) => [name, wireQuestion(question)]),
  );
}

function answerForQuestion(params: {
  readonly name: string;
  readonly question: DecisionQuestion;
  readonly wire: WireAnswer | undefined;
  readonly usage: DecisionUsage | undefined;
}): DecisionAnswer {
  const { name, question, wire, usage } = params;
  if (wire === undefined || wire.type !== WIRE_TYPE[question.type]) {
    throw new DecisionAnswerError(
      `Invalid answer for question "${name}": expected a ${WIRE_TYPE[question.type]} answer, got ${wire?.type ?? "none"}`,
      { ...(usage !== undefined && { usage }) },
    );
  }
  if (wire.type === "choice") {
    return {
      choice: wire.choice,
      probability: wire.probabilities?.[wire.choice] ?? Number.NaN,
      probabilities: wire.probabilities ?? {},
      probabilitySource: "model",
      ...(wire.confidence !== undefined && { confidence: wire.confidence }),
    };
  }
  if (wire.type === "score" && question.type === "score") {
    return {
      score: wire.score,
      normalized: normalizedScore({ score: wire.score, levels: question.levels.length }),
      probabilities: question.levels.map((_, index) => wire.probabilities?.[String(index)] ?? 0),
      probabilitySource: "model",
      ...(wire.confidence !== undefined && { confidence: wire.confidence }),
    };
  }
  if (wire.type === "noul") return { yes: wire.noul, probabilitySource: "model" };
  throw new DecisionAnswerError(`Invalid answer for question "${name}": unexpected answer type`, {
    ...(usage !== undefined && { usage }),
  });
}

function usageOf(raw: unknown): DecisionUsage | undefined {
  const parsed = WireUsageSchema.safeParse((raw as { usage?: unknown } | null)?.usage);
  if (!parsed.success) return undefined;
  return {
    inputTokens: parsed.data.input_tokens,
    ...(parsed.data.output_tokens !== undefined && { outputTokens: parsed.data.output_tokens }),
  };
}

function resultFromWire(params: {
  readonly request: DecisionRequest;
  readonly raw: unknown;
}): Awaited<ReturnType<DecisionProvider["decide"]>> {
  const usage = usageOf(params.raw);
  const parsed = WireResponseSchema.safeParse(params.raw);
  if (!parsed.success) {
    throw new DecisionAnswerError(
      `Invalid System One response: ${parsed.error.issues
        .map((issue) => `${issue.path.join(".") || "(root)"}: ${issue.message}`)
        .join("; ")}`,
      { ...(usage !== undefined && { usage }) },
    );
  }
  const wire: WireResponse = parsed.data;
  const answers = Object.fromEntries(
    Object.entries(params.request.questions).map(([name, question]) => [
      name,
      answerForQuestion({
        name,
        question,
        wire: Object.hasOwn(wire.answers, name) ? wire.answers[name] : undefined,
        usage,
      }),
    ]),
  );
  try {
    return {
      answers: checkAnswers({ questions: params.request.questions, answers }),
      model: wire.model,
      ...(usage !== undefined && { usage }),
    };
  } catch (error) {
    if (error instanceof DecisionAnswerError && usage !== undefined) {
      throw new DecisionAnswerError(error.message, { usage });
    }
    throw error;
  }
}

/** `url` without the credentials it may carry, for error messages. */
function displayUrl(url: string): string {
  try {
    const parsed = new URL(url);
    parsed.username = "";
    parsed.password = "";
    parsed.search = "";
    return parsed.toString().replace(/\/+$/, "");
  } catch {
    return "(invalid URL)";
  }
}

/** Create a decision provider for a System One-compatible HTTP server. */
export function createSystemOneDecisionProvider(options: SystemOneOptions): DecisionProvider {
  const baseUrl = options.baseUrl.replace(/\/+$/, "");
  const providerName = `System One at ${displayUrl(baseUrl)}`;
  const http = resolveHttpOptions({
    timeoutMs: options.timeoutMs ?? DEFAULT_DECISION_TIMEOUT_MS,
    ...(options.clock !== undefined && { clock: options.clock }),
    ...(options.fetch !== undefined && { fetch: options.fetch }),
  });

  return {
    async decide(request: DecisionRequest) {
      const scope = startLLMRequest({
        provider: providerName,
        signal: request.signal,
        timeoutMs: http.timeoutMs,
        clock: http.clock,
      });
      try {
        let response: Response;
        try {
          response = await http.fetch(`${baseUrl}/v1/systemone`, {
            method: "POST",
            headers: {
              "content-type": "application/json",
              ...(options.apiKey !== undefined && { authorization: `Bearer ${options.apiKey}` }),
            },
            body: JSON.stringify({
              model: options.model,
              state: request.state,
              questions: wireQuestions(request.questions),
            }),
            signal: scope.signal,
          });
        } catch (error) {
          // Only a failed request is a transport error; it may be retried.
          const mapped = scope.mapError(error);
          if (mapped instanceof TypeError) {
            throw new TypeError(`${providerName} request failed: ${mapped.message}`, {
              cause: mapped,
            });
          }
          throw mapped;
        }
        if (!response.ok) {
          throw await httpErrorFromResponse({
            provider: providerName,
            response,
            clock: http.clock,
          });
        }
        let raw: unknown;
        try {
          raw = await response.json();
        } catch (error) {
          const mapped = scope.mapError(error);
          if (scope.signal.aborted) throw mapped;
          throw new DecisionAnswerError(
            `Invalid System One response: body is not JSON (${mapped instanceof Error ? mapped.message : String(mapped)})`,
          );
        }
        return resultFromWire({ request, raw });
      } finally {
        scope.dispose();
      }
    },
  };
}
