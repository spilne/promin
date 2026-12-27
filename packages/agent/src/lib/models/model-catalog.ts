import { SystemWallClock, type WallClock } from "@promin/workflow";
import { z } from "zod";
import type { AgentAbility } from "../ability/ability.ts";
import { startedBy, threadOf } from "../ability/tool-thread.ts";
import { formatBytes, type AgentFiles, type FileContent } from "../files/agent-files.ts";
import type { AgentFile } from "../files/types.ts";
import type { AgentJobs } from "../jobs/jobs-ability.ts";
import { JobFailedError, type AgentJobContext, type AgentJobHandler } from "../jobs/types.ts";
import { zodToToolJsonSchema } from "../tool-json-schema.ts";
import { tool } from "../tool.ts";

const KIND = "model";
const DEFAULT_POLL_MS = 5_000;
const DEFAULT_MAX_RUN_MS = 2 * 60 * 60_000;
const MAX_CHECK_DELAY_MS = 60_000;
/** Failed checks in a row, with growing waits, before the worker gives the job back. */
const MAX_FAILED_CHECKS = 10;

export interface ModelOutput {
  readonly text?: string;
  /** Become files of the conversation. */
  readonly files?: ReadonlyArray<{
    readonly name: string;
    readonly content: FileContent;
    readonly mediaType?: string;
  }>;
  /** What it did cost. Default: the estimate. */
  readonly costUsd?: number;
}

export interface ModelRunContext {
  readonly signal: AbortSignal;
  /** The same when the call is repeated: send it to a provider that knows such keys. */
  readonly idempotencyKey: string;
  /** A file of the conversation that the input names. */
  readonly readFile: (name: string) => Promise<{
    readonly file: AgentFile;
    readonly content: AsyncIterable<Uint8Array>;
  }>;
}

/**
 * A model, or any paid service, that the driving model can pick for a task:
 * it reads what the entry says and fills in `input`.
 */
export interface CatalogModel<Input = any, Ticket = any> {
  readonly name: string;
  /** What goes in and what comes out. */
  readonly does: string;
  readonly goodFor?: string;
  /** Sizes, lengths, languages, what it does badly. */
  readonly limits?: string;
  readonly input: z.ZodType<Input>;
  /** Most a run may cost, set aside before it starts. */
  readonly maxCostUsd: number | ((input: Input) => number);
  /**
   * Send the request. Give the output, or a ticket (JSON) when the provider
   * works on it for a while. Throw `JobFailedError` when it surely did not
   * accept the request; after any other error nobody knows, and it is not
   * sent again unless `repeatable`.
   */
  readonly start: (
    input: Input,
    context: ModelRunContext,
  ) => Promise<{ readonly output: ModelOutput } | { readonly ticket: Ticket }>;
  /** Ask about a ticket; `null` while it is being worked on. Must be safe to repeat. */
  readonly check?: (ticket: Ticket, context: ModelRunContext) => Promise<ModelOutput | null>;
  readonly cancel?: (ticket: Ticket) => Promise<void>;
  /** Sending the request twice does no harm: it is free, or the provider honors the key. */
  readonly repeatable?: boolean;
}

/** Types `input` of an entry from its schema. */
export function catalogModel<Input, Ticket = never>(
  model: CatalogModel<Input, Ticket>,
): CatalogModel<Input, Ticket> {
  return model;
}

export interface ModelCatalogConfig {
  readonly models: ReadonlyArray<CatalogModel>;
  readonly jobs: AgentJobs;
  readonly files: AgentFiles;
  /** Ask a person before a run that may cost more. Default: never ask. */
  readonly askAboveUsd?: number;
  readonly pollMs?: number;
  /** Longest a provider may work on a ticket. Then the run failed. Default 2 hours. */
  readonly maxRunMs?: number;
  readonly clock?: WallClock;
}

type RunState =
  | null
  | { readonly phase: "sending" }
  | { readonly phase: "sent"; readonly ticket: unknown; readonly sentAt: number };

interface RunInput {
  readonly model: string;
  readonly input: unknown;
}

/**
 * `find_models` and `run_model` over a catalog. Every run is a background job:
 * its cost is set aside before the request is sent, and the request is noted
 * before and after sending, so a crash neither loses a paid result nor pays twice.
 */
export function createModelCatalog(config: ModelCatalogConfig): {
  readonly ability: AgentAbility;
  readonly handler: AgentJobHandler;
} {
  const { jobs, files, askAboveUsd, pollMs = DEFAULT_POLL_MS } = config;
  const { maxRunMs = DEFAULT_MAX_RUN_MS } = config;
  const clock = config.clock ?? SystemWallClock;
  const models = new Map(config.models.map((model) => [model.name, model]));
  if (models.size !== config.models.length) throw new Error("Two models have one name.");
  if (models.size === 0) throw new Error("The catalog needs at least one model.");

  const estimate = (run: RunInput): number => {
    const model = models.get(run.model);
    const parsed = model?.input.safeParse(run.input);
    if (!model || !parsed?.success) return 0;
    const { maxCostUsd } = model;
    const cost = typeof maxCostUsd === "number" ? maxCostUsd : maxCostUsd(parsed.data);
    if (!Number.isFinite(cost) || cost < 0) throw new Error(`${model.name} has no valid cost.`);
    return cost;
  };

  const ability: AgentAbility = {
    name: "Models",
    instructions:
      "Other models can do what you cannot, such as making or understanding images, sound and " +
      "video. Look with find_models before you say that something is impossible, and compare what " +
      "they are good for and what they cost. They cost money: try cheap settings first, and do not " +
      "repeat a run whose result is good enough.",
    tools: [
      tool({
        name: "find_models",
        description:
          "Search the catalog of models by what they do. Gives their limits, cost and input. " +
          "Without a query: a short list of all.",
        idempotent: true,
        parameters: z.object({ query: z.string().optional() }),
        execute: async ({ query }) => {
          const words = (query ?? "").toLowerCase().match(/[\p{L}\p{N}]{3,}/gu) ?? [];
          const brief = (model: CatalogModel) => `- ${model.name}: ${model.does}`;
          if (words.length === 0) return config.models.map(brief).join("\n");
          const ranked = config.models
            .map((model) => {
              const about = [model.name, model.does, model.goodFor].join(" ").toLowerCase();
              return { model, hits: words.filter((word) => about.includes(word)).length };
            })
            .filter(({ hits }) => hits > 0)
            .toSorted((a, b) => b.hits - a.hits);
          if (ranked.length === 0)
            return `Nothing matches. All:\n${config.models.map(brief).join("\n")}`;
          return ranked
            .slice(0, 5)
            .map(({ model }) => describe(model))
            .join("\n\n");
        },
      }),
      tool({
        name: "run_model",
        description:
          "Run a model of the catalog with the input it describes. Files in and out are files of " +
          "the conversation, by name. A long run goes on in the background.",
        idempotent: true,
        requireApproval: (run) => askAboveUsd !== undefined && estimate(run) > askAboveUsd,
        parameters: z.object({
          model: z.string().min(1),
          title: z.string().min(1).max(100).describe("What it makes, in a few words"),
          input: z.record(z.string(), z.unknown()).describe("As find_models describes it"),
        }),
        execute: async ({ model: name, title, input }, ctx) => {
          const model = models.get(name);
          if (!model) return `There is no model ${name}. Names: ${[...models.keys()].join(", ")}.`;
          const parsed = model.input.safeParse(input);
          if (!parsed.success) return `Not started: ${z.prettifyError(parsed.error)}`;
          return jobs.start({
            job: {
              id: jobs.idFor(ctx),
              thread: threadOf(ctx),
              kind: KIND,
              title,
              input: { model: name, input } satisfies RunInput,
              maxCostUsd: estimate({ model: name, input }),
              startedBy: startedBy(ctx),
            },
            ...(ctx?.signal && { signal: ctx.signal }),
          });
        },
      }),
    ],
  };

  const run = async (context: AgentJobContext) => {
    const { job, signal, saveState } = context;
    const { model: name, input } = job.input as RunInput;
    const model = models.get(name);
    if (!model) throw new JobFailedError({ message: `The model ${name} was removed.` });
    const runContext: ModelRunContext = {
      signal,
      idempotencyKey: job.id,
      readFile: async (fileName) => {
        const file = await files.get({ thread: job.thread, name: fileName });
        if (!file) {
          throw new JobFailedError({
            message: `There is no file ${fileName} in this conversation.`,
          });
        }
        const { namespaceId } = job.thread;
        return { file, content: files.read({ namespaceId, file }) };
      },
    };
    const state = job.state as RunState;
    if (state?.phase === "sending" && !model.repeatable) {
      throw new JobFailedError({
        message:
          "The connection was lost while the request was sent. It may have been carried out and " +
          "paid for, so it was not sent again. Ask the user before you do.",
        costUsd: job.costUsd,
      });
    }
    let output: ModelOutput | null = null;
    let ticket: unknown;
    let sentAt = clock.currentTimeMs();
    if (state?.phase === "sent") {
      ({ ticket, sentAt } = state);
    } else {
      signal.throwIfAborted();
      await saveState({ phase: "sending" } satisfies RunState);
      const started = await model.start(model.input.parse(input), runContext).catch((error) => {
        if (error instanceof JobFailedError || model.repeatable || signal.aborted) throw error;
        const message = `The request failed and may have been paid for: ${messageOf(error)}`;
        throw new JobFailedError({ message, costUsd: job.costUsd });
      });
      if ("output" in started) output = started.output;
      else {
        ticket = started.ticket;
        await saveState({ phase: "sent", ticket, sentAt } satisfies RunState);
      }
    }
    let failedChecks = 0;
    while (output === null) {
      if (!model.check)
        throw new JobFailedError({ message: `${name} gives tickets but no check.` });
      try {
        output = await model.check(ticket, runContext).then(
          (checked) => {
            failedChecks = 0;
            return checked;
          },
          (error: unknown) => {
            // The provider works on, whether or not it can be reached now.
            if (error instanceof JobFailedError || signal.aborted) throw error;
            if (++failedChecks >= MAX_FAILED_CHECKS) throw error;
            return null;
          },
        );
        if (output !== null) break;
        if (clock.currentTimeMs() - sentAt >= maxRunMs) {
          await model.cancel?.(ticket).catch(() => {});
          const minutes = Math.round(maxRunMs / 60_000);
          throw new JobFailedError({
            message: `${name} was not finished after ${minutes} minutes. It may have been paid for.`,
            costUsd: job.costUsd,
          });
        }
        const longest = Math.max(pollMs, MAX_CHECK_DELAY_MS);
        await pause({ clock, ms: Math.min(longest, pollMs * 2 ** failedChecks), signal });
      } catch (error) {
        const kept = await jobs.store.get({ id: job.id });
        if (signal.aborted && kept?.cancelRequested) await model.cancel?.(ticket).catch(() => {});
        throw error;
      }
    }
    const { text, files: made = [], costUsd = job.costUsd } = output;
    const lines = text ? [text] : [];
    for (const { name: fileName, content, mediaType } of made) {
      // The job's id keeps it apart from other files, and a repeated save replaces its own.
      const file = await files.save({
        thread: job.thread,
        name: `${job.id.slice(4, 10)}-${fileName}`,
        content,
        signal,
        ...(mediaType && { mediaType }),
      });
      lines.push(`Saved ${file.name} (${formatBytes(file.size)}).`);
    }
    return { result: lines.join("\n"), costUsd };
  };
  return { ability, handler: { kind: KIND, run } };
}

function describe(model: CatalogModel): string {
  const { name, does, goodFor, limits, maxCostUsd, input } = model;
  return [
    `## ${name}`,
    does,
    goodFor && `Good for: ${goodFor}`,
    limits && `Limits: ${limits}`,
    `Cost: ${typeof maxCostUsd === "number" ? `up to $${maxCostUsd} per run` : "depends on the input"}`,
    `Input: ${JSON.stringify(zodToToolJsonSchema(input))}`,
  ]
    .filter(Boolean)
    .join("\n");
}

function pause(params: { clock: WallClock; ms: number; signal: AbortSignal }): Promise<void> {
  const { clock, ms, signal } = params;
  return new Promise((resolve, reject) => {
    signal.throwIfAborted();
    const stop = () => {
      timer.clear();
      reject(signal.reason);
    };
    const timer = clock.setTimeout(() => {
      signal.removeEventListener("abort", stop);
      resolve();
    }, ms);
    signal.addEventListener("abort", stop, { once: true });
  });
}

function messageOf(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}
