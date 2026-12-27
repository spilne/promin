import { z } from "zod";
import type { FileContent } from "../files/agent-files.ts";
import { JobFailedError } from "../jobs/types.ts";
import { outboundFetch } from "../outbound/outbound-fetch.ts";
import type { OutboundPolicy } from "../outbound/outbound-policy.ts";
import type { CatalogModel, ModelOutput, ModelRunContext } from "./model-catalog.ts";

const REQUEST_TIMEOUT_MS = 5 * 60 * 1000;
const DEFAULT_MAX_INPUT_FILE_BYTES = 20 * 1024 * 1024;

const PathSchema = z.string().min(1).describe("Where in the reply, such as `data.0.url`");

/** A model behind an HTTP API, described as data. */
export const HttpModelSchema = z.object({
  name: z.string().regex(/^[a-z0-9][a-z0-9._-]{0,60}$/),
  does: z.string().min(1),
  goodFor: z.string().optional(),
  limits: z.string().optional(),
  /** Most a run may cost: a fixed part, and a part per unit of a number the input must have. */
  cost: z.object({
    usd: z.number().nonnegative(),
    perUnit: z.record(z.string(), z.number().nonnegative()).default({}),
  }),
  /** JSON Schema of the input. A field that is not in its `properties` is refused. */
  input: z.record(z.string(), z.unknown()),
  request: z.object({
    url: z.url({ protocol: /^https?$/ }),
    /** Name of the secret, and how it is sent. */
    secret: z.string().optional(),
    secretHeader: z.string().default("authorization"),
    secretPrefix: z.string().default("Bearer "),
    headers: z.record(z.string(), z.string()).default({}),
    /** Header for a key that makes repeating the request harmless, if the API has one. */
    idempotencyHeader: z.string().optional(),
    /** Fixed fields sent with every request. The input cannot have the same ones. */
    body: z.record(z.string(), z.unknown()).default({}),
    /** Put the input under this field instead of at the top. */
    inputField: z.string().optional(),
    /** Input fields that name a file of the conversation. It is sent as a data URL. */
    fileFields: z.array(z.string()).default([]),
  }),
  /** For an API that answers with a ticket. */
  poll: z
    .object({
      /** `{path}` stands for a value of the first reply: `https://api.example.com/jobs/{id}`. */
      url: z.string(),
      status: PathSchema,
      done: z.array(z.string()).min(1),
      failed: z.array(z.string()).min(1),
      error: PathSchema.optional(),
    })
    .optional(),
  output: z.object({
    text: PathSchema.optional(),
    /** URL, data URL or base64 of a file, or a list of them. */
    files: PathSchema.optional(),
    /** Name of the file; a second one gets a number. */
    fileName: z.string().default("output.bin"),
    costUsd: PathSchema.optional(),
  }),
});
export type HttpModelConfig = z.input<typeof HttpModelSchema>;

/** A catalog entry from a description. Its secret goes to the hosts of `request` and `poll` only. */
export function createHttpModel(params: {
  readonly config: HttpModelConfig;
  readonly secret?: (name: string) => Promise<string>;
  /** For the files in replies. Default: public addresses only. */
  readonly outboundPolicy?: OutboundPolicy;
  readonly maxInputFileBytes?: number;
}): CatalogModel<Record<string, unknown>, string> {
  const { secret, outboundPolicy, maxInputFileBytes = DEFAULT_MAX_INPUT_FILE_BYTES } = params;
  const config = HttpModelSchema.parse(params.config);
  const { name, does, goodFor, limits, cost, request, poll, output } = config;
  const { properties } = config.input;
  const input = z.fromJSONSchema({
    // The model must not set what the operator did not offer: it may cost more.
    ...(properties !== undefined && { additionalProperties: false }),
    ...config.input,
  }) as z.ZodType<Record<string, unknown>>;
  const twice = Object.keys(properties ?? {}).filter((field) => Object.hasOwn(request.body, field));
  if (twice.length > 0 && request.inputField === undefined) {
    throw new Error(`${name}: ${twice.join(", ")} is in the input and in request.body.`);
  }
  if (poll && new URL(poll.url.replace(/\{[^}]*\}/g, "x")).origin !== new URL(request.url).origin) {
    throw new Error(`${name}: poll.url must be on the same host as request.url.`);
  }

  const headers = async (): Promise<Record<string, string>> => {
    const { secret: key, secretHeader, secretPrefix } = request;
    if (!key) return request.headers;
    if (!secret) throw new Error(`${name} needs the secret ${key}.`);
    return { ...request.headers, [secretHeader]: `${secretPrefix}${await secret(key)}` };
  };
  const send = async (options: { url: string; init: RequestInit; signal: AbortSignal }) => {
    const { url, init, signal } = options;
    const response = await fetch(url, {
      ...init,
      redirect: "error",
      signal: AbortSignal.any([signal, AbortSignal.timeout(REQUEST_TIMEOUT_MS)]),
    });
    const text = await response.text();
    if (!response.ok) throw new HttpModelError({ status: response.status, text });
    return JSON.parse(text) as unknown;
  };
  const read = async (reply: unknown, context: ModelRunContext): Promise<ModelOutput> => {
    const text = output.text ? pick(reply, output.text) : undefined;
    const costUsd = output.costUsd ? usd(pick(reply, output.costUsd)) : undefined;
    const found = output.files ? pick(reply, output.files) : [];
    const values = (Array.isArray(found) ? found : [found]).filter((v) => typeof v === "string");
    if (output.files && values.length === 0) {
      throw new JobFailedError({
        message: `The reply holds no file: ${JSON.stringify(reply).slice(0, 500)}`,
        ...(costUsd !== undefined && { costUsd }),
      });
    }
    const { signal } = context;
    const files = await Promise.all(
      values.map(async (value, i) => ({
        name: numbered({ name: output.fileName, index: i }),
        content: await fileContent({ value, signal, ...(outboundPolicy && { outboundPolicy }) }),
      })),
    );
    return {
      files,
      ...(text !== undefined && { text: typeof text === "string" ? text : JSON.stringify(text) }),
      ...(costUsd !== undefined && { costUsd }),
    };
  };

  return {
    name,
    does,
    ...(goodFor && { goodFor }),
    ...(limits && { limits }),
    input,
    maxCostUsd: (values) =>
      Object.entries(cost.perUnit).reduce((sum, [field, usd]) => {
        const units = values[field];
        // Anything else would count as free.
        if (typeof units !== "number" || !Number.isFinite(units) || units < 0) {
          throw new Error(`${name} needs a number in ${field}, because its cost depends on it.`);
        }
        return sum + units * usd;
      }, cost.usd),
    repeatable: request.idempotencyHeader !== undefined,
    start: async (values, context) => {
      const filled = { ...values };
      for (const field of request.fileFields) {
        const fileName = filled[field];
        if (typeof fileName !== "string") continue;
        const { file, content } = await context.readFile(fileName);
        if (file.size > maxInputFileBytes) {
          throw new JobFailedError({
            message: `${fileName} is ${file.size} bytes. At most ${maxInputFileBytes} can be sent.`,
          });
        }
        const bytes = Buffer.concat(await Array.fromAsync(content));
        filled[field] = `data:${file.mediaType};base64,${bytes.toString("base64")}`;
      }
      const { inputField, body, idempotencyHeader } = request;
      const init: RequestInit = {
        method: "POST",
        headers: {
          "content-type": "application/json",
          ...(await headers()),
          ...(idempotencyHeader && { [idempotencyHeader]: context.idempotencyKey }),
        },
        body: JSON.stringify(
          inputField ? { ...body, [inputField]: filled } : { ...filled, ...body },
        ),
      };
      const { signal } = context;
      const reply = await send({ url: request.url, init, signal }).catch((error: unknown) => {
        // The API looked at the request and refused it: nothing was made.
        if (error instanceof HttpModelError && isRefusal(error.status)) {
          throw new JobFailedError({ message: `${name} refused the request: ${error.message}` });
        }
        throw error;
      });
      if (!poll) return { output: await read(reply, context) };
      const url = poll.url.replace(/\{([^}]*)\}/g, (_, path: string) => {
        const value = pick(reply, path);
        if (typeof value !== "string" && typeof value !== "number") {
          throw new Error(`The reply of ${name} has no ${path}.`);
        }
        return encodeURIComponent(String(value));
      });
      return { ticket: url };
    },
    ...(poll && {
      check: async (url: string, context: ModelRunContext) => {
        const { signal } = context;
        const reply = await send({ url, init: { headers: await headers() }, signal });
        const status = String(pick(reply, poll.status));
        if (poll.failed.includes(status)) {
          const reason = poll.error ? pick(reply, poll.error) : undefined;
          throw new JobFailedError({
            message: `${name} failed: ${typeof reason === "string" ? reason : status}`,
            costUsd: (output.costUsd && usd(pick(reply, output.costUsd))) || 0,
          });
        }
        return poll.done.includes(status) ? read(reply, context) : null;
      },
    }),
  };
}

/** Not 408 and 409: there the request may have been taken, now or before. */
function isRefusal(status: number): boolean {
  return status >= 400 && status < 500 && status !== 408 && status !== 409;
}

class HttpModelError extends Error {
  readonly status: number;
  constructor(params: { readonly status: number; readonly text: string }) {
    super(`HTTP ${params.status}: ${params.text.slice(0, 500)}`);
    this.status = params.status;
  }
}

function pick(value: unknown, path: string): unknown {
  return path
    .split(".")
    .reduce<unknown>(
      (at, key) =>
        typeof at === "object" && at !== null && Object.hasOwn(at, key)
          ? (at as Record<string, unknown>)[key]
          : undefined,
      value,
    );
}

/** `undefined` for anything that is no amount, so that a missing one does not count as free. */
function usd(value: unknown): number | undefined {
  if (typeof value !== "number" && (typeof value !== "string" || value.trim() === "")) {
    return undefined;
  }
  const amount = Number(value);
  return Number.isFinite(amount) && amount >= 0 ? amount : undefined;
}

function numbered(params: { name: string; index: number }): string {
  const { name, index } = params;
  if (index === 0) return name;
  const dot = name.lastIndexOf(".");
  return dot > 0 ? `${name.slice(0, dot)}-${index + 1}${name.slice(dot)}` : `${name}-${index + 1}`;
}

async function fileContent(params: {
  value: string;
  signal: AbortSignal;
  outboundPolicy?: OutboundPolicy;
}): Promise<FileContent> {
  const { value, signal, outboundPolicy: policy } = params;
  if (!/^https?:/.test(value)) {
    return [Buffer.from(value.replace(/^data:[^,]*,/, ""), "base64")];
  }
  // The address comes from the reply, so it may not lead into our own network.
  const { response } = await outboundFetch({
    url: value,
    init: { signal },
    ...(policy && { policy }),
  });
  if (!response.ok || !response.body) throw new Error(`The file answered ${response.status}.`);
  return response.body as unknown as AsyncIterable<Uint8Array>;
}
