// ---------------------------------------------------------------------------
// The project config file (`promin.config.ts`): its Zod schema, the types
// inferred from it, and `defineConfig`, the typed identity helper a config
// file default-exports.
//
// Every field is optional; an empty config (or no file at all) describes a
// project with the conventional layout:
//
//   src/agents/     agent recipes (`RegisterAgentInput` exports)
//   src/tools/      one tool per file (`export default tool({...})`)
//   src/skills/     skill manifests (`*.skill.ts` modules or `SKILL.md`)
//   src/workflows/  durable workflows (`workflow(...).build()` exports)
//   src/evals/      eval suites (`EvalSuiteSeed` exports)
//
// Secrets never live in the file: provider keys, the Postgres URL, the
// operator keys and the secrets passphrase are read from the environment
// variables the file names.
// ---------------------------------------------------------------------------

import type { LLMProvider } from "@promin/agent";
import { z } from "zod";

/** Whether `value` has the `chat` method of an `LLMProvider`. */
function isLlmProvider(value: unknown): value is LLMProvider {
  return (
    typeof value === "object" &&
    value !== null &&
    typeof (value as { readonly chat?: unknown }).chat === "function"
  );
}

const DirsSchema = z
  .object({
    agents: z.string().min(1).default("src/agents"),
    tools: z.string().min(1).default("src/tools"),
    skills: z.string().min(1).default("src/skills"),
    workflows: z.string().min(1).default("src/workflows"),
    evals: z.string().min(1).default("src/evals"),
  })
  .strict()
  .prefault({});

const BlobStorageSchema = z
  .object({
    /**
     * Environment variable naming an S3 bucket. When it is set, `promin
     * start` keeps attachments in that bucket; the endpoint, region and
     * credentials come from Bun's standard `S3_*` / `AWS_*` variables
     * (`S3_ENDPOINT`, `S3_REGION`, `S3_ACCESS_KEY_ID`, `S3_SECRET_ACCESS_KEY`,
     * `S3_SESSION_TOKEN`, or their `AWS_` forms). `promin dev` always keeps
     * them in its SQLite file.
     */
    s3BucketEnv: z.string().min(1).default("PROMIN_BLOB_S3_BUCKET"),
    /** Key prefix inside the bucket, e.g. `"attachments/"`. Default: none. */
    s3Prefix: z.string().min(1).optional(),
  })
  .strict()
  .prefault({});

const StorageSchema = z
  .object({
    /**
     * Environment variable holding a Postgres connection string. When it is
     * set, `promin start` keeps every store on that database; otherwise it
     * uses SQLite. `promin dev` always uses SQLite under `dataDir`.
     */
    postgresUrlEnv: z.string().min(1).default("DATABASE_URL"),
    /** SQLite file `promin start` uses without Postgres. Default: `<dataDir>/promin.db`. */
    sqlitePath: z.string().min(1).optional(),
    /**
     * Where chat attachments (blobs) live. By default they share the
     * database: a table in the SQLite file, or in Postgres.
     */
    blobs: BlobStorageSchema,
  })
  .strict()
  .prefault({});

/** A hosted provider, enabled when its API key variable is set. */
function hostedProviderSchema(params: {
  readonly apiKeyEnv: string;
  readonly models: ReadonlyArray<string>;
}) {
  return z
    .object({
      /** Environment variable holding the API key. The provider is enabled when it is set. */
      apiKeyEnv: z.string().min(1).default(params.apiKeyEnv),
      /** Model ids registered in the model catalog for this provider. */
      models: z.array(z.string().min(1)).default([...params.models]),
    })
    .strict()
    .prefault({});
}

const ProvidersSchema = z
  .object({
    anthropic: hostedProviderSchema({
      apiKeyEnv: "ANTHROPIC_API_KEY",
      models: ["claude-sonnet-4-6", "claude-haiku-4-5-20251001"],
    }),
    openai: hostedProviderSchema({
      apiKeyEnv: "OPENAI_API_KEY",
      models: ["gpt-4.1-mini", "gpt-4.1"],
    }),
    ollama: z
      .object({
        /** Environment variable holding the Ollama base URL. The provider is enabled when it is set. */
        baseUrlEnv: z.string().min(1).default("OLLAMA_URL"),
        models: z.array(z.string().min(1)).default(["qwen2.5:3b"]),
      })
      .strict()
      .prefault({}),
  })
  .strict()
  .prefault({});

/** A model the project supplies itself, e.g. a scripted offline stand-in. */
const ModelSchema = z
  .object({
    provider: z.string().min(1),
    id: z.string().min(1),
    displayName: z.string().min(1).optional(),
    llm: z.custom<LLMProvider>(isLlmProvider, { message: "expected an LLMProvider" }),
  })
  .strict();

const AuthSchema = z
  .object({
    /** Environment variable holding the operator API key(s), comma-separated. */
    apiKeyEnv: z.string().min(1).default("ZORYA_API_KEY"),
    /** Environment variable holding the worker API key(s), comma-separated. */
    workerApiKeyEnv: z.string().min(1).default("ZORYA_WORKER_API_KEY"),
    /**
     * Let `promin start` serve without keys. Anyone who can reach the port
     * then has full access; use it only behind another authenticating
     * proxy. `promin dev` is always open and binds to localhost.
     */
    insecure: z.boolean().default(false),
  })
  .strict()
  .prefault({});

const SecretsSchema = z
  .object({
    /** Environment variable holding the passphrase the secrets vault is encrypted under. */
    passphraseEnv: z.string().min(1).default("PROMIN_SECRETS_PASSPHRASE"),
  })
  .strict()
  .prefault({});

export const ProminConfigSchema = z
  .object({
    /** Shown in the startup banner. Default: the project's `package.json` name. */
    name: z.string().min(1).optional(),
    /** HTTP port. Default: `4100`; `0` picks a free port. */
    port: z.number().int().min(0).max(65_535).default(4100),
    /** Interface to bind. Default: `127.0.0.1` for `dev`, `0.0.0.0` for `start`. */
    hostname: z.string().min(1).optional(),
    /** Project-local data directory (SQLite files). Relative to the project root. */
    dataDir: z.string().min(1).default(".promin"),
    /** Where each kind of definition lives, relative to the project root. */
    dirs: DirsSchema,
    storage: StorageSchema,
    /** Built-in providers, each enabled by its environment variable. */
    providers: ProvidersSchema,
    /** Models the project supplies itself; they win over built-in providers. */
    models: z.array(ModelSchema).default([]),
    auth: AuthSchema,
    secrets: SecretsSchema,
  })
  .strict();

/** What a config file may contain (every field optional). */
export type ProminConfigInput = z.input<typeof ProminConfigSchema>;
/** A validated config with every default applied. */
export type ProminConfig = z.output<typeof ProminConfigSchema>;
/** One project-supplied model. */
export type ProminModel = z.output<typeof ModelSchema>;
/** The directories of a project, as written in the config. */
export type ProminDirs = z.output<typeof DirsSchema>;

/**
 * Typed identity helper for `promin.config.ts`:
 *
 * ```ts
 * import { defineConfig } from "@promin/cli";
 *
 * export default defineConfig({ port: 4100 });
 * ```
 */
export function defineConfig(config: ProminConfigInput): ProminConfigInput {
  return config;
}
