import { readFile, readdir } from "node:fs/promises";
import { join } from "node:path";
import { HttpModelSchema, MountedSecretsStorage, SecretScope } from "@promin/agent";
import { z } from "zod";

const NameSchema = z.string().regex(/^[a-z0-9][a-z0-9-]{0,40}$/);

const RepositorySchema = z
  .object({
    /** Any URL the worker can push to. Pull requests need a GitHub HTTPS URL. */
    url: z.string(),
    branch: z.string().default("main"),
    /** The commit in the image. With `mirror`, leave it out to use the newest one. */
    commit: z
      .string()
      .regex(/^[0-9a-f]{40}$/)
      .optional(),
    directory: z.string().default("/workspace/repo"),
    /** Bare clone on the shared volume, for an image without the repository. */
    mirror: z.string().optional(),
    /** Installs packages in a new sandbox, without a network. Only with `mirror`. */
    install: z.string().optional(),
  })
  .strict()
  .refine((r) => r.commit ?? r.mirror, "Give the commit that the image holds.");
export type Repository = z.infer<typeof RepositorySchema>;

const SandboxSchema = z
  .object({
    name: NameSchema,
    /** For the model: what is in it, and how to work with it. */
    description: z.string(),
    image: z.string(),
    /** Without one it starts with an empty folder. */
    repository: RepositorySchema.optional(),
  })
  .strict();

const McpServerSchema = z
  .object({
    name: NameSchema,
    description: z.string().optional(),
    url: z.url(),
    /** Name of the secret that is sent as a bearer token. */
    secret: z.string().optional(),
    /** Only these tools. Default: all. */
    tools: z.array(z.string()).optional(),
    /** Ask a person before every call, unless a rule says otherwise. */
    requireApproval: z.boolean().default(true),
    /** Set it for a server in your own network. */
    privateNetwork: z.boolean().default(false),
  })
  .strict();

const PatternsSchema = z.array(z.string()).min(1);
const RuleSchema = z
  .object({
    /** Names of tools; `*` stands for any text. */
    tools: PatternsSchema,
    /** Slack user ids. */
    people: PatternsSchema.optional(),
    /** Slack channel ids. */
    channels: PatternsSchema.optional(),
    action: z.union([z.enum(["run", "ask"]), z.object({ deny: z.string() }).strict()]),
  })
  .strict();

/** Everything that makes the agent what it is. */
export const AgentConfigSchema = z
  .object({
    name: NameSchema,
    /** Who it is, what it is for, and how it should work. */
    instructions: z.string().min(1),
    model: z
      .object({
        provider: z.enum(["anthropic", "openai"]).default("anthropic"),
        name: z.string(),
        /** For a gateway, or another server with the same API. */
        baseUrl: z.url().optional(),
        /** Name of the secret with the key. */
        secret: z.string().optional(),
      })
      .strict(),
    sandboxes: z.array(SandboxSchema).default([]),
    mcpServers: z.array(McpServerSchema).default([]),
    /** Models it can use for what the main model cannot do. */
    models: z.array(HttpModelSchema).default([]),
    /** Lets it read web pages. It asks first, unless a rule for `fetchUrl` says otherwise. */
    web: z.boolean().default(false),
    /** Lets it remember what people teach it, after an approval. */
    lessons: z.boolean().default(true),
    /** The first rule that matches a call decides. */
    rules: z.array(RuleSchema).default([]),
    /** Slack user ids who may approve. Default: everybody in the thread. */
    approvers: z.array(z.string()).optional(),
    limits: z
      .object({
        /** Model calls in one turn. */
        steps: z.number().int().positive().default(80),
        /** For the models of one conversation together. */
        modelsUsd: z.number().nonnegative().default(5),
        /** A run of a model that may cost more needs an approval. */
        askAboveUsd: z.number().nonnegative().default(1),
        commandMinutes: z.number().positive().default(5),
        /** For a command in the background, and for a run of a model. */
        jobMinutes: z.number().positive().default(120),
      })
      .strict()
      .prefault({}),
  })
  .strict()
  .refine((c) => new Set(c.sandboxes.map(({ name }) => name)).size === c.sandboxes.length, {
    message: "Names of sandboxes must be unique.",
  });
export type AgentConfig = z.infer<typeof AgentConfigSchema>;

const EnvSchema = z.object({
  SECRETS_DIR: z.string().default("/secrets"),
  /** Holds `agent.json`, and skills as `.md` files. */
  CONFIG_DIR: z.string().default("/config"),
  MIGRATIONS_DIR: z.string().default("/app/migrations"),
  SANDBOX_NAMESPACE: z.string().default("slack-agent-sandboxes"),
  /** Optional gVisor or Kata class for code you do not trust. */
  SANDBOX_RUNTIME_CLASS: z.string().optional(),
  SANDBOX_NETWORK: z.enum(["interface", "policy"]).default("interface"),
  SANDBOX_CPU: z.string().default("2"),
  SANDBOX_MEMORY: z.string().default("4Gi"),
  SANDBOX_DISK: z.string().default("10Gi"),
  SANDBOX_PULL_POLICY: z.enum(["Always", "IfNotPresent", "Never"]).default("IfNotPresent"),
  /** Claim with the repository mirrors, mounted read-only at /shared. */
  SHARED_VOLUME_CLAIM: z.string().optional(),
  MAX_TURNS_PER_WORKER: z.coerce.number().int().positive().default(4),
  MAX_JOBS_PER_WORKER: z.coerce.number().int().positive().default(4),
  /** Lost workers are replaced after this long. */
  LEASE_MS: z.coerce.number().int().positive().default(30_000),
  SLACK_API_URL: z.string().default("https://slack.com/api"),
  GITHUB_API_URL: z.string().default("https://api.github.com"),
});
export type Settings = z.infer<typeof EnvSchema>;

export function readSettings(): Settings {
  // An unset value in a manifest arrives as an empty string.
  return EnvSchema.parse(
    Object.fromEntries(Object.entries(process.env).filter(([, value]) => value !== "")),
  );
}

export async function readConfig(settings: Settings): Promise<AgentConfig> {
  const text = await readFile(join(settings.CONFIG_DIR, "agent.json"), "utf8");
  const parsed = AgentConfigSchema.safeParse(JSON.parse(text));
  if (!parsed.success) throw new Error(`agent.json: ${z.prettifyError(parsed.error)}`);
  return parsed.data;
}

export async function readSkills(settings: Settings): Promise<{ name: string; text: string }[]> {
  const names = (await readdir(settings.CONFIG_DIR)).filter((name) => name.endsWith(".md"));
  return Promise.all(
    names.toSorted().map(async (name) => ({
      name,
      text: await readFile(join(settings.CONFIG_DIR, name), "utf8"),
    })),
  );
}

/**
 * Secrets are files the cluster mounts, read on use. The keys of the main
 * model and of MCP servers are used at the start only: `bootstrap.sh` restarts
 * the pods when a secret changed.
 */
export function openSecrets(settings: Settings) {
  const storage = new MountedSecretsStorage({ directory: settings.SECRETS_DIR });
  const read = async (key: string): Promise<string> => {
    const value = await storage.get({ scope: SecretScope.global(), key });
    if (!value) throw new Error(`Secret ${key} is not mounted in ${settings.SECRETS_DIR}.`);
    return value;
  };
  return { storage, read };
}
