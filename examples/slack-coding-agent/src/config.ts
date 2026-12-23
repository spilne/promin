import { readFile } from "node:fs/promises";
import { MountedSecretsStorage, SecretScope } from "@promin/agent";
import { z } from "zod";

const RepositorySchema = z
  .object({
    name: z.string().regex(/^[a-z0-9][a-z0-9-]{0,40}$/),
    /** Tells the model what is in it and how to test it. */
    description: z.string(),
    /** Any URL the worker can push to. Pull requests need a GitHub HTTPS URL. */
    url: z.string(),
    branch: z.string().default("main"),
    image: z.string(),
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
  .refine((r) => r.commit ?? r.mirror, "Give the commit that the image holds.");
export type Repository = z.infer<typeof RepositorySchema>;

const EnvSchema = z.object({
  SECRETS_DIR: z.string().default("/secrets"),
  CATALOG_FILE: z.string().default("/config/repositories.json"),
  MIGRATIONS_DIR: z.string().default("/app/migrations"),
  SANDBOX_NAMESPACE: z.string().default("slack-agent-sandboxes"),
  /** Optional gVisor or Kata class for repositories you do not trust. */
  SANDBOX_RUNTIME_CLASS: z.string().optional(),
  SANDBOX_NETWORK: z.enum(["interface", "policy"]).default("interface"),
  SANDBOX_CPU: z.string().default("2"),
  SANDBOX_MEMORY: z.string().default("4Gi"),
  SANDBOX_DISK: z.string().default("10Gi"),
  SANDBOX_PULL_POLICY: z.enum(["Always", "IfNotPresent", "Never"]).default("IfNotPresent"),
  /** Claim with the repository mirrors, mounted read-only at /shared. */
  SHARED_VOLUME_CLAIM: z.string().optional(),
  ANTHROPIC_BASE_URL: z.string().default("https://api.anthropic.com"),
  MODEL: z.string().default("claude-opus-5-6"),
  MAX_TURNS_PER_WORKER: z.coerce.number().int().positive().default(4),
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

export async function readCatalog(settings: Settings): Promise<Repository[]> {
  const catalog = z
    .array(RepositorySchema)
    .min(1)
    .parse(JSON.parse(await readFile(settings.CATALOG_FILE, "utf8")));
  if (new Set(catalog.map((r) => r.name)).size !== catalog.length) {
    throw new Error("Repository names must be unique.");
  }
  return catalog;
}

/** Secrets are files the cluster mounts. They are read on use, so a rotated one is picked up. */
export function secretReader(settings: Settings) {
  const storage = new MountedSecretsStorage({ directory: settings.SECRETS_DIR });
  return async (key: string): Promise<string> => {
    const value = await storage.get({ scope: SecretScope.global(), key });
    if (!value) throw new Error(`Secret ${key} is not mounted in ${settings.SECRETS_DIR}.`);
    return value;
  };
}
