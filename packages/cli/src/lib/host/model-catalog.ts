// ---------------------------------------------------------------------------
// The models a project host can serve: the project's own (`config.models`)
// plus each built-in provider whose environment variable is set.
// ---------------------------------------------------------------------------

import { anthropic, ollama, openai, type LLMProvider, type ModelCatalogItem } from "@promin/agent";
import type { ProminConfig } from "../config/config-schema.ts";

/** Environment variables, as `process.env` holds them. */
export type Env = Readonly<Record<string, string | undefined>>;

function envValue(params: { readonly env: Env; readonly name: string }): string | undefined {
  const value = params.env[params.name];
  return value === undefined || value.trim() === "" ? undefined : value;
}

/**
 * Catalog items for `config`: project models first, then Anthropic, OpenAI
 * and Ollama models for each provider whose variable is set in `env`. A
 * `(provider, id)` pair is listed once; the first occurrence wins.
 */
export function buildModelCatalogItems(params: {
  readonly config: ProminConfig;
  readonly env: Env;
}): ModelCatalogItem[] {
  const { config, env } = params;
  const items: ModelCatalogItem[] = config.models.map((m) => ({
    provider: m.provider,
    id: m.id,
    displayName: m.displayName ?? `${m.provider} · ${m.id}`,
    capabilities: ["chat", "tools"],
    // Project models are typically scripted stand-ins: free to run.
    pricing: { inputPerMillion: 0, outputPerMillion: 0 },
    llm: m.llm,
  }));

  const anthropicKey = envValue({ env, name: config.providers.anthropic.apiKeyEnv });
  if (anthropicKey !== undefined) {
    for (const id of config.providers.anthropic.models) {
      items.push({
        provider: "anthropic",
        id,
        displayName: `Anthropic · ${id}`,
        capabilities: ["chat", "tools", "stream"],
        llm: anthropic(id, { apiKey: anthropicKey }),
      });
    }
  }
  const openaiKey = envValue({ env, name: config.providers.openai.apiKeyEnv });
  if (openaiKey !== undefined) {
    for (const id of config.providers.openai.models) {
      items.push({
        provider: "openai",
        id,
        displayName: `OpenAI · ${id}`,
        capabilities: ["chat", "tools", "stream"],
        llm: openai(id, { apiKey: openaiKey }),
      });
    }
  }
  const ollamaUrl = envValue({ env, name: config.providers.ollama.baseUrlEnv });
  if (ollamaUrl !== undefined) {
    for (const id of config.providers.ollama.models) {
      items.push({
        provider: "ollama",
        id,
        displayName: `Ollama · ${id}`,
        capabilities: ["chat", "tools"],
        pricing: { inputPerMillion: 0, outputPerMillion: 0 },
        llm: ollama({ model: id, baseURL: ollamaUrl }),
      });
    }
  }

  const seen = new Set<string>();
  return items.filter((item) => {
    const key = `${item.provider}\u0000${item.id}`;
    if (seen.has(key)) return false;
    seen.add(key);
    return true;
  });
}

/**
 * Stands in for a model the host cannot serve: every turn answers with what
 * to configure, so a recipe naming an unavailable provider still runs (and
 * says why) instead of failing to resolve.
 */
export function unconfiguredModelLlm(params: {
  readonly provider: string;
  readonly id: string;
}): LLMProvider {
  const content =
    `No model is configured for ${params.provider}/${params.id}. ` +
    `Set the provider's API key (e.g. ANTHROPIC_API_KEY or OPENAI_API_KEY), ` +
    `or add the model to \`models\` in promin.config.ts.`;
  return {
    chat: async () => ({ content, finishReason: "stop" }),
  };
}
