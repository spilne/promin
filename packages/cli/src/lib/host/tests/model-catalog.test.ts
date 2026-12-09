import { describe, expect, it } from "bun:test";
import type { LLMProvider } from "@promin/agent";
import { ProminConfigSchema } from "../../config/config-schema.ts";
import { buildModelCatalogItems, unconfiguredModelLlm } from "../model-catalog.ts";

const scripted: LLMProvider = { chat: async () => ({ content: "hi", finishReason: "stop" }) };

describe("buildModelCatalogItems", () => {
  it("lists only project models when no provider variable is set", () => {
    const config = ProminConfigSchema.parse({
      models: [{ provider: "scripted", id: "v1", llm: scripted }],
    });
    const items = buildModelCatalogItems({ config, env: { ANTHROPIC_API_KEY: "  " } });
    expect(items.map((i) => `${i.provider}/${i.id}`)).toEqual(["scripted/v1"]);
    expect(items[0]?.llm).toBe(scripted);
  });

  it("enables each provider whose variable is set, under the configured names", () => {
    const config = ProminConfigSchema.parse({
      providers: {
        anthropic: { apiKeyEnv: "MY_ANTHROPIC", models: ["a1"] },
        openai: { models: ["o1", "o2"] },
        ollama: { models: ["l1"] },
      },
    });
    const items = buildModelCatalogItems({
      config,
      env: { MY_ANTHROPIC: "k", OPENAI_API_KEY: "k", OLLAMA_URL: "http://localhost:11434" },
    });
    expect(items.map((i) => `${i.provider}/${i.id}`)).toEqual([
      "anthropic/a1",
      "openai/o1",
      "openai/o2",
      "ollama/l1",
    ]);
  });

  it("lets a project model shadow a built-in one with the same key", () => {
    const config = ProminConfigSchema.parse({
      providers: { openai: { models: ["gpt"] } },
      models: [{ provider: "openai", id: "gpt", llm: scripted }],
    });
    const items = buildModelCatalogItems({ config, env: { OPENAI_API_KEY: "k" } });
    expect(items).toHaveLength(1);
    expect(items[0]?.llm).toBe(scripted);
  });
});

describe("unconfiguredModelLlm", () => {
  it("answers with what to configure instead of failing", async () => {
    const response = await unconfiguredModelLlm({ provider: "anthropic", id: "x" }).chat({
      messages: [{ role: "user", content: "hi" }],
    });
    expect(response.finishReason).toBe("stop");
    expect(response.content).toContain("anthropic/x");
    expect(response.content).toContain("ANTHROPIC_API_KEY");
  });
});
