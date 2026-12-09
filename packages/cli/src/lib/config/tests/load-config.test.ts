import { afterEach, describe, expect, it } from "bun:test";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import type { LLMProvider } from "@promin/agent";
import { ProminConfigSchema, defineConfig } from "../config-schema.ts";
import {
  ProminConfigError,
  findConfigFile,
  loadProminConfig,
  resolveProminConfig,
} from "../load-config.ts";

const scripted: LLMProvider = { chat: async () => ({ content: "hi", finishReason: "stop" }) };

describe("resolveProminConfig", () => {
  it("applies every default to an empty config and resolves paths against the root", () => {
    const resolved = resolveProminConfig({ root: "/work/app", input: undefined, configFile: null });
    expect(resolved.name).toBe("app");
    expect(resolved.config.port).toBe(4100);
    expect(resolved.config.hostname).toBeUndefined();
    expect(resolved.dataDir).toBe("/work/app/.promin");
    expect(resolved.dirs).toEqual({
      agents: "/work/app/src/agents",
      tools: "/work/app/src/tools",
      skills: "/work/app/src/skills",
      workflows: "/work/app/src/workflows",
      evals: "/work/app/src/evals",
    });
    expect(resolved.config.storage.postgresUrlEnv).toBe("DATABASE_URL");
    expect(resolved.config.providers.anthropic.apiKeyEnv).toBe("ANTHROPIC_API_KEY");
    expect(resolved.config.providers.openai.apiKeyEnv).toBe("OPENAI_API_KEY");
    expect(resolved.config.providers.ollama.baseUrlEnv).toBe("OLLAMA_URL");
    expect(resolved.config.auth).toEqual({
      apiKeyEnv: "ZORYA_API_KEY",
      workerApiKeyEnv: "ZORYA_WORKER_API_KEY",
      insecure: false,
    });
    expect(resolved.config.models).toEqual([]);
  });

  it("keeps defaults beside a partially set nested object", () => {
    const resolved = resolveProminConfig({
      root: "/work/app",
      input: defineConfig({ dirs: { agents: "agents" }, providers: { openai: { models: ["m"] } } }),
      configFile: null,
    });
    expect(resolved.dirs.agents).toBe("/work/app/agents");
    expect(resolved.dirs.tools).toBe("/work/app/src/tools");
    expect(resolved.config.providers.openai).toEqual({
      apiKeyEnv: "OPENAI_API_KEY",
      models: ["m"],
    });
  });

  it("prefers config name, then package name, then folder name", () => {
    const base = { root: "/work/app", configFile: null };
    expect(resolveProminConfig({ ...base, input: {}, packageName: "pkg" }).name).toBe("pkg");
    expect(resolveProminConfig({ ...base, input: { name: "cfg" }, packageName: "pkg" }).name).toBe(
      "cfg",
    );
  });

  it("lets command-line overrides win", () => {
    const resolved = resolveProminConfig({
      root: "/work/app",
      input: { port: 5000, hostname: "0.0.0.0" },
      configFile: null,
      overrides: { port: 0, hostname: "127.0.0.1" },
    });
    expect(resolved.config.port).toBe(0);
    expect(resolved.config.hostname).toBe("127.0.0.1");
  });

  it("accepts project models with an LLMProvider", () => {
    const parsed = ProminConfigSchema.parse({
      models: [{ provider: "s", id: "x", llm: scripted }],
    });
    expect(parsed.models[0]?.llm).toBe(scripted);
  });

  it("lists every problem of an invalid config", () => {
    let error: unknown;
    try {
      resolveProminConfig({
        root: "/work/app",
        input: { port: 70_000, dirz: {}, models: [{ provider: "s", id: "x", llm: {} }] },
        configFile: "/work/app/promin.config.ts",
      });
    } catch (err) {
      error = err;
    }
    expect(error).toBeInstanceOf(ProminConfigError);
    const message = (error as Error).message;
    expect(message).toContain("invalid promin.config.ts");
    expect(message).toContain("port");
    expect(message).toContain("dirz");
    expect(message).toContain("expected an LLMProvider");
  });
});

describe("loadProminConfig", () => {
  let dir: string | undefined;
  afterEach(async () => {
    if (dir) await rm(dir, { recursive: true, force: true });
    dir = undefined;
  });

  it("loads a project without a config file from defaults and its package name", async () => {
    dir = await mkdtemp(path.join(tmpdir(), "promin-config-"));
    await writeFile(path.join(dir, "package.json"), JSON.stringify({ name: "from-package" }));
    const resolved = await loadProminConfig({ dir });
    expect(resolved.configFile).toBeNull();
    expect(resolved.name).toBe("from-package");
  });

  it("imports and validates promin.config.ts", async () => {
    dir = await mkdtemp(path.join(tmpdir(), "promin-config-"));
    await writeFile(
      path.join(dir, "promin.config.ts"),
      'export default { name: "loaded", port: 4321, dataDir: "data" };\n',
    );
    expect(findConfigFile(dir)).toBe(path.join(dir, "promin.config.ts"));
    const resolved = await loadProminConfig({ dir, overrides: { hostname: "::1" } });
    expect(resolved.name).toBe("loaded");
    expect(resolved.config.port).toBe(4321);
    expect(resolved.config.hostname).toBe("::1");
    expect(resolved.dataDir).toBe(path.join(dir, "data"));
  });

  it("refuses a config file without a default export, and one that fails to import", async () => {
    dir = await mkdtemp(path.join(tmpdir(), "promin-config-"));
    await writeFile(path.join(dir, "promin.config.mjs"), "export const port = 1;\n");
    await expect(loadProminConfig({ dir })).rejects.toThrow("must default-export");
    await writeFile(path.join(dir, "promin.config.ts"), 'throw new Error("boom");\n');
    await expect(loadProminConfig({ dir })).rejects.toThrow(
      "failed to load promin.config.ts: boom",
    );
  });

  it("refuses a directory that does not exist", async () => {
    await expect(loadProminConfig({ dir: "/no/such/promin/project" })).rejects.toBeInstanceOf(
      ProminConfigError,
    );
  });
});
