import { afterEach, describe, expect, it } from "bun:test";
import { existsSync } from "node:fs";
import { rm } from "node:fs/promises";
import path from "node:path";
import { resolveProminConfig } from "../../config/load-config.ts";
import { HostConfigError, startProjectHost, type ProjectHost } from "../project-host.ts";
import { quiet, tempProject, toolCaller } from "./temp-project.ts";

describe("startProjectHost", () => {
  let dir: string | undefined;
  let host: ProjectHost | undefined;
  afterEach(async () => {
    await host?.stop();
    host = undefined;
    if (dir) await rm(dir, { recursive: true, force: true });
    dir = undefined;
  });

  it("dev: discovers the project and serves it on SQLite under .promin", async () => {
    dir = await tempProject();
    const project = resolveProminConfig({
      root: dir,
      input: { port: 0, models: [{ provider: "test", id: "tool-caller", llm: toolCaller }] },
      configFile: null,
    });
    host = await startProjectHost({ project, mode: "dev", env: {}, logger: quiet, uiDir: null });

    expect(host.hostname).toBe("127.0.0.1");
    expect(host.storage).toEqual({ kind: "sqlite", location: path.join(dir, ".promin", "dev.db") });
    expect(existsSync(path.join(dir, ".promin", "dev.db"))).toBe(true);
    expect(await host.summary()).toEqual({
      agents: ["helper"],
      tools: ["now"],
      skills: [],
      workflows: ["hello"],
      evalSuites: ["helper-suite"],
      models: ["test/tool-caller"],
    });

    const agents = (await (await fetch(`${host.url}/api/agents`)).json()) as {
      agents: Array<{ id: string }>;
    };
    expect(agents.agents.map((a) => a.id)).toEqual(["helper"]);
    const invoked = await fetch(`${host.url}/api/agents/helper/invoke`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ task: "time?", namespaceId: "default", resourceId: "me" }),
    });
    expect(invoked.status).toBe(200);
    expect(((await invoked.json()) as { text: string }).text).toBe('tool said {"at":"noon"}');

    const url = host.url;
    await host.stop();
    await host.stop();
    await expect(fetch(`${url}/api/health`)).rejects.toThrow();
  });

  it("start: refuses to serve without operator keys", async () => {
    dir = await tempProject();
    const project = resolveProminConfig({ root: dir, input: { port: 0 }, configFile: null });
    await expect(
      startProjectHost({ project, mode: "start", env: {}, logger: quiet, uiDir: null }),
    ).rejects.toBeInstanceOf(HostConfigError);
    expect(existsSync(path.join(dir, ".promin"))).toBe(false);
  });

  it("start: guards /api with the operator key and keeps data in the configured SQLite file", async () => {
    dir = await tempProject();
    const project = resolveProminConfig({
      root: dir,
      input: { port: 0, hostname: "127.0.0.1", storage: { sqlitePath: "data/app.db" } },
      configFile: null,
    });
    host = await startProjectHost({
      project,
      mode: "start",
      env: { ZORYA_API_KEY: "secret-key" },
      logger: quiet,
      uiDir: null,
    });
    expect(host.storage.location).toBe(path.join(dir, "data", "app.db"));
    expect((await fetch(`${host.url}/api/health`)).status).toBe(200);
    expect((await fetch(`${host.url}/api/agents`)).status).toBe(401);
    const authorized = await fetch(`${host.url}/api/agents`, {
      headers: { authorization: "Bearer secret-key" },
    });
    expect(authorized.status).toBe(200);
  });
});
