import { afterEach, expect, it } from "bun:test";
import { existsSync } from "node:fs";
import { rm } from "node:fs/promises";
import path from "node:path";
import { postgresDescribe } from "@promin/postgres/testing";
import { resolveProminConfig } from "../../config/load-config.ts";
import { startProjectHost, type ProjectHost } from "../project-host.ts";
import { quiet, tempProject, toolCaller } from "./temp-project.ts";

postgresDescribe("startProjectHost on Postgres", (pg) => {
  let dir: string | undefined;
  let host: ProjectHost | undefined;
  afterEach(async () => {
    await host?.stop();
    host = undefined;
    if (dir) await rm(dir, { recursive: true, force: true });
    dir = undefined;
  });

  it("start: migrates the database named by DATABASE_URL and keeps every store on it", async () => {
    dir = await tempProject();
    const project = resolveProminConfig({
      root: dir,
      input: {
        port: 0,
        hostname: "127.0.0.1",
        models: [{ provider: "test", id: "tool-caller", llm: toolCaller }],
      },
      configFile: null,
    });
    const env = { DATABASE_URL: pg.url, ZORYA_API_KEY: "key" };
    host = await startProjectHost({ project, mode: "start", env, logger: quiet, uiDir: null });
    expect(host.storage.kind).toBe("postgres");
    expect(host.storage.location).not.toContain("test@");
    expect(host.blobs).toEqual(host.storage);
    expect(existsSync(path.join(dir, ".promin"))).toBe(false);
    expect((await host.summary()).agents).toEqual(["helper"]);

    const headers = { "content-type": "application/json", authorization: "Bearer key" };
    const invoked = await fetch(`${host.url}/api/agents/helper/invoke`, {
      method: "POST",
      headers,
      body: JSON.stringify({ task: "time?", namespaceId: "default", resourceId: "me" }),
    });
    expect(((await invoked.json()) as { text: string }).text).toBe('tool said {"at":"noon"}');

    // Attachments are stored in the same database.
    const uploaded = await fetch(`${host.url}/api/blobs?namespaceId=default`, {
      method: "POST",
      headers: { authorization: "Bearer key", "content-type": "application/pdf" },
      body: new TextEncoder().encode("%PDF-1.7"),
    });
    expect(uploaded.status).toBe(201);
    const { ref } = (await uploaded.json()) as { ref: string };
    const downloaded = await fetch(`${host.url}/api/blobs/${ref}?namespaceId=default`, {
      headers: { authorization: "Bearer key" },
    });
    expect(await downloaded.text()).toBe("%PDF-1.7");
    expect(downloaded.headers.get("content-disposition")).toBe("attachment");

    // A second boot on the same database finds the agent already registered.
    await host.stop();
    host = await startProjectHost({ project, mode: "start", env, logger: quiet, uiDir: null });
    const versions = await fetch(`${host.url}/api/agents/helper/versions`, { headers });
    expect(((await versions.json()) as { versions: unknown[] }).versions).toHaveLength(1);
  }, 60_000);
});
