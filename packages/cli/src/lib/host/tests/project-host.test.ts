import { afterEach, describe, expect, it } from "bun:test";
import { existsSync } from "node:fs";
import { rm } from "node:fs/promises";
import path from "node:path";
import { InMemoryBlobStore, S3BlobStore } from "@promin/workflow";
import { ProminConfigSchema } from "../../config/config-schema.ts";
import { resolveProminConfig } from "../../config/load-config.ts";
import {
  HostConfigError,
  selectBlobStore,
  startProjectHost,
  type ProjectHost,
} from "../project-host.ts";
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
    expect(host.blobs).toEqual(host.storage);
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

  it("dev: serves attachments from the SQLite file and keeps a turn's inline image as a blob", async () => {
    dir = await tempProject();
    const project = resolveProminConfig({
      root: dir,
      input: { port: 0, models: [{ provider: "test", id: "tool-caller", llm: toolCaller }] },
      configFile: null,
    });
    host = await startProjectHost({ project, mode: "dev", env: {}, logger: quiet, uiDir: null });

    const bytes = new Uint8Array(12 * 1024).map((_, i) => i % 256);
    const uploaded = await fetch(`${host.url}/api/blobs?namespaceId=default`, {
      method: "POST",
      headers: { "content-type": "image/png" },
      body: bytes,
    });
    expect(uploaded.status).toBe(201);
    const info = (await uploaded.json()) as { ref: string; size: number };
    expect(info.size).toBe(bytes.byteLength);
    const downloaded = await fetch(`${host.url}/api/blobs/${info.ref}?namespaceId=default`);
    expect(new Uint8Array(await downloaded.arrayBuffer())).toEqual(bytes);

    const other = new Uint8Array(9 * 1024).fill(3);
    const sent = await fetch(`${host.url}/api/agents/helper/threads/t1`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        task: [
          { type: "text", text: "time?" },
          {
            type: "image",
            source: {
              type: "base64",
              mediaType: "image/png",
              data: Buffer.from(other).toString("base64"),
            },
          },
        ],
        namespaceId: "default",
        resourceId: "me",
      }),
    });
    expect(sent.status).toBe(200);
    const page = (await (
      await fetch(
        `${host.url}/api/agents/helper/threads/t1/messages?namespaceId=default&resourceId=me`,
      )
    ).json()) as {
      messages: Array<{ role: string; content: unknown }>;
    };
    const user = page.messages.find((m) => m.role === "user");
    expect(user?.content).toEqual([
      { type: "text", text: "time?" },
      {
        type: "image",
        source: {
          type: "blob",
          ref: expect.stringMatching(/^sha256-/),
          mediaType: "image/png",
          size: other.byteLength,
        },
      },
    ]);
  });
});

describe("selectBlobStore", () => {
  const stores = {
    kind: "sqlite" as const,
    location: "/data/promin.db",
    blobStore: new InMemoryBlobStore(),
  };
  const config = ProminConfigSchema.parse({ storage: { blobs: { s3Prefix: "attachments/" } } });

  it("keeps blobs in the database without a bucket, and always in dev", () => {
    for (const [mode, env] of [
      ["start", {}],
      ["dev", { PROMIN_BLOB_S3_BUCKET: "uploads" }],
    ] as const) {
      const blobs = selectBlobStore({ stores, mode, config, env });
      expect(blobs.kind).toBe("sqlite");
      expect(blobs.location).toBe("/data/promin.db");
      expect(blobs.store).toBe(stores.blobStore);
    }
  });

  it("start: uses the S3 bucket the bucket variable names", () => {
    const blobs = selectBlobStore({
      stores,
      mode: "start",
      config,
      env: {
        PROMIN_BLOB_S3_BUCKET: "uploads",
        S3_ENDPOINT: "http://127.0.0.1:9000",
        AWS_ACCESS_KEY_ID: "id",
        AWS_SECRET_ACCESS_KEY: "secret",
      },
    });
    expect(blobs.kind).toBe("s3");
    expect(blobs.location).toBe("s3://uploads/attachments/");
    expect(blobs.store).toBeInstanceOf(S3BlobStore);
  });
});
