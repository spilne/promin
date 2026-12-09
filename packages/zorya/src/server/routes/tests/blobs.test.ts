// ---------------------------------------------------------------------------
// `/api/blobs` through `ZoryaServer.handle`: uploads and downloads in a
// namespace, dedup by content, namespace isolation, the download headers
// that keep a browser from running a blob, refusals, the routes being off
// without a store, and a chat turn's inline image landing in the store as a
// blob ref the thread's messages keep and the dashboard downloads.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import type { ContentPart, LLMProvider, Message } from "@promin/agent";
import {
  InMemoryBlobStore,
  InMemoryNamespaceRegistry,
  InMemoryWorkflowStorage,
  createWorkflowRunner,
  type BlobInfo,
} from "@promin/workflow";
import { ZoryaServer } from "../../server.ts";
import { LocalWorkflows } from "../../services/workflows/local-workflows.ts";
import type { ScopeAuthorizer } from "../agent-gateway-kit.ts";
import type { ThreadMessagesResponse } from "../agents/agent-gateway-deps.ts";
import { bootAgents, jsonOf, req, type HarnessOpts } from "./agent-gateway-harness.ts";

const PNG = new Uint8Array([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 1, 2, 3]);

async function boot(opts: HarnessOpts = {}) {
  const blobs = new InMemoryBlobStore();
  const h = await bootAgents({ blobs, ...opts });
  return { ...h, blobs };
}

function upload(params: {
  data: Uint8Array<ArrayBuffer>;
  namespaceId?: string;
  contentType?: string;
  headers?: Record<string, string>;
}): Request {
  const query = params.namespaceId === undefined ? "" : `?namespaceId=${params.namespaceId}`;
  return new Request(`http://test/api/blobs${query}`, {
    method: "POST",
    headers: {
      ...(params.contentType !== undefined && { "content-type": params.contentType }),
      ...params.headers,
    },
    body: params.data,
  });
}

function download(params: {
  ref: string;
  namespaceId?: string;
  method?: "GET" | "HEAD";
  headers?: Record<string, string>;
}): Request {
  const query = params.namespaceId === undefined ? "" : `?namespaceId=${params.namespaceId}`;
  return new Request(`http://test/api/blobs/${params.ref}${query}`, {
    method: params.method ?? "GET",
    headers: params.headers ?? {},
  });
}

const UNKNOWN_REF = `sha256-${"0".repeat(64)}`;

describe("blob routes — upload and download", () => {
  it("round-trips bytes with their media type", async () => {
    const { server } = await boot();
    const up = await server.handle(
      upload({ data: PNG, namespaceId: "ns", contentType: "image/png" }),
    );
    expect(up.status).toBe(201);
    const info = await jsonOf<BlobInfo>(up);
    expect(info.ref).toMatch(/^sha256-[0-9a-f]{64}$/);
    expect(info).toMatchObject({ mediaType: "image/png", size: PNG.byteLength });

    const down = await server.handle(download({ ref: info.ref, namespaceId: "ns" }));
    expect(down.status).toBe(200);
    expect(new Uint8Array(await down.arrayBuffer())).toEqual(PNG);
    expect(down.headers.get("content-type")).toBe("image/png");
    expect(down.headers.get("content-length")).toBe(String(PNG.byteLength));
    expect(down.headers.get("etag")).toBe(`"${info.ref}"`);
    expect(down.headers.get("cache-control")).toBe("private, max-age=31536000, immutable");
    expect(down.headers.get("x-content-type-options")).toBe("nosniff");
    expect(down.headers.get("content-security-policy")).toBe("sandbox; default-src 'none'");
    expect(down.headers.get("content-disposition")).toBe("inline");
  });

  it("stores the same bytes once and returns the first upload's info", async () => {
    const { server, blobs } = await boot();
    const first = await jsonOf<BlobInfo>(
      await server.handle(upload({ data: PNG, namespaceId: "ns", contentType: "image/png" })),
    );
    const second = await server.handle(
      upload({ data: PNG, namespaceId: "ns", contentType: "application/octet-stream" }),
    );
    expect(second.status).toBe(201);
    expect(await jsonOf<BlobInfo>(second)).toEqual(first);
    expect((await blobs.list({ scope: "ns" })).blobs).toHaveLength(1);
  });

  it("drops Content-Type parameters and lowercases the media type", async () => {
    const { server } = await boot();
    const res = await server.handle(
      upload({
        data: new TextEncoder().encode("hello"),
        namespaceId: "ns",
        contentType: "Text/Plain; charset=utf-8",
      }),
    );
    expect(res.status).toBe(201);
    expect((await jsonOf<BlobInfo>(res)).mediaType).toBe("text/plain");
  });

  it("answers HEAD with the headers and no body", async () => {
    const { server } = await boot();
    const info = await jsonOf<BlobInfo>(
      await server.handle(upload({ data: PNG, namespaceId: "ns", contentType: "image/png" })),
    );
    const res = await server.handle(download({ ref: info.ref, namespaceId: "ns", method: "HEAD" }));
    expect(res.status).toBe(200);
    expect(res.headers.get("content-type")).toBe("image/png");
    expect(res.headers.get("content-length")).toBe(String(PNG.byteLength));
    expect(res.headers.get("etag")).toBe(`"${info.ref}"`);
    expect((await res.arrayBuffer()).byteLength).toBe(0);
  });

  it("answers a matching If-None-Match with 304", async () => {
    const { server } = await boot();
    const info = await jsonOf<BlobInfo>(
      await server.handle(upload({ data: PNG, namespaceId: "ns", contentType: "image/png" })),
    );
    const res = await server.handle(
      download({ ref: info.ref, namespaceId: "ns", headers: { "if-none-match": `"${info.ref}"` } }),
    );
    expect(res.status).toBe(304);
    expect(res.headers.get("etag")).toBe(`"${info.ref}"`);
  });
});

describe("blob routes — download headers", () => {
  for (const [mediaType, disposition] of [
    ["image/jpeg", "inline"],
    ["image/gif", "inline"],
    ["image/webp", "inline"],
    ["image/svg+xml", "attachment"],
    ["text/html", "attachment"],
    ["application/pdf", "attachment"],
  ] as const) {
    it(`serves ${mediaType} as ${disposition}`, async () => {
      const { server } = await boot();
      const info = await jsonOf<BlobInfo>(
        await server.handle(
          upload({
            data: new TextEncoder().encode(`<svg onload="alert(1)">${mediaType}</svg>`),
            namespaceId: "ns",
            contentType: mediaType,
          }),
        ),
      );
      const res = await server.handle(download({ ref: info.ref, namespaceId: "ns" }));
      expect(res.headers.get("content-disposition")).toBe(disposition);
      expect(res.headers.get("x-content-type-options")).toBe("nosniff");
      expect(res.headers.get("content-security-policy")).toBe("sandbox; default-src 'none'");
    });
  }
});

describe("blob routes — scoping", () => {
  it("resolves a ref only in the namespace it was uploaded to", async () => {
    const { server } = await boot();
    const info = await jsonOf<BlobInfo>(
      await server.handle(upload({ data: PNG, namespaceId: "team-a", contentType: "image/png" })),
    );
    const other = await server.handle(download({ ref: info.ref, namespaceId: "team-b" }));
    expect(other.status).toBe(404);
    expect((await jsonOf<{ error: string }>(other)).error).toBe("blob_not_found");
    const head = await server.handle(
      download({ ref: info.ref, namespaceId: "team-b", method: "HEAD" }),
    );
    expect(head.status).toBe(404);
  });

  it("asks the scope authorizer for the namespace of uploads and downloads", async () => {
    const authorizeScope: ScopeAuthorizer = ({ req: r, scope }) =>
      scope.kind !== "operator" && r.headers.get("x-tenant") === scope.namespaceId;
    const { server } = await boot({ authorizeScope });
    const asAcme = { "x-tenant": "acme" };
    const info = await jsonOf<BlobInfo>(
      await server.handle(
        upload({ data: PNG, namespaceId: "acme", contentType: "image/png", headers: asAcme }),
      ),
    );
    const foreignUpload = await server.handle(
      upload({ data: PNG, namespaceId: "globex", contentType: "image/png", headers: asAcme }),
    );
    expect(foreignUpload.status).toBe(403);
    expect((await jsonOf<{ error: string }>(foreignUpload)).error).toBe("scope_forbidden");
    const foreignDownload = await server.handle(
      download({ ref: info.ref, namespaceId: "acme", headers: { "x-tenant": "globex" } }),
    );
    expect(foreignDownload.status).toBe(403);
    const own = await server.handle(
      download({ ref: info.ref, namespaceId: "acme", headers: asAcme }),
    );
    expect(own.status).toBe(200);
  });

  it("refuses uploads into an unregistered or archived namespace, but still serves downloads", async () => {
    const namespaces = new InMemoryNamespaceRegistry();
    await namespaces.create({ id: "live" });
    const { server } = await boot({ namespaces });
    const unknown = await server.handle(
      upload({ data: PNG, namespaceId: "ghost", contentType: "image/png" }),
    );
    expect(unknown.status).toBe(404);
    expect((await jsonOf<{ error: string }>(unknown)).error).toBe("namespace_not_found");

    const info = await jsonOf<BlobInfo>(
      await server.handle(upload({ data: PNG, namespaceId: "live", contentType: "image/png" })),
    );
    await namespaces.update({ id: "live", patch: { status: "archived" } });
    const archived = await server.handle(
      upload({ data: new Uint8Array([9]), namespaceId: "live", contentType: "image/png" }),
    );
    expect(archived.status).toBe(409);
    const read = await server.handle(download({ ref: info.ref, namespaceId: "live" }));
    expect(read.status).toBe(200);
  });
});

describe("blob routes — refusals", () => {
  it("answers an unknown ref with 404 and a malformed one with 400", async () => {
    const { server } = await boot();
    const missing = await server.handle(download({ ref: UNKNOWN_REF, namespaceId: "ns" }));
    expect(missing.status).toBe(404);
    for (const ref of ["nope", `sha256-${"A".repeat(64)}`, `sha1-${"0".repeat(40)}`]) {
      const res = await server.handle(download({ ref, namespaceId: "ns" }));
      expect(res.status, ref).toBe(400);
      expect((await jsonOf<{ error: string }>(res)).error).toBe("invalid_blob_ref");
    }
  });

  it("needs a namespace on every route", async () => {
    const { server } = await boot();
    const up = await server.handle(upload({ data: PNG, contentType: "image/png" }));
    expect(up.status).toBe(400);
    expect((await jsonOf<{ error: string }>(up)).error).toBe("missing_namespaceId");
    const down = await server.handle(download({ ref: UNKNOWN_REF }));
    expect(down.status).toBe(400);
  });

  it("needs a valid Content-Type and a non-empty body", async () => {
    const { server } = await boot();
    const codes: string[] = [];
    for (const r of [
      upload({ data: PNG, namespaceId: "ns" }),
      upload({ data: PNG, namespaceId: "ns", contentType: "not a type" }),
      upload({ data: new Uint8Array(), namespaceId: "ns", contentType: "image/png" }),
    ]) {
      const res = await server.handle(r);
      expect(res.status).toBe(400);
      codes.push((await jsonOf<{ error: string }>(res)).error);
    }
    expect(codes).toEqual(["missing_media_type", "invalid_media_type", "missing_body"]);
  });

  it("answers 404 when the server has no blob store", async () => {
    const storage = new InMemoryWorkflowStorage();
    const server = new ZoryaServer({
      insecure: true,
      workflows: new LocalWorkflows({
        storage,
        runner: createWorkflowRunner({ storage }),
        definitions: {},
        sleepScanIntervalMs: 0,
      }),
    });
    const up = await server.handle(
      upload({ data: PNG, namespaceId: "ns", contentType: "image/png" }),
    );
    expect(up.status).toBe(404);
    const down = await server.handle(download({ ref: UNKNOWN_REF, namespaceId: "ns" }));
    expect(down.status).toBe(404);
  });
});

describe("blob routes — chat attachments end to end", () => {
  it("keeps a turn's inline image as a blob ref and serves it back", async () => {
    // 16 KiB of image bytes: above the 8 KiB offload threshold.
    const bytes = new Uint8Array(16 * 1024).map((_, i) => (i * 31) % 251);
    const base64 = Buffer.from(bytes).toString("base64");
    let seen: Message["content"] | undefined;
    const llm: LLMProvider = {
      chat: async ({ messages }) => {
        seen = messages.findLast((m) => m.role === "user")?.content;
        return { content: "a pattern", finishReason: "stop" };
      },
    };
    const { server, blobs } = await boot({ llm });

    const sent = await server.handle(
      req("POST", "/api/agents/support/threads/t1", {
        task: [
          { type: "text", text: "what is this?" },
          { type: "image", source: { type: "base64", mediaType: "image/png", data: base64 } },
        ],
        namespaceId: "ns",
        resourceId: "alice",
      }),
    );
    expect(sent.status).toBe(200);

    // The model saw the bytes inline again.
    expect(seen).toEqual([
      { type: "text", text: "what is this?" },
      { type: "image", source: { type: "base64", mediaType: "image/png", data: base64 } },
    ]);

    // The thread keeps a ref, not the bytes.
    const page = await jsonOf<ThreadMessagesResponse>(
      await server.handle(
        req("GET", "/api/agents/support/threads/t1/messages?namespaceId=ns&resourceId=alice"),
      ),
    );
    const user = page.messages.find((m) => m.role === "user");
    const parts = user?.content as ReadonlyArray<ContentPart>;
    const image = parts.find((p) => p.type === "image");
    expect(image?.type === "image" && image.source.type).toBe("blob");
    if (image?.type !== "image" || image.source.type !== "blob") throw new Error("no blob part");
    expect(image.source).toMatchObject({ mediaType: "image/png", size: bytes.byteLength });
    expect(JSON.stringify(page)).not.toContain(base64);

    // It is in the turn's namespace and downloads through the blob route.
    expect(await blobs.head({ scope: "ns", ref: image.source.ref })).not.toBeNull();
    const down = await server.handle(download({ ref: image.source.ref, namespaceId: "ns" }));
    expect(down.status).toBe(200);
    expect(down.headers.get("content-type")).toBe("image/png");
    expect(new Uint8Array(await down.arrayBuffer())).toEqual(bytes);
  });

  it("sends an uploaded blob as a turn's image part", async () => {
    let seen: Message["content"] | undefined;
    const llm: LLMProvider = {
      chat: async ({ messages }) => {
        seen = messages.findLast((m) => m.role === "user")?.content;
        return { content: "ok", finishReason: "stop" };
      },
    };
    const { server } = await boot({ llm });
    const info = await jsonOf<BlobInfo>(
      await server.handle(upload({ data: PNG, namespaceId: "ns", contentType: "image/png" })),
    );
    const sent = await server.handle(
      req("POST", "/api/agents/support/threads/t1", {
        task: [
          { type: "text", text: "look" },
          {
            type: "image",
            source: { type: "blob", ref: info.ref, mediaType: info.mediaType, size: info.size },
          },
        ],
        namespaceId: "ns",
        resourceId: "alice",
      }),
    );
    expect(sent.status).toBe(200);
    expect(seen).toEqual([
      { type: "text", text: "look" },
      {
        type: "image",
        source: {
          type: "base64",
          mediaType: "image/png",
          data: Buffer.from(PNG).toString("base64"),
        },
      },
    ]);
  });
});
