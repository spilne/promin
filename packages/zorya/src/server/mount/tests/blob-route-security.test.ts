import { describe, expect, it } from "bun:test";
import { InMemoryBlobStore } from "@promin/workflow";
import { Router, type ResolvedRouteAccess } from "../../router.ts";
import { mountBlobs } from "../mount-blobs.ts";

const REF = `sha256-${"a".repeat(64)}`;

describe("blob route security declarations", () => {
  it("needs thread:send to upload and thread:read to download, in the named namespace", async () => {
    const accesses: Array<{ route: string; access: ResolvedRouteAccess }> = [];
    const router = new Router({
      accessGuard: ({ request, access }) => {
        accesses.push({ route: `${request.method} ${new URL(request.url).pathname}`, access });
        return new Response(null, { status: 403 });
      },
    });
    mountBlobs({
      router,
      blobs: new InMemoryBlobStore(),
      namespaces: undefined,
      authorizeScope: undefined,
    });
    expect(router.uncoveredRoutes()).toEqual([]);

    for (const [method, path] of [
      ["POST", "/api/blobs?namespaceId=team-a"],
      ["GET", `/api/blobs/${REF}?namespaceId=team-a`],
      ["HEAD", `/api/blobs/${REF}?namespaceId=team-a`],
    ] as const) {
      const res = await router.handle(new Request(`http://zorya.test${path}`, { method }));
      expect(res.status, `${method} ${path}`).toBe(403);
    }
    const summary = accesses.map(({ route, access }) =>
      access.kind === "protected"
        ? {
            route,
            permission: `${access.permission.resource}:${access.permission.action}`,
            namespaceId: access.target.resource.namespaceId,
          }
        : { route, kind: access.kind },
    );
    expect(summary).toEqual([
      { route: "POST /api/blobs", permission: "thread:send", namespaceId: "team-a" },
      { route: `GET /api/blobs/${REF}`, permission: "thread:read", namespaceId: "team-a" },
      { route: `HEAD /api/blobs/${REF}`, permission: "thread:read", namespaceId: "team-a" },
    ]);
  });

  it("rejects a duplicated namespace before the guard runs", async () => {
    let guarded = false;
    const router = new Router({
      accessGuard: () => {
        guarded = true;
        return undefined;
      },
    });
    mountBlobs({
      router,
      blobs: new InMemoryBlobStore(),
      namespaces: undefined,
      authorizeScope: undefined,
    });
    const res = await router.handle(
      new Request(`http://zorya.test/api/blobs/${REF}?namespaceId=team-a&namespaceId=team-b`),
    );
    expect(res.status).toBe(400);
    expect(guarded).toBe(false);
  });
});
