import { describe, expect, it } from "bun:test";
import {
  FakeWallClock,
  InMemoryNamespaceRegistry,
  InMemoryWorkflowStorage,
  createWorkflowRunner,
  type CreateNamespaceInput,
} from "@promin/workflow";
import { provisionZoryaBootstrap } from "../../index.ts";
import { ZoryaServer } from "../server.ts";
import { LocalWorkflows } from "../services/workflows/local-workflows.ts";

const bootstrap = {
  tenants: [
    { id: "acme", displayName: "Acme", namespaces: [{ id: "production" }] },
    { id: "globex", displayName: "Globex", namespaces: [{ id: "production" }] },
  ],
};

function builder() {
  const storage = new InMemoryWorkflowStorage();
  return ZoryaServer.builder()
    .apiKeys(["operator-key"])
    .workflows(
      new LocalWorkflows({ storage, runner: createWorkflowRunner({ storage }), definitions: {} }),
    );
}

function request(path: string): Request {
  return new Request(`http://zorya.local${path}`, {
    headers: { Authorization: "Bearer operator-key" },
  });
}

describe("Zorya bootstrap", () => {
  it("gates requests and readiness until the configured namespaces exist", async () => {
    const namespaces = new InMemoryNamespaceRegistry();
    const server = builder().namespaces(namespaces).bootstrap(bootstrap).build();
    try {
      expect((await server.handle(request("/api/ready"))).status).toBe(503);
      expect((await server.handle(request("/api/health"))).status).toBe(200);
      expect((await server.handle(request("/api/namespaces"))).status).toBe(503);
      server.start();
      await server.ready();
      expect((await server.handle(request("/api/ready"))).status).toBe(200);
      expect(await namespaces.get("tenant:acme")).toMatchObject({ displayName: "Acme" });
      expect(await namespaces.get("tenant:acme:production")).toMatchObject({
        displayName: "production",
      });
      expect(await namespaces.get("tenant:globex:production")).toMatchObject({
        displayName: "production",
      });
    } finally {
      await server.stop();
    }
  });

  it("preserves existing state across concurrent provisioning and reruns", async () => {
    const namespaces = new InMemoryNamespaceRegistry();
    await Promise.all([
      provisionZoryaBootstrap(namespaces, bootstrap),
      provisionZoryaBootstrap(namespaces, bootstrap),
    ]);
    const edited = await namespaces.update({
      id: "tenant:acme:production",
      patch: { displayName: "Operations", status: "archived" },
    });
    await provisionZoryaBootstrap(namespaces, bootstrap);
    expect(await namespaces.list()).toHaveLength(4);
    expect(await namespaces.get(edited.id)).toEqual(edited);
  });

  it("keeps other services pending and retries a partially completed bootstrap", async () => {
    class FailingOnceRegistry extends InMemoryNamespaceRegistry {
      private failed = false;

      override async create(input: CreateNamespaceInput) {
        if (input.id === "tenant:acme:production" && !this.failed) {
          this.failed = true;
          throw new Error("temporary namespace store failure");
        }
        return super.create(input);
      }
    }

    const namespaces = new FailingOnceRegistry();
    const clock = FakeWallClock.create(0);
    const retrying = Promise.withResolvers<void>();
    const server = builder()
      .namespaces(namespaces)
      .bootstrap(bootstrap)
      .clock(clock)
      .startRetry({ initialDelayMs: 10 })
      .logger({ log() {}, warn() {}, error: () => retrying.resolve() })
      .build();
    try {
      server.start();
      await retrying.promise;
      expect(server.serviceStatuses()).toContainEqual({
        name: "workflows",
        state: "pending",
        attempts: 0,
      });
      expect((await server.handle(request("/api/ready"))).status).toBe(503);
      expect((await namespaces.list()).map(({ id }) => id)).toEqual(["tenant:acme"]);
      clock.advance(10);
      await server.ready();
      expect(await namespaces.list()).toHaveLength(4);
      expect((await server.handle(request("/api/ready"))).status).toBe(200);
    } finally {
      await server.stop();
    }
  });

  it("validates the complete configuration before writing records", async () => {
    const namespaces = new InMemoryNamespaceRegistry();
    await expect(
      provisionZoryaBootstrap(namespaces, {
        tenants: [{ id: "acme", namespaces: [{ id: "production" }, { id: "invalid:name" }] }],
      }),
    ).rejects.toThrow("invalid:name");
    expect(await namespaces.list()).toEqual([]);
    expect(() => builder().bootstrap(bootstrap).build()).toThrow("requires a namespace registry");
  });
});
