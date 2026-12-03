// ---------------------------------------------------------------------------
// `authorizeScope` across the tenant-scoped surfaces that hang off the
// agents service: namespace memory writes, instance lists, scoped secrets
// (direct and via clone), DAG runs, and the owner a gateway binds into the
// scoped agent. The test authorizer admits a caller only into the
// namespace named by its `x-tenant` header, and never for agent
// "restricted"; operator scope (global secrets) only with `x-operator`.
// ---------------------------------------------------------------------------

import { describe, expect, it, spyOn } from "bun:test";
import {
  composeAgentInstanceId,
  type AgentScope,
  type RegisterDagInput,
  type RegisteredDag,
} from "@promin/agent";
import type { WorkflowState, WorkflowStorage } from "@promin/workflow";
import type { ScopeAuthorizer } from "../agent-gateway-kit.ts";
import {
  bootAgents,
  jsonOf,
  localBackend,
  req,
  type HarnessOpts,
} from "./agent-gateway-harness.ts";

const authorizeScope: ScopeAuthorizer = ({ req: r, scope }) =>
  scope.kind === "operator"
    ? r.headers.get("x-operator") === "yes"
    : r.headers.get("x-tenant") === scope.namespaceId && scope.agentId !== "restricted";

const asAcme = { "x-tenant": "acme" };
const asOperator = { "x-operator": "yes" };

/** Boot with the test authorizer; `bound` collects every scope an agent is bound to. */
async function boot(opts: HarnessOpts = {}) {
  const bound: AgentScope[] = [];
  const h = await bootAgents({
    authorizeScope,
    wrapAgent: (agent) => {
      const wrap = (current: typeof agent): typeof agent =>
        new Proxy(current, {
          get(target, prop) {
            if (prop === "withRetrieverAccess") {
              return (...args: unknown[]) =>
                wrap(Reflect.apply(target.withRetrieverAccess, target, args));
            }
            if (prop === "withScope") {
              return (scope: AgentScope) => {
                bound.push(scope);
                return target.withScope(scope);
              };
            }
            const value = Reflect.get(target, prop, target);
            return typeof value === "function" ? value.bind(target) : value;
          },
        });
      return wrap(agent);
    },
    ...opts,
  });
  return { ...h, bound };
}

/** Wait (bounded by event-loop turns) until the run has ended. */
async function settledRun(params: {
  storage: WorkflowStorage;
  workflowId: string;
}): Promise<WorkflowState> {
  for (let i = 0; i < 5_000; i++) {
    const state = await params.storage.loadWorkflow(params.workflowId);
    if (state && (state.status === "completed" || state.status === "failed")) return state;
    await new Promise((r) => setTimeout(r, 0));
  }
  throw new Error(`run ${params.workflowId} never ended`);
}

async function errorOf(res: Response): Promise<string> {
  return (await jsonOf<{ error: string }>(res)).error;
}

describe("namespace memory writes", () => {
  it("PATCH, add fact and delete fact need the caller to own the namespace", async () => {
    const { server, memory } = await boot();
    const fact = await memory.appendNamespaceFact("globex", {
      text: "globex secret",
      source: "operator",
    });

    const patch = await server.handle(
      req("PATCH", "/api/memory/namespace/globex", { staticRules: "pwned" }, asAcme),
    );
    expect(patch.status).toBe(403);
    expect(await errorOf(patch)).toBe("scope_forbidden");
    const add = await server.handle(
      req("POST", "/api/memory/namespace/globex/facts", { text: "injected" }, asAcme),
    );
    expect(add.status).toBe(403);
    const del = await server.handle(
      req("DELETE", `/api/memory/namespace/globex/facts/${fact.id}`, undefined, asAcme),
    );
    expect(del.status).toBe(403);

    expect((await memory.getNamespace("globex"))?.staticRules ?? null).toBeNull();
    expect((await memory.listNamespaceFacts("globex")).map((f) => f.text)).toEqual([
      "globex secret",
    ]);

    const own = await server.handle(
      req("POST", "/api/memory/namespace/acme/facts", { text: "ours" }, asAcme),
    );
    expect(own.status).toBe(201);
    const ownPatch = await server.handle(
      req("PATCH", "/api/memory/namespace/acme", { staticRules: "rules" }, asAcme),
    );
    expect(ownPatch.status).toBe(200);
  });
});

describe("instance lists", () => {
  it("must name a namespace the caller owns", async () => {
    const { server, instances } = await boot();
    await instances.resolveOrCreate({
      registeredAgentId: "support",
      namespaceId: "globex",
      ownerId: "carol",
    });
    for (const path of ["/api/instances", "/api/agents/support/instances"]) {
      const unscoped = await server.handle(req("GET", path, undefined, asAcme));
      expect([path, unscoped.status]).toEqual([path, 400]);
      expect(await errorOf(unscoped)).toBe("missing_namespaceId");
      const foreign = await server.handle(
        req("GET", `${path}?namespaceId=globex`, undefined, asAcme),
      );
      expect([path, foreign.status]).toEqual([path, 403]);
      const own = await server.handle(req("GET", `${path}?namespaceId=acme`, undefined, asAcme));
      expect([path, own.status]).toEqual([path, 200]);
      expect((await jsonOf<{ instances: unknown[] }>(own)).instances).toEqual([]);
    }
  });
});

describe("scoped secrets", () => {
  it("list, store and delete need the caller to own the secret's namespace", async () => {
    const { server, secrets } = await boot({ secrets: true });
    const globex = { kind: "namespace" as const, namespaceId: "globex" };
    await secrets!.set({ scope: globex, key: "API_KEY", value: "globex-key" });

    const store = await server.handle(
      req("POST", "/api/secrets", { scope: globex, key: "API_KEY", value: "evil" }, asAcme),
    );
    expect(store.status).toBe(403);
    const list = await server.handle(
      req("GET", "/api/secrets?scope=namespace&namespaceId=globex", undefined, asAcme),
    );
    expect(list.status).toBe(403);
    const del = await server.handle(
      req("DELETE", "/api/secrets/API_KEY?scope=namespace&namespaceId=globex", undefined, asAcme),
    );
    expect(del.status).toBe(403);
    expect(await secrets!.list({ scope: globex })).toEqual(["API_KEY"]);

    const own = await server.handle(
      req(
        "POST",
        "/api/secrets",
        {
          scope: { kind: "resource", namespaceId: "acme", resourceId: "alice" },
          key: "K",
          value: "v",
        },
        asAcme,
      ),
    );
    expect(own.status).toBe(201);
  });

  it("a clone cannot provision secrets into another namespace", async () => {
    const { server, registry, secrets } = await boot({ secrets: true });
    const res = await server.handle(
      req(
        "POST",
        "/api/agents/support/clone",
        {
          targetId: "support-2",
          secrets: { API_KEY: "evil" },
          secretsScope: { kind: "namespace", namespaceId: "globex" },
        },
        asAcme,
      ),
    );
    expect(res.status).toBe(403);
    expect(await registry.get({ id: "support-2" })).toBeNull();
    expect(await secrets!.list({ scope: { kind: "namespace", namespaceId: "globex" } })).toEqual(
      [],
    );
  });
});

describe("global secrets", () => {
  it("a tenant caller cannot store, list or delete global secrets", async () => {
    const { server, secrets } = await boot({ secrets: true });
    const global = { kind: "global" as const };
    await secrets!.set({ scope: global, key: "API_KEY", value: "operator-key" });

    const store = await server.handle(
      req("POST", "/api/secrets", { scope: global, key: "API_KEY", value: "evil" }, asAcme),
    );
    expect(store.status).toBe(403);
    expect(await errorOf(store)).toBe("scope_forbidden");
    // An omitted scope is global too.
    const implicit = await server.handle(
      req("POST", "/api/secrets", { key: "OTHER", value: "evil" }, asAcme),
    );
    expect(implicit.status).toBe(403);
    const list = await server.handle(req("GET", "/api/secrets?scope=global", undefined, asAcme));
    expect(list.status).toBe(403);
    const del = await server.handle(
      req("DELETE", "/api/secrets/API_KEY?scope=global", undefined, asAcme),
    );
    expect(del.status).toBe(403);

    expect(await secrets!.list({ scope: global })).toEqual(["API_KEY"]);
    expect(await secrets!.get({ scope: global, key: "API_KEY" })).toBe("operator-key");
  });

  it("an operator can store, list and delete global secrets", async () => {
    const { server, secrets } = await boot({ secrets: true });
    const store = await server.handle(
      req("POST", "/api/secrets", { key: "API_KEY", value: "v" }, asOperator),
    );
    expect(store.status).toBe(201);
    const list = await server.handle(
      req("GET", "/api/secrets?scope=global", undefined, asOperator),
    );
    expect(list.status).toBe(200);
    expect((await jsonOf<{ keys: string[] }>(list)).keys).toEqual(["API_KEY"]);
    const del = await server.handle(
      req("DELETE", "/api/secrets/API_KEY?scope=global", undefined, asOperator),
    );
    expect(del.status).toBe(204);
    expect(await secrets!.list({ scope: { kind: "global" } })).toEqual([]);
  });

  it("a tenant clone cannot provision global secrets; an operator clone can", async () => {
    const { server, registry, secrets } = await boot({ secrets: true });
    for (const secretsScope of [undefined, { kind: "global" }]) {
      const res = await server.handle(
        req(
          "POST",
          "/api/agents/support/clone",
          { targetId: "support-2", secrets: { API_KEY: "evil" }, secretsScope },
          asAcme,
        ),
      );
      expect(res.status).toBe(403);
    }
    expect(await registry.get({ id: "support-2" })).toBeNull();
    expect(await secrets!.list({ scope: { kind: "global" } })).toEqual([]);

    const ok = await server.handle(
      req(
        "POST",
        "/api/agents/support/clone",
        { targetId: "support-2", secrets: { API_KEY: "k" }, secretsScope: { kind: "global" } },
        asOperator,
      ),
    );
    expect(ok.status).toBe(201);
    expect(await secrets!.list({ scope: { kind: "global" } })).toEqual(["API_KEY"]);
  });
});

describe("owner binding", () => {
  it("an ownerId invocation binds the authorized owner into the agent scope", async () => {
    const { server, bound } = await boot();
    const res = await server.handle(
      req(
        "POST",
        "/api/agents/support/invoke",
        { task: "hi", namespaceId: "acme", ownerId: "alice" },
        asAcme,
      ),
    );
    expect(res.status).toBe(200);
    expect(bound).toEqual([
      {
        namespaceId: "acme",
        resourceId: composeAgentInstanceId({
          namespaceId: "acme",
          registeredAgentId: "support",
          ownerId: "alice",
        }),
        ownerId: "alice",
      },
    ]);
  });

  it("a raw resourceId shaped like an instance id binds no owner", async () => {
    const { server, bound } = await boot();
    const res = await server.handle(
      req(
        "POST",
        "/api/agents/support/invoke",
        { task: "hi", namespaceId: "acme", resourceId: "acme::support::bob" },
        asAcme,
      ),
    );
    expect(res.status).toBe(200);
    expect(bound).toEqual([{ namespaceId: "acme", resourceId: "acme::support::bob" }]);
  });
});

describe("DAG runs", () => {
  const dagOf = (agentId: string): RegisterDagInput => ({
    id: `dag-${agentId}`,
    version: "v1",
    nodes: [
      { id: "n1", kind: "agent", agentId, inputs: { task: { kind: "initial", path: "task" } } },
    ],
    edges: [],
    entry: ["n1"],
    terminals: ["n1"],
  });

  async function bootDags() {
    const h = await boot({ dags: true });
    await h.registry.register({ id: "restricted", backend: localBackend });
    await h.registry.register({
      id: "off",
      backend: localBackend,
      enabled: false,
    });
    for (const id of ["support", "restricted", "off"]) await h.dags!.registry.register(dagOf(id));
    for (const id of ["restricted", "off"]) {
      const childId = `child-${id}`;
      await h.dags!.registry.register({ ...dagOf(id), id: childId });
      await h.dags!.registry.register({
        id: `dag-sub-${id}`,
        version: "v1",
        nodes: [
          {
            id: "sub",
            kind: "dag",
            dagId: childId,
            version: "v1",
            inputs: { task: { kind: "initial", path: "task" } },
          },
        ],
        edges: [],
        entry: ["sub"],
        terminals: ["sub"],
      });
    }
    await h.dags!.registry.register({
      id: "dag-sub-missing",
      version: "v1",
      nodes: [
        {
          id: "sub",
          kind: "dag",
          dagId: "missing-child",
          version: "v1",
          inputs: { task: { kind: "initial", path: "task" } },
        },
      ],
      edges: [],
      entry: ["sub"],
      terminals: ["sub"],
    });
    return h;
  }

  const run = (id: string, body: Record<string, unknown>) =>
    req("POST", `/api/dags/dag-${id}/run`, { initialInput: { task: "hi" }, ...body }, asAcme);

  it("needs a scope identity", async () => {
    const { server } = await bootDags();
    const noNs = await server.handle(run("support", {}));
    expect(noNs.status).toBe(400);
    expect(await errorOf(noNs)).toBe("missing_namespaceId");
    const noIdentity = await server.handle(run("support", { namespaceId: "acme" }));
    expect(noIdentity.status).toBe(400);
    expect(await errorOf(noIdentity)).toBe("missing_scope_identity");
  });

  it("refuses a foreign namespace, a node agent the caller may not run, and a disabled one", async () => {
    const { server, bound } = await bootDags();
    const foreign = await server.handle(
      run("support", { namespaceId: "globex", resourceId: "alice" }),
    );
    expect(foreign.status).toBe(403);
    const restricted = await server.handle(
      run("restricted", { namespaceId: "acme", resourceId: "alice" }),
    );
    expect(restricted.status).toBe(403);
    const off = await server.handle(run("off", { namespaceId: "acme", resourceId: "alice" }));
    expect(off.status).toBe(410);
    expect(await errorOf(off)).toBe("agent_disabled");
    expect(bound).toEqual([]);
  });

  it("checks restricted and disabled agents across sub-DAGs and rejects a missing sub-DAG", async () => {
    const { server } = await bootDags();
    const body = { namespaceId: "acme", resourceId: "alice", initialInput: { task: "hi" } };

    const restricted = await server.handle(
      req("POST", "/api/dags/dag-sub-restricted/run", body, asAcme),
    );
    expect(restricted.status).toBe(403);
    expect(await errorOf(restricted)).toBe("scope_forbidden");

    const off = await server.handle(req("POST", "/api/dags/dag-sub-off/run", body, asAcme));
    expect(off.status).toBe(410);
    expect(await errorOf(off)).toBe("agent_disabled");

    const missing = await server.handle(req("POST", "/api/dags/dag-sub-missing/run", body, asAcme));
    expect(missing.status).toBe(404);
    expect(await errorOf(missing)).toBe("dag_not_found");
  });

  it("applies per-agent scope authorization to stored kindless versions, including nested versions", async () => {
    const { server, dags } = await bootDags();
    const registry = dags!.registry;
    const get = registry.get.bind(registry);
    spyOn(registry, "get").mockImplementation(async (params) => {
      const dag = await get(params);
      if (!dag || !["dag-restricted", "child-restricted"].includes(dag.id)) return dag;
      return {
        ...dag,
        nodes: [{ id: "n1", agentId: "restricted", inputs: {}, outputPath: "text" }],
      } as unknown as RegisteredDag;
    });
    for (const id of ["restricted", "sub-restricted"]) {
      const response = await server.handle(run(id, { namespaceId: "acme", ownerId: "alice" }));
      expect(response.status).toBe(403);
      expect(await errorOf(response)).toBe("scope_forbidden");
    }
  });

  it("authorizes the tenant scope for standalone and nested agentless work", async () => {
    const { server, dags } = await boot({
      dags: true,
      authorizeScope: ({ scope }) =>
        scope.kind !== "operator" &&
        (scope.agentId === "support" ||
          (scope.namespaceId === "acme" && scope.ownerId === "alice")),
    });
    const child = {
      id: "dag-transform",
      version: "v1",
      nodes: [
        {
          id: "x",
          kind: "transform" as const,
          inputs: {},
          ops: [{ op: "collect" as const, fields: [] }],
        },
      ],
      edges: [],
      entry: ["x"],
      terminals: ["x"],
    };
    await dags!.registry.register(child);
    await dags!.registry.register({
      ...dagOf("support"),
      id: "dag-mixed",
      nodes: [
        ...dagOf("support").nodes,
        { id: "sub", kind: "dag", dagId: child.id, version: child.version, inputs: {} },
      ],
      edges: [{ from: "n1", to: "sub" }],
      terminals: ["sub"],
    });
    for (const id of ["transform", "mixed"]) {
      const refused = await server.handle(run(id, { namespaceId: "foreign", ownerId: "alice" }));
      expect(refused.status).toBe(403);
      expect(await errorOf(refused)).toBe("scope_forbidden");
      expect((await server.handle(run(id, { namespaceId: "acme", ownerId: "alice" }))).status).toBe(
        202,
      );
    }
  });

  it("starts a run and answers with its id; every node runs bound to the caller's scope", async () => {
    const { server, bound, storage } = await bootDags();
    const res = await server.handle(run("support", { namespaceId: "acme", resourceId: "alice" }));
    expect(res.status).toBe(202);
    const { workflowId } = await jsonOf<{ workflowId: string }>(res);
    const done = await settledRun({ storage, workflowId });
    expect(done.status).toBe("completed");
    expect((done.result as { ok: boolean }).ok).toBe(true);
    // Bound once to route the node and once to run its turn.
    const alice = { namespaceId: "acme", resourceId: "alice" };
    expect(bound).toEqual([alice, alice]);
  });

  it("runs in the scope's namespace and refuses a run id taken by another DAG run", async () => {
    const { server, storage } = await bootDags();
    const body = { namespaceId: "acme", resourceId: "alice", workflowId: "dag-run-1" };
    const first = await server.handle(run("support", body));
    expect(first.status).toBe(202);
    const done = await settledRun({ storage, workflowId: "dag-run-1" });
    expect(done.namespace).toBe("acme");
    const [node] = await storage.listWorkflows({ parentId: "dag-run-1" });
    expect(node?.namespace).toBe("acme");

    // The same request again answers with the same run.
    const again = await server.handle(run("support", body));
    expect(again.status).toBe(202);
    expect(await jsonOf<{ existing?: boolean }>(again)).toMatchObject({ existing: true });

    // Another scope or DAG under that id is a conflict, not that run.
    const otherScope = await server.handle(run("support", { ...body, resourceId: "bob" }));
    expect(otherScope.status).toBe(409);
    expect(await errorOf(otherScope)).toBe("workflow_id_conflict");
  });

  it("a DAG edit publishes a new version; promote rolls back; a disabled DAG refuses runs", async () => {
    const { server, dags } = await bootDags();
    const patch = (body: unknown, ifMatch: string) =>
      server.handle(
        req("PATCH", "/api/dags/dag-support", body, { ...asAcme, "if-match": ifMatch }),
      );
    const graph = {
      nodes: [
        {
          id: "n2",
          kind: "agent",
          agentId: "support",
          inputs: { task: { kind: "initial", path: "task" } },
        },
      ],
      edges: [],
      entry: ["n2"],
      terminals: ["n2"],
    };
    const edited = await patch(graph, 'W/"v1"');
    expect(edited.status).toBe(200);
    expect(edited.headers.get("etag")).toBe('W/"v2"');
    expect((await patch(graph, 'W/"v1"')).status).toBe(412);
    const invalid = await patch({ ...graph, entry: ["ghost"] }, 'W/"v2"');
    expect(invalid.status).toBe(400);
    expect(await errorOf(invalid)).toBe("invalid_dag");

    const back = await server.handle(
      req("POST", "/api/dags/dag-support/promote", { version: "v1" }, asAcme),
    );
    expect(back.status).toBe(200);
    expect((await dags!.registry.get({ id: "dag-support" }))?.nodes[0]?.id).toBe("n1");

    expect((await patch({ enabled: false }, 'W/"v1"')).status).toBe(200);
    const refused = await server.handle(
      run("support", { namespaceId: "acme", resourceId: "alice" }),
    );
    expect(refused.status).toBe(410);
    expect(await errorOf(refused)).toBe("dag_disabled");
  });

  it("the DAG workflow can't be started through the generic trigger route", async () => {
    const { server, storage } = await bootDags();
    const res = await server.handle(
      req("POST", "/api/workflows/agentic-dag/runs", {
        input: {
          dagId: "dag-support",
          version: "v1",
          initialInput: { task: "hi" },
          scope: { namespaceId: "globex", resourceId: "mallory" },
        },
      }),
    );
    expect(res.status).toBe(404);
    expect(await storage.listWorkflows({ limit: 10 })).toEqual([]);
    const defs = await server.handle(req("GET", "/api/workflows/definitions"));
    const { workflows } = await jsonOf<{ workflows: Array<{ name: string }> }>(defs);
    expect(workflows.map((w) => w.name)).not.toContain("agentic-dag");
  });
});
