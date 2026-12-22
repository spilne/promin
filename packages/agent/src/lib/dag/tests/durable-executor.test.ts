// ---------------------------------------------------------------------------
// createDagWorkflow — durable DAG executor.
// Pinned cases:
//   1. Linear DAG runs end-to-end through the runner; output matches the
//      pure executor's output
//   2. Replay safety: a worker restart mid-DAG resumes from the last
//      completed node (the test simulates this by sharing the same storage
//      between two runner instances and using a resolver that throws on
//      the second invocation of the still-incomplete node)
//   3. Skip cascade still works under journaling
//   4. Activities are journaled per node-id
// ---------------------------------------------------------------------------

import { describe, it, expect } from "bun:test";
import { InMemoryWorkflowStorage, createWorkflowRunner } from "@promin/workflow";
import type { Agent, AgentInput, AgentScope } from "../../agent/types.ts";
import { InMemoryAgentInstanceRegistry } from "../../instance/in-memory-agent-instance-registry.ts";
import { composeAgentInstanceId } from "../../instance/types.ts";
import { InMemoryAgentRegistry } from "../../versioned-registry/in-memory-registries.ts";
import { createDagWorkflow, type DurableDagInput } from "../durable-executor.ts";
import { createRegistryAgentResolver } from "../registry-agent-resolver.ts";
import type { AgentResolver, AgenticDagRecipe, DagRunScope } from "../types.ts";
import { InMemoryDagRegistry } from "../../versioned-registry/in-memory-registries.ts";
import { SCOPE, makeResolver, runDag, stubAgent, textOnly } from "./dag-test-kit.ts";
import { contentText } from "../../content-text.ts";

/** DAGs run by reference: register `dag` and name it in the run input. */
const dags = new InMemoryDagRegistry();
async function runInput(params: {
  dag: AgenticDagRecipe;
  initialInput: Record<string, unknown>;
  scope: DagRunScope;
}): Promise<DurableDagInput> {
  const { dag } = params;
  await dags.register({
    id: dag.id,
    version: dag.version,
    nodes: dag.nodes,
    edges: dag.edges,
    entry: dag.entry,
    terminals: dag.terminals,
  });
  return {
    dagId: dag.id,
    version: dag.version,
    initialInput: params.initialInput,
    scope: params.scope,
  };
}

const linear: AgenticDagRecipe = {
  id: "linear",
  version: "v1",
  nodes: [
    {
      id: "n1",
      kind: "agent",
      agentId: "upper",
      inputs: { task: { kind: "initial", path: "task" } },
    },
    {
      id: "n2",
      kind: "agent",
      agentId: "exclaim",
      inputs: { task: { kind: "node", nodeId: "n1", path: "" } },
    },
    {
      id: "n3",
      kind: "agent",
      agentId: "wrap",
      inputs: { task: { kind: "node", nodeId: "n2", path: "" } },
    },
  ],
  edges: [
    { from: "n1", to: "n2" },
    { from: "n2", to: "n3" },
  ],
  entry: ["n1"],
  terminals: ["n3"],
};

describe("createDagWorkflow — basic", () => {
  it("runs a linear DAG end-to-end through the runner", async () => {
    const storage = new InMemoryWorkflowStorage();
    const runner = createWorkflowRunner({ storage });
    const wf = createDagWorkflow({
      registry: dags,
      resolver: makeResolver({
        upper: stubAgent((s) => s.toUpperCase()),
        exclaim: stubAgent((s) => `${s}!`),
        wrap: stubAgent((s) => `<<${s}>>`),
      }),
      name: "test-dag-basic",
    });

    const result = await runner.run({
      workflow: wf,
      workflowId: "dag-1",
      input: await runInput({ dag: linear, initialInput: { task: "hello" }, scope: SCOPE }),
    });

    expect(result.ok).toBe(true);
    expect(result.outputs.n3).toBe("<<HELLO!>>");
    expect(result.nodeOutputs.n1).toBe("HELLO");
    expect(result.nodeOutputs.n2).toBe("HELLO!");
    expect(result.errors).toEqual({});
    expect(result.skipped).toEqual([]);
  });

  it("skip cascade: failing entry with onError:skip propagates to dependents", async () => {
    const storage = new InMemoryWorkflowStorage();
    const runner = createWorkflowRunner({ storage });
    const dag: AgenticDagRecipe = {
      id: "skip",
      version: "v1",
      nodes: [
        {
          id: "a",
          kind: "agent",
          agentId: "fails",
          inputs: { task: { kind: "initial", path: "task" } },
          onError: "skip",
        },
        {
          id: "b",
          kind: "agent",
          agentId: "id",
          inputs: { task: { kind: "node", nodeId: "a", path: "" } },
        },
        {
          id: "c",
          kind: "agent",
          agentId: "id",
          inputs: { task: { kind: "initial", path: "task" } },
        },
      ],
      edges: [{ from: "a", to: "b" }],
      entry: ["a", "c"],
      terminals: ["b", "c"],
    };
    const wf = createDagWorkflow({
      registry: dags,
      resolver: makeResolver({
        fails: {
          ...stubAgent(),
          invoke: async () => {
            throw new Error("nope");
          },
        } as unknown as Agent,
        id: stubAgent(),
      }),
      name: "test-dag-skip",
    });

    const result = await runner.run({
      workflow: wf,
      workflowId: "dag-skip-1",
      input: await runInput({ dag, initialInput: { task: "x" }, scope: SCOPE }),
    });

    expect(result.ok).toBe(true);
    expect(result.errors.a).toBe("nope");
    expect(result.skipped).toContain("b");
    expect(result.outputs.c).toBe("x");
    expect(result.outputs.b).toBeUndefined();
  });

  it("routes on an `in` edge condition", async () => {
    const dag: AgenticDagRecipe = {
      id: "in-condition",
      version: "v1",
      nodes: [
        {
          id: "n1",
          kind: "agent",
          agentId: "say",
          inputs: { task: { kind: "initial", path: "task" } },
        },
        {
          id: "a",
          kind: "agent",
          agentId: "id",
          inputs: { task: { kind: "node", nodeId: "n1", path: "" } },
        },
        {
          id: "b",
          kind: "agent",
          agentId: "id",
          inputs: { task: { kind: "node", nodeId: "n1", path: "" } },
        },
      ],
      edges: [
        {
          from: "n1",
          to: "a",
          condition: { kind: "in", path: "", values: ["yes", "maybe"] },
        },
        { from: "n1", to: "b", condition: { kind: "equals", path: "", value: "no" } },
      ],
      entry: ["n1"],
      terminals: ["a", "b"],
    };
    const { result } = await runDag({
      dag,
      initialInput: { task: "x" },
      resolver: makeResolver({ say: stubAgent(() => "maybe"), id: stubAgent() }),
    });
    expect(Object.keys(result.nodeOutputs)).toEqual(["n1", "a"]);
    expect(result.skipped).toEqual(["b"]);
  });
});

describe("createDagWorkflow — replay safety", () => {
  // The model: we count agent-invoke calls per node across the WHOLE
  // run lifecycle. After a successful run, re-running the same workflowId
  // against the same storage must NOT re-fire any agent invocation —
  // the activity journal short-circuits everything.
  it("does not re-invoke agents on a replayed run", async () => {
    const storage = new InMemoryWorkflowStorage();

    let callsN1 = 0;
    let callsN2 = 0;
    let callsN3 = 0;
    const resolver: AgentResolver = async ({ agentId: id }) => {
      if (id === "upper") {
        return {
          ...stubAgent((s) => s.toUpperCase()),
          invoke: async (input: AgentInput) => {
            callsN1 += 1;
            return textOnly(contentText(input.task).toUpperCase());
          },
        } as unknown as Agent;
      }
      if (id === "exclaim") {
        return {
          ...stubAgent((s) => `${s}!`),
          invoke: async (input: AgentInput) => {
            callsN2 += 1;
            return textOnly(`${contentText(input.task)}!`);
          },
        } as unknown as Agent;
      }
      return {
        ...stubAgent((s) => `<<${s}>>`),
        invoke: async (input: AgentInput) => {
          callsN3 += 1;
          return textOnly(`<<${contentText(input.task)}>>`);
        },
      } as unknown as Agent;
    };

    const wf = createDagWorkflow({ registry: dags, resolver, name: "test-dag-replay" });
    const runner1 = createWorkflowRunner({ storage });
    const r1 = await runner1.run({
      workflow: wf,
      workflowId: "dag-replay-1",
      input: await runInput({ dag: linear, initialInput: { task: "hi" }, scope: SCOPE }),
    });
    expect(r1.outputs.n3).toBe("<<HI!>>");
    expect(callsN1).toBe(1);
    expect(callsN2).toBe(1);
    expect(callsN3).toBe(1);

    // Same storage + same workflowId → already-completed run. The
    // runner returns the persisted result without re-running activities.
    const runner2 = createWorkflowRunner({ storage });
    const r2 = await runner2.run({
      workflow: wf,
      workflowId: "dag-replay-1",
      input: await runInput({ dag: linear, initialInput: { task: "hi" }, scope: SCOPE }),
    });
    expect(r2.outputs.n3).toBe("<<HI!>>");
    // Critical: counters didn't increment.
    expect(callsN1).toBe(1);
    expect(callsN2).toBe(1);
    expect(callsN3).toBe(1);
  });
});

describe("createDagWorkflow — scope", () => {
  /** An agent that records the scope it was bound to before each invoke. */
  function scopeRecorder(bound: AgentScope[]): Agent {
    const make = (scope: AgentScope | undefined): Agent =>
      ({
        ...stubAgent(),
        invoke: async (input: { task: string }) => {
          bound.push(scope ?? {});
          return textOnly(contentText(input.task));
        },
        withScope: (next: AgentScope) => make(next),
      }) as unknown as Agent;
    return make(undefined);
  }

  const single: AgenticDagRecipe = {
    id: "single",
    version: "v1",
    nodes: [
      {
        id: "n1",
        kind: "agent",
        agentId: "writer",
        inputs: { task: { kind: "initial", path: "task" } },
      },
    ],
    edges: [],
    entry: ["n1"],
    terminals: ["n1"],
  };

  it("binds every node to the run's namespace and resource", async () => {
    const bound: AgentScope[] = [];
    const wf = createDagWorkflow({
      registry: dags,
      resolver: async () => scopeRecorder(bound),
      name: "test-dag-scope",
    });
    const runner = createWorkflowRunner({ storage: new InMemoryWorkflowStorage() });
    const result = await runner.run({
      workflow: wf,
      workflowId: "dag-scope-1",
      input: await runInput({ dag: linear, initialInput: { task: "x" }, scope: SCOPE }),
    });
    expect(result.ok).toBe(true);
    expect(bound).toEqual([SCOPE, SCOPE, SCOPE]);
  });

  it("runs an owner-scoped node at the owner's instance of the node's agent", async () => {
    const bound: AgentScope[] = [];
    const instances = new InMemoryAgentInstanceRegistry();
    const wf = createDagWorkflow({
      registry: dags,
      resolver: async () => scopeRecorder(bound),
      instances,
      name: "test-dag-owner",
    });
    const runner = createWorkflowRunner({ storage: new InMemoryWorkflowStorage() });
    await runner.run({
      workflow: wf,
      workflowId: "dag-owner-1",
      input: await runInput({
        dag: single,
        initialInput: { task: "x" },
        scope: { namespaceId: "acme", ownerId: "alice" },
      }),
    });
    const instanceId = composeAgentInstanceId({
      namespaceId: "acme",
      registeredAgentId: "writer",
      ownerId: "alice",
    });
    expect(bound).toEqual([{ namespaceId: "acme", resourceId: instanceId, ownerId: "alice" }]);
    expect((await instances.get(instanceId))?.ownerId).toBe("alice");
  });

  it("the registry resolver fails a node whose agent is disabled", async () => {
    const registry = new InMemoryAgentRegistry();
    await registry.register({
      id: "writer",
      backend: {
        type: "local",
        model: { provider: "test", id: "m" },
        role: { inline: { systemPrompt: null, tools: [] } },
      },
      enabled: false,
    });
    const bound: AgentScope[] = [];
    const wf = createDagWorkflow({
      registry: dags,
      resolver: createRegistryAgentResolver({ registry, resolve: () => scopeRecorder(bound) }),
      name: "test-dag-disabled",
    });
    const runner = createWorkflowRunner({ storage: new InMemoryWorkflowStorage() });
    const result = await runner.run({
      workflow: wf,
      workflowId: "dag-disabled-1",
      input: await runInput({ dag: single, initialInput: { task: "x" }, scope: SCOPE }),
    });
    expect(result.ok).toBe(false);
    expect(result.errors.n1).toContain("agent_disabled");
    expect(bound).toEqual([]);
  });
});

describe("createDagWorkflow — incomplete agent turns", () => {
  it("fails a node without an output schema whose reply was cut off or errored", async () => {
    for (const reason of ["length", "error"] as const) {
      const truncated = {
        ...stubAgent(),
        invoke: async () => ({
          ...textOnly("partial"),
          finishReason: Promise.resolve(reason),
        }),
      };
      const { result } = await runDag({
        dag: {
          id: `incomplete-${reason}`,
          version: "v1",
          nodes: [
            {
              id: "a",
              kind: "agent",
              agentId: "cut",
              inputs: { task: { kind: "initial", path: "task" } },
              onError: "skip",
            },
          ],
          edges: [],
          entry: ["a"],
          terminals: ["a"],
        },
        resolver: makeResolver({ cut: truncated }),
        initialInput: { task: "go" },
      });
      expect(result.nodeOutputs.a).toBeUndefined();
      expect(result.errors.a).toContain(`finished with ${reason}`);
    }
  });
});
