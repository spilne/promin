// ---------------------------------------------------------------------------
// A clustered ZoryaServer refuses agent-side stores that live in one
// process: recipes, a thread's history, the approval a turn waits on, spend
// and the lease that keeps turns on a thread apart can all be reached
// through any instance, so each must be shared. Every refusal names the
// field at fault.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import {
  AgentTurnGate,
  InMemoryAgentInstanceRegistry,
  InMemoryAgentRegistry,
  InMemoryLeaseStore,
  InMemoryMemoryStore,
  InMemoryPendingApprovalStore,
  InMemoryRemoteDeploymentRegistry,
  InMemoryRoleRegistry,
  InMemorySecretsStorage,
  InMemorySkillRegistry,
  InMemoryUsageLedger,
} from "@promin/agent";
import { createWorkflowRunner } from "@promin/workflow";
import { SqliteLeaderLeaseStore } from "@promin/sqlite";
import { createSqliteZoryaStack, type SqliteZoryaStack } from "../sqlite-stack.ts";
import {
  LocalWorkflows,
  ZoryaAgents,
  ZoryaClusterConfigError,
  ZoryaSkills,
  type ZoryaAgentsConfig,
  type ZoryaServerConfig,
} from "../../index.ts";
import { ZoryaServer } from "../server.ts";

function unusedResolve(): never {
  throw new Error("unused");
}

/** Agents whose every store is shared (SQLite, for instances on one host). */
function sharedAgents(stack: SqliteZoryaStack, overrides: Partial<ZoryaAgentsConfig> = {}) {
  return new ZoryaAgents({
    registry: stack.agentRegistry,
    resolve: unusedResolve,
    memory: stack.memoryStore,
    approvals: stack.pendingApprovalStore,
    instances: stack.instanceRegistry,
    roles: stack.roleRegistry,
    budgets: { ledger: stack.usageLedger },
    turnGate: new AgentTurnGate({ leaseStore: stack.leaseStore }),
    ...overrides,
  });
}

function clusteredServer(params: {
  stack: SqliteZoryaStack;
  agents: ZoryaAgents;
  extra?: Partial<ZoryaServerConfig>;
}): ZoryaServer {
  const { stack } = params;
  const workflows = new LocalWorkflows({
    storage: stack.storage,
    runner: createWorkflowRunner({ storage: stack.storage }),
    definitions: {},
    cluster: { instanceId: "a", leases: SqliteLeaderLeaseStore.make({ db: stack.db }) },
  });
  return new ZoryaServer({
    insecure: true,
    workflows,
    agents: params.agents,
    remoteWorkers: { apiKeys: ["w"], workerRegistry: stack.workerRegistry },
    ...params.extra,
  });
}

function refusal(build: () => ZoryaServer): string {
  try {
    build();
  } catch (err) {
    expect(err).toBeInstanceOf(ZoryaClusterConfigError);
    return (err as Error).message;
  }
  throw new Error("the clustered server accepted the configuration");
}

describe("clustered server — agent stores", () => {
  it("accepts agents whose stores are all shared", () => {
    const stack = createSqliteZoryaStack({ path: ":memory:" });
    expect(() => clusteredServer({ stack, agents: sharedAgents(stack) })).not.toThrow();
  });

  it("enables durable agent stream frames by default in a clustered server", () => {
    const stack = createSqliteZoryaStack({ path: ":memory:" });
    const agents = sharedAgents(stack);
    expect(agents.streaming).toBeUndefined();

    clusteredServer({ stack, agents });

    expect(agents.streaming?.persist).toBe(true);

    const optedOut = sharedAgents(stack, { streaming: { persist: false } });
    clusteredServer({ stack, agents: optedOut });
    expect(optedOut.streaming?.persist).toBe(false);
  });

  it("refuses the default in-process turn gate", () => {
    const stack = createSqliteZoryaStack({ path: ":memory:" });
    const agents = sharedAgents(stack, { turnGate: undefined });
    expect(refusal(() => clusteredServer({ stack, agents }))).toMatch(/turn\s*gate/i);
  });

  it("refuses an explicitly passed gate over an in-process lease store", () => {
    const stack = createSqliteZoryaStack({ path: ":memory:" });
    const agents = sharedAgents(stack, {
      turnGate: new AgentTurnGate({ leaseStore: new InMemoryLeaseStore() }),
    });
    expect(refusal(() => clusteredServer({ stack, agents }))).toContain(
      "agentTurnGateLeaseStore (InMemoryLeaseStore)",
    );
  });

  it("accepts `turnGate: false` (the host serializes turns itself)", () => {
    const stack = createSqliteZoryaStack({ path: ":memory:" });
    const agents = sharedAgents(stack, { turnGate: false });
    expect(() => clusteredServer({ stack, agents })).not.toThrow();
  });

  it("refuses agents without an approvals store", () => {
    const stack = createSqliteZoryaStack({ path: ":memory:" });
    const agents = sharedAgents(stack, { approvals: undefined });
    expect(refusal(() => clusteredServer({ stack, agents }))).toMatch(/approvals/);
  });

  const perStore: ReadonlyArray<{
    readonly field: string;
    readonly overrides: () => Partial<ZoryaAgentsConfig>;
  }> = [
    { field: "agentRegistry", overrides: () => ({ registry: new InMemoryAgentRegistry() }) },
    { field: "agentMemory", overrides: () => ({ memory: new InMemoryMemoryStore() }) },
    {
      field: "agentApprovals",
      overrides: () => ({ approvals: new InMemoryPendingApprovalStore() }),
    },
    {
      field: "agentInstances",
      overrides: () => ({ instances: new InMemoryAgentInstanceRegistry() }),
    },
    { field: "agentRoles", overrides: () => ({ roles: new InMemoryRoleRegistry() }) },
    {
      field: "agentBudgetLedger",
      overrides: () => ({ budgets: { ledger: new InMemoryUsageLedger() } }),
    },
  ];
  for (const { field, overrides } of perStore) {
    it(`refuses an in-memory ${field}`, () => {
      const stack = createSqliteZoryaStack({ path: ":memory:" });
      const agents = sharedAgents(stack, overrides());
      expect(refusal(() => clusteredServer({ stack, agents }))).toContain(`${field} (`);
    });
  }

  it("refuses in-memory skills, secrets and remote-deployment stores passed to the server", () => {
    const stack = createSqliteZoryaStack({ path: ":memory:" });
    const message = refusal(() =>
      clusteredServer({
        stack,
        agents: sharedAgents(stack),
        extra: {
          skills: new ZoryaSkills({ registry: new InMemorySkillRegistry() }),
          secrets: new InMemorySecretsStorage(),
          remoteDeployments: { registry: new InMemoryRemoteDeploymentRegistry() },
        },
      }),
    );
    expect(message).toContain("skillRegistry (");
    expect(message).toContain("secrets (InMemorySecretsStorage)");
    expect(message).toContain("remoteDeploymentRegistry (InMemoryRemoteDeploymentRegistry)");
  });
});
