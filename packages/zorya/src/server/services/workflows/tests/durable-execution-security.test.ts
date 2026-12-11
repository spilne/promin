import { describe, expect, it } from "bun:test";
import { AGENT_STREAM_PROTOCOL_CAPABILITY } from "@promin/agent";
import {
  InMemoryWorkflowStorage,
  SystemWallClock,
  createWorkflowRunner,
  workflow,
} from "@promin/workflow";
import {
  InMemoryWorkflowAdvertisementRegistry,
  InMemoryWorkflowStartQueue,
} from "@promin/workflow/distributed";
import { claimWorkflowStarts } from "../../../routes/workflow-starts.ts";
import { startWorkerRun } from "../../../routes/worker-runs.ts";
import { errorResponse } from "../../../router.ts";
import { setRequestPrincipal } from "../../../security/request-principal.ts";
import {
  principalRef,
  type Principal,
  type PrincipalRef,
  type ZoryaSecurity,
} from "../../../security/index.ts";
import { LocalWorkflows } from "../local-workflows.ts";
import { QueuedWorkflows } from "../queued-workflows.ts";

const actor: Principal = {
  kind: "service-account",
  id: "runner",
  accessRoles: { team: ["member"] },
  canActFor: false,
};
const runContext = { actor: principalRef(actor) } as const;
const quietLogger = { error() {} };

function mutableSecurity(state: { allowed: boolean }): ZoryaSecurity {
  const resolve = async (ref: PrincipalRef) =>
    ref.kind === actor.kind && ref.id === actor.id ? actor : undefined;
  return {
    authenticate: async () => undefined,
    resolvePrincipal: resolve,
    resolveIdentity: async ({ actor: current }) => ({
      actor: current,
      effective: principalRef(current),
    }),
    identityFilter: async ({ namespaceId }) => ({ kind: "namespace", namespaceId }),
    authorize: async ({ context }) =>
      (await resolve(context.actor)) && state.allowed
        ? { allowed: true, reason: "access_role_allow" }
        : { allowed: false, reason: "permission_denied" },
    recordAudit: async () => {},
  };
}

async function until(done: () => boolean | Promise<boolean>): Promise<void> {
  for (let i = 0; i < 100; i++) {
    if (await done()) return;
    await new Promise((resolve) => setTimeout(resolve, 1));
  }
  throw new Error("condition not reached");
}

describe("durable execution security paths", () => {
  it("LocalWorkflows blocks user code through the runner admission hook", async () => {
    const storage = new InMemoryWorkflowStorage();
    let bodies = 0;
    const secured = workflow<void>({ name: "secured-local" })
      .step("body", async () => {
        bodies++;
      })
      .build();
    const local = new LocalWorkflows({
      storage,
      runner: createWorkflowRunner({ storage }),
      definitions: { [secured.name]: secured },
      sleepScanIntervalMs: 0,
      signalScanIntervalMs: 0,
      orphanRecovery: false,
    });
    local.configureExecutionSecurity({
      security: mutableSecurity({ allowed: false }),
      clock: SystemWallClock,
      logger: quietLogger,
    });

    const { workflowId } = await local.trigger(secured.name, undefined, {
      workflowId: "local-denied",
      namespace: "team",
      securityContext: runContext,
    });
    await until(async () => (await storage.loadWorkflow(workflowId))?.status === "failed");

    expect(bodies).toBe(0);
    expect(await storage.loadWorkflow(workflowId)).toMatchObject({
      status: "failed",
      errorTag: "RunSecurityBlockedError",
    });
  });

  it("a revoked queued run is consumed at claim and never exposed to a worker", async () => {
    const storage = new InMemoryWorkflowStorage();
    const starts = new InMemoryWorkflowStartQueue();
    const policy = { allowed: true };
    const queued = new QueuedWorkflows({
      storage,
      workflowStarts: starts,
      acceptAny: true,
      maintenance: false,
      wakeups: { sleepScanIntervalMs: 0, signalScanIntervalMs: 0 },
    });
    queued.configureExecutionSecurity({
      security: mutableSecurity(policy),
      clock: SystemWallClock,
      logger: quietLogger,
    });
    await queued.trigger("remote", null, {
      workflowId: "queued-revoked",
      namespace: "team",
      securityContext: runContext,
    });
    expect(await starts.list()).toHaveLength(1);

    policy.allowed = false;
    const claim = claimWorkflowStarts(starts, undefined, (start) =>
      queued.authorizeWorkerStart(start.workflowId),
    );
    const response = await claim(
      new Request("http://zorya.test/api/worker-protocol/claim-starts", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          workflowSpecs: [{ name: "remote", versions: [] }],
          workerId: "worker-1",
          limit: 10,
        }),
      }),
    );

    expect(await response.json()).toEqual({ starts: [], reclaimAfterMs: starts.reclaimAfterMs });
    expect(await starts.list()).toEqual([]);
    expect(await storage.loadWorkflow("queued-revoked")).toMatchObject({
      status: "failed",
      errorTag: "RunSecurityBlockedError",
    });
  });

  it("rechecks policy again at the remote worker lock boundary", async () => {
    const storage = new InMemoryWorkflowStorage();
    const starts = new InMemoryWorkflowStartQueue();
    const policy = { allowed: true };
    const queued = new QueuedWorkflows({
      storage,
      workflowStarts: starts,
      acceptAny: true,
      maintenance: false,
      wakeups: { sleepScanIntervalMs: 0, signalScanIntervalMs: 0 },
    });
    queued.configureExecutionSecurity({
      security: mutableSecurity(policy),
      clock: SystemWallClock,
      logger: quietLogger,
    });
    await queued.trigger("remote", null, {
      workflowId: "lock-race",
      namespace: "team",
      securityContext: runContext,
    });

    expect(await queued.authorizeWorkerStart("lock-race")).toBe(true);
    policy.allowed = false;
    expect(await queued.authorizeWorkerLock("lock-race")).toBe(false);
    expect(await storage.loadWorkflow("lock-race")).toMatchObject({
      status: "failed",
      errorTag: "RunSecurityBlockedError",
    });
  });

  it("admits a remote child only with its parent's exact current identity", async () => {
    const storage = new InMemoryWorkflowStorage();
    const queued = new QueuedWorkflows({
      storage,
      acceptAny: true,
      maintenance: false,
      wakeups: { sleepScanIntervalMs: 0, signalScanIntervalMs: 0 },
    });
    queued.configureExecutionSecurity({
      security: mutableSecurity({ allowed: true }),
      clock: SystemWallClock,
      logger: quietLogger,
    });
    await storage.createWorkflow({
      workflowId: "parent",
      workflowName: "remote",
      input: null,
      namespace: "team",
      securityContext: runContext,
    });

    await expect(
      queued.authorizeWorkerChild({
        workflowId: "child",
        parentWorkflowId: "parent",
        namespace: "team",
        securityContext: runContext,
      }),
    ).resolves.toBe(true);
    await expect(
      queued.authorizeWorkerChild({
        workflowId: "forged-child",
        parentWorkflowId: "parent",
        namespace: "team",
        securityContext: { actor: { kind: "service-account", id: "forged" } },
      }),
    ).resolves.toBe(false);
  });

  it("releases a claimed start when security infrastructure fails before denial persists", async () => {
    const starts = new InMemoryWorkflowStartQueue();
    await starts.enqueue({ workflowId: "retry-security", workflowName: "remote" });
    const claim = claimWorkflowStarts(starts, undefined, async () => {
      throw new Error("security store down");
    });

    const response = await claim(
      new Request("http://zorya.test/api/worker-protocol/claim-starts", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ workflowSpecs: [{ name: "remote", versions: [] }], limit: 1 }),
      }),
    );

    expect(await response.json()).toEqual({ starts: [], reclaimAfterMs: starts.reclaimAfterMs });
    const [released] = await starts.list();
    expect(released).toMatchObject({ workflowId: "retry-security" });
    expect(released).not.toHaveProperty("claimToken");
  });

  describe("worker-plane start (worker.run)", () => {
    async function setup(policy: { allowed: boolean }, durableWorker = false) {
      const storage = new InMemoryWorkflowStorage();
      const starts = new InMemoryWorkflowStartQueue();
      const advertisements = new InMemoryWorkflowAdvertisementRegistry();
      await advertisements.upsert({
        workerId: "worker-1",
        workflows: [{ name: "local", version: "2", steps: [] }],
      });
      const queued = new QueuedWorkflows({
        storage,
        workflowStarts: starts,
        advertisements,
        maintenance: false,
        wakeups: { sleepScanIntervalMs: 0, signalScanIntervalMs: 0 },
      });
      await queued.workerRegistry.register({
        workerId: "worker-1",
        capabilities: durableWorker ? [AGENT_STREAM_PROTOCOL_CAPABILITY] : [],
        concurrency: 1,
      });
      queued.configureExecutionSecurity({
        security: mutableSecurity(policy),
        clock: SystemWallClock,
        logger: quietLogger,
      });
      const route = startWorkerRun((start) => queued.startForWorker(start));
      const post = (body: Record<string, unknown>) => {
        const req = new Request("http://zorya.test/api/worker-protocol/start-run", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify(body),
        });
        setRequestPrincipal({ req, principal: actor });
        // The router answers a thrown `HttpError` with its status.
        return route(req).catch((err: unknown) => errorResponse({ err, logger: quietLogger }));
      };
      return { storage, starts, post, queued };
    }

    it("creates the run with the worker as its actor, queues no start, and is idempotent", async () => {
      const { storage, starts, post } = await setup({ allowed: true }, true);
      const body = {
        workerId: "worker-1",
        workflowName: "local",
        version: "2",
        workflowId: "local-1",
        input: { n: 1 },
        namespace: "team",
        runSource: "agent",
      };
      const first = await post(body);
      expect(first.status).toBe(200);
      expect(await first.json()).toEqual({ workflowId: "local-1" });
      expect(await storage.loadWorkflow("local-1")).toMatchObject({
        status: "pending",
        workflowName: "local",
        version: "2",
        input: { n: 1 },
        namespace: "team",
        runSource: "agent",
        runSourceId: "worker-1",
        metadata: {
          "promin.agentStreamProtocol": 1,
          "promin.agentStreamBytes": 0,
        },
        securityContext: runContext,
      });
      // The worker drives it at once; orphan recovery covers a crash.
      expect(await starts.list()).toEqual([]);

      const again = await post(body);
      expect(await again.json()).toEqual({ workflowId: "local-1", existing: true });
    });

    it("keeps an agent run legacy when the starting worker lacks the durable stream capability", async () => {
      const { storage, post } = await setup({ allowed: true });
      const response = await post({
        workerId: "worker-1",
        workflowName: "local",
        version: "2",
        workflowId: "legacy-local-1",
        runSource: "agent",
      });
      expect(response.status).toBe(200);
      expect((await storage.loadWorkflow("legacy-local-1"))?.metadata).toBeUndefined();
    });

    it("releases a durable agent recovery start until a capable worker claims it", async () => {
      const { storage, starts, queued } = await setup({ allowed: true });
      await storage.createWorkflow({
        workflowId: "durable-recovery",
        workflowName: "local",
        input: null,
        runSource: "agent",
        metadata: {
          "promin.agentStreamProtocol": 1,
          "promin.agentStreamBytes": 0,
        },
      });
      await starts.enqueue({ workflowId: "durable-recovery", workflowName: "local", version: "2" });
      const claim = claimWorkflowStarts(
        starts,
        undefined,
        undefined,
        ({ start, workerId, agentStream }) =>
          queued.canWorkerClaim({ workflowId: start.workflowId, workerId, agentStream }),
      );
      const request = (workerId: string) =>
        new Request("http://zorya.test/api/worker-protocol/claim-starts", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({
            workflowSpecs: [{ name: "local", versions: ["2"] }],
            workerId,
            limit: 1,
          }),
        });

      const oldWorker = await claim(request("worker-1"));
      expect((await oldWorker.json()).starts).toEqual([]);
      await queued.workerRegistry.register({
        workerId: "worker-2",
        capabilities: [AGENT_STREAM_PROTOCOL_CAPABILITY],
        concurrency: 1,
      });
      const newWorker = await claim(request("worker-2"));
      expect((await newWorker.json()).starts).toEqual([
        expect.objectContaining({ workflowId: "durable-recovery" }),
      ]);
    });

    it("a claim asking for the agent stream negotiates it on a run no one started, for a capable worker", async () => {
      const { storage, starts, queued } = await setup({ allowed: true });
      await queued.workerRegistry.register({
        workerId: "worker-2",
        capabilities: [AGENT_STREAM_PROTOCOL_CAPABILITY],
        concurrency: 1,
      });
      const claim = claimWorkflowStarts(starts, undefined, undefined, (params) =>
        queued.canWorkerClaim({
          workflowId: params.start.workflowId,
          workerId: params.workerId,
          agentStream: params.agentStream,
        }),
      );
      const claimAs = async (params: { workerId: string; agentStream: boolean }) => {
        const res = await claim(
          new Request("http://zorya.test/api/worker-protocol/claim-starts", {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({
              workflowSpecs: [
                {
                  name: "local",
                  versions: ["2"],
                  ...(params.agentStream && { agentStream: true }),
                },
              ],
              workerId: params.workerId,
              limit: 1,
            }),
          }),
        );
        return ((await res.json()) as { starts: Array<{ workflowId: string }> }).starts;
      };
      const queue = async (workflowId: string) => {
        await storage.createWorkflow({ workflowId, workflowName: "local", input: null });
        await starts.enqueue({ workflowId, workflowName: "local", version: "2" });
      };
      const negotiated = async (workflowId: string) =>
        (await storage.loadWorkflow(workflowId))?.metadata?.["promin.agentStreamProtocol"] === 1;

      // A worker without the capability, or a spec without the flag: no stream.
      await queue("plain");
      expect(await claimAs({ workerId: "worker-1", agentStream: true })).toHaveLength(1);
      expect(await negotiated("plain")).toBe(false);
      await queue("unflagged");
      expect(await claimAs({ workerId: "worker-2", agentStream: false })).toHaveLength(1);
      expect(await negotiated("unflagged")).toBe(false);

      // A rerun keeps the earlier run's stream rows: no stream either.
      await storage.createWorkflow({ workflowId: "rerun", workflowName: "local", input: null });
      await storage.startFreshRun({ workflowId: "rerun" });
      await starts.enqueue({ workflowId: "rerun", workflowName: "local", version: "2" });
      expect(await claimAs({ workerId: "worker-2", agentStream: true })).toHaveLength(1);
      expect(await negotiated("rerun")).toBe(false);

      // A fresh run claimed by a capable worker that asks: negotiated.
      await queue("fresh");
      expect(await claimAs({ workerId: "worker-2", agentStream: true })).toEqual([
        expect.objectContaining({ workflowId: "fresh" }),
      ]);
      expect((await storage.loadWorkflow("fresh"))?.metadata).toEqual({
        "promin.agentStreamProtocol": 1,
        "promin.agentStreamBytes": 0,
      });
    });

    it("refuses a workflow or version no worker advertises, creating nothing", async () => {
      const { storage, post } = await setup({ allowed: true });
      const unknown = await post({
        workerId: "worker-1",
        workflowName: "other",
        workflowId: "other-1",
      });
      expect(unknown.status).toBe(409);
      expect(await unknown.json()).toMatchObject({ error: "workflow_not_advertised" });
      const wrongVersion = await post({
        workerId: "worker-1",
        workflowName: "local",
        workflowId: "local-v1",
      });
      expect(wrongVersion.status).toBe(409);
      expect(await storage.loadWorkflow("other-1")).toBeNull();
      expect(await storage.loadWorkflow("local-v1")).toBeNull();
    });

    it("refuses a worker the security policy does not allow, creating nothing", async () => {
      const { storage, post } = await setup({ allowed: false });
      const refused = await post({
        workerId: "worker-1",
        workflowName: "local",
        version: "2",
        workflowId: "local-denied",
        namespace: "team",
      });
      expect(refused.status).toBe(403);
      expect(await refused.json()).toMatchObject({ error: "run_start_refused" });
      expect(await storage.loadWorkflow("local-denied")).toBeNull();
    });
  });
});
