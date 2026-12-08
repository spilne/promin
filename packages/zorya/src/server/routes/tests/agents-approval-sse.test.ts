// ---------------------------------------------------------------------------
// Approval round trip over SSE: a thread turn that calls an approval-gated
// tool streams `approval-requested` (tool name + input) and `suspended`;
// approving it streams the resumed turn — the tool's result and the answer
// — and ends with `finish`, without repeating the approval request.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { z } from "zod";
import { tool, type LLMProvider } from "@promin/agent";
import { principalRef, type Principal, type ZoryaSecurity } from "../../security/index.ts";
import { bootAgents, jsonOf, localBackend, req } from "./agent-gateway-harness.ts";

interface SseFrame {
  readonly id: string | null;
  readonly event: string | null;
  readonly data: unknown;
}

async function readSse(res: Response): Promise<SseFrame[]> {
  const text = await res.text();
  return text
    .split("\n\n")
    .filter((chunk) => chunk.trim() !== "")
    .map((chunk) => {
      let id: string | null = null;
      let event: string | null = null;
      let data = "";
      for (const line of chunk.split("\n")) {
        if (line.startsWith("id: ")) id = line.slice(4);
        else if (line.startsWith("event: ")) event = line.slice(7);
        else if (line.startsWith("data: ")) data += line.slice(6);
      }
      return { id, event, data: JSON.parse(data) as unknown };
    });
}

const scope = { namespaceId: "ns", resourceId: "alice" };

function enterpriseApprovalSecurity(): ZoryaSecurity {
  const principals = new Map<string, Principal>([
    [
      "requester-sa",
      {
        kind: "service-account",
        id: "requester-sa",
        accessRoles: { ns: ["member", "approver"] },
        canActFor: true,
      },
    ],
    [
      "alice",
      {
        kind: "user",
        id: "alice",
        accessRoles: { ns: ["member", "approver"] },
        canActFor: false,
      },
    ],
    [
      "human-approver",
      {
        kind: "user",
        id: "human-approver",
        accessRoles: { ns: ["approver"] },
        canActFor: false,
      },
    ],
  ]);
  return {
    authenticate: async ({ request }) => principals.get(request.headers.get("x-actor") ?? ""),
    resolvePrincipal: async (ref) => {
      const value = principals.get(ref.id);
      return value?.kind === ref.kind ? value : undefined;
    },
    resolveIdentity: async ({ actor, asserted }) => {
      if (!asserted) return { actor, effective: principalRef(actor) };
      if (!actor.canActFor) return undefined;
      const effective = principals.get(asserted.id);
      return effective ? { actor, effective: principalRef(effective) } : undefined;
    },
    identityFilter: async ({ namespaceId }) => ({ kind: "namespace", namespaceId }),
    authorize: async ({ context, permission }) => {
      if (
        permission.resource === "run" &&
        permission.action === "trigger" &&
        context.actor.id === "requester-sa"
      ) {
        return { allowed: true, reason: "access_role_allow" };
      }
      if (
        permission.resource === "approval" &&
        permission.action === "decide-elevated" &&
        context.actor.accessRoles.ns?.includes("approver")
      ) {
        return { allowed: true, reason: "access_role_allow" };
      }
      if (
        context.effective.kind === "user" &&
        context.effective.id === "alice" &&
        ((permission.resource === "thread" && permission.action === "send") ||
          (permission.resource === "agent" && permission.action === "invoke"))
      ) {
        return { allowed: true, reason: "access_role_allow" };
      }
      return { allowed: false, reason: "permission_denied" };
    },
    recordAudit: async () => {},
  };
}

describe("agent SSE — approval resume", () => {
  it("streams the resumed turn to finish without re-sending the approval request", async () => {
    let deployed = 0;
    let resumedToolContext: unknown;
    const authorizedScopes: Array<{ readonly actor: string | null; readonly scope: unknown }> = [];
    const deploy = {
      ...tool({
        name: "deploy",
        description: "deploy a service",
        parameters: z.object({ env: z.string() }),
        requireApproval: true,
        execute: async ({ env }, context) => {
          deployed++;
          resumedToolContext = context?.scope?.securityContext;
          return `deployed to ${env}`;
        },
      }),
      kind: "elevated" as const,
    };
    const llm: LLMProvider = {
      chat: async ({ messages }) => {
        const last = messages[messages.length - 1];
        return last?.role === "tool"
          ? { content: `Done: ${last.content}`, finishReason: "stop" }
          : {
              content: null,
              finishReason: "tool_calls",
              toolCalls: [{ id: "call-1", name: "deploy", input: { env: "prod" } }],
            };
      },
    };
    const { server, registry, approvals } = await bootAgents({
      llm,
      tools: { deploy },
      streaming: { persist: true },
      security: enterpriseApprovalSecurity(),
      authorizeScope: ({ req, scope: checkedScope }) => {
        authorizedScopes.push({ actor: req.headers.get("x-actor"), scope: checkedScope });
        return true;
      },
      // Model a backend that can resume but cannot list pending approvals.
      // Requester separation must be enforced from the preloaded durable row.
      wrapAgent: (agent) => {
        const wrap = (current: typeof agent): typeof agent =>
          new Proxy(current, {
            get(target, property, receiver) {
              if (property === "withRetrieverAccess") {
                return (...args: unknown[]) =>
                  wrap(Reflect.apply(target.withRetrieverAccess, target, args));
              }
              if (property === "withScope") {
                return (agentScope: unknown) => {
                  const scoped = target.withScope(agentScope as never);
                  return new Proxy(scoped, {
                    get(scopedTarget, scopedProperty, scopedReceiver) {
                      if (scopedProperty === "thread") {
                        return async (...args: unknown[]) => {
                          const thread = await scopedTarget.thread(...(args as [string, never]));
                          return new Proxy(thread, {
                            get(threadTarget, threadProperty, threadReceiver) {
                              if (threadProperty === "pendingApprovals") return undefined;
                              const value = Reflect.get(
                                threadTarget,
                                threadProperty,
                                threadReceiver,
                              );
                              return typeof value === "function" ? value.bind(threadTarget) : value;
                            },
                          });
                        };
                      }
                      const value = Reflect.get(scopedTarget, scopedProperty, scopedReceiver);
                      return typeof value === "function" ? value.bind(scopedTarget) : value;
                    },
                  });
                };
              }
              const value = Reflect.get(target, property, receiver);
              return typeof value === "function" ? value.bind(target) : value;
            },
          });
        return wrap(agent);
      },
    });
    await registry.register({
      id: "deployer",
      backend: {
        ...localBackend,
        role: {
          inline: {
            systemPrompt: "Deploys things",
            tools: ["deploy"],
            capabilities: ["elevated"],
          },
        },
      },
    });

    const firstResponse = await server.handle(
      req(
        "POST",
        "/api/agents/deployer/threads/t1/stream",
        { task: "ship it", ...scope },
        { "x-actor": "requester-sa" },
      ),
    );
    const firstTurnId = firstResponse.headers.get("x-turn-id")!;
    const first = await readSse(firstResponse);
    const firstEvents = first.map((f) => f.event);
    expect(first.find((f) => f.event === "approval-requested")?.data).toEqual({
      toolCallId: "call-1",
      toolName: "deploy",
      input: { env: "prod" },
    });
    expect(firstEvents).toContain("suspended");
    expect(firstEvents).not.toContain("finish");
    expect(deployed).toBe(0);
    expect(
      await approvals.get({
        namespaceId: "ns",
        agentId: "deployer",
        resourceId: "alice",
        threadId: "t1",
        toolCallId: "call-1",
      }),
    ).toMatchObject({
      elevated: true,
      requestContext: {
        actor: { kind: "service-account", id: "requester-sa" },
        effective: { kind: "user", id: "alice" },
      },
    });

    const selfApproval = await server.handle(
      req(
        "POST",
        "/api/agents/deployer/threads/t1/approve",
        { toolCallId: "call-1", approved: true, ...scope },
        { "x-actor": "requester-sa" },
      ),
    );
    expect(selfApproval.status).toBe(403);
    expect(deployed).toBe(0);

    for (const approved of [true, false]) {
      const representedUserDecision = await server.handle(
        req(
          "POST",
          "/api/agents/deployer/threads/t1/approve",
          { toolCallId: "call-1", approved, ...scope },
          { "x-actor": "alice" },
        ),
      );
      expect(representedUserDecision.status).toBe(403);
    }
    expect(deployed).toBe(0);

    const resumedResponse = await server.handle(
      req(
        "POST",
        "/api/agents/deployer/threads/t1/approve",
        {
          toolCallId: "call-1",
          approved: true,
          ...scope,
        },
        { "x-actor": "human-approver" },
      ),
    );
    const resumedTurnId = resumedResponse.headers.get("x-turn-id")!;
    const resumed = await readSse(resumedResponse);
    const firstSeqs = first.map((frame) => Number(frame.id?.split(":").at(-1)));
    const resumedSeqs = resumed.map((frame) => Number(frame.id?.split(":").at(-1)));
    expect(resumedTurnId).toBe(firstTurnId);
    expect(Math.min(...resumedSeqs)).toBeGreaterThan(Math.max(...firstSeqs));
    const resumedEvents = resumed.map((f) => f.event);
    expect(resumedEvents).not.toContain("approval-requested");
    expect(resumedEvents).not.toContain("suspended");
    expect(resumedEvents[resumedEvents.length - 1]).toBe("finish");
    expect(resumed.find((f) => f.event === "finish")?.data).toMatchObject({
      text: "Done: deployed to prod",
      finishReason: "stop",
    });
    expect(deployed).toBe(1);
    expect(resumedToolContext).toEqual({
      actor: { kind: "service-account", id: "requester-sa" },
      effective: { kind: "user", id: "alice" },
    });
    expect(authorizedScopes).toContainEqual({
      actor: "human-approver",
      scope: {
        namespaceId: "ns",
        resourceId: "alice",
        agentId: "deployer",
      },
    });
    expect(
      await approvals.get({
        namespaceId: "ns",
        agentId: "deployer",
        resourceId: "alice",
        threadId: "t1",
        toolCallId: "call-1",
      }),
    ).toMatchObject({
      decidedBy: "human-approver",
      decidedByPrincipal: { kind: "user", id: "human-approver" },
    });
  });

  it("rejects a replacement between route authorization and a backend without approval listing", async () => {
    let deployed = 0;
    let approvalStore: Awaited<ReturnType<typeof bootAgents>>["approvals"] | undefined;
    const deploy = {
      ...tool({
        name: "deploy",
        description: "deploy a service",
        parameters: z.object({ env: z.string() }),
        requireApproval: true,
        execute: async () => {
          deployed++;
          return "deployed";
        },
      }),
      kind: "elevated" as const,
    };
    const llm: LLMProvider = {
      chat: async () => ({
        content: null,
        finishReason: "tool_calls",
        toolCalls: [{ id: "call-race", name: "deploy", input: { env: "prod" } }],
      }),
    };
    const booted = await bootAgents({
      llm,
      tools: { deploy },
      security: enterpriseApprovalSecurity(),
      wrapAgent: (agent) => {
        const wrap = (current: typeof agent): typeof agent =>
          new Proxy(current, {
            get(target, property, receiver) {
              if (property === "withRetrieverAccess") {
                return (...args: unknown[]) =>
                  wrap(Reflect.apply(target.withRetrieverAccess, target, args));
              }
              if (property === "withScope") {
                return (agentScope: unknown) => {
                  const scoped = target.withScope(agentScope as never);
                  return new Proxy(scoped, {
                    get(scopedTarget, scopedProperty, scopedReceiver) {
                      if (scopedProperty === "thread") {
                        return async (...args: unknown[]) => {
                          const thread = await scopedTarget.thread(...(args as [string, never]));
                          return new Proxy(thread, {
                            get(threadTarget, threadProperty, threadReceiver) {
                              if (threadProperty === "pendingApprovals") return undefined;
                              const value = Reflect.get(
                                threadTarget,
                                threadProperty,
                                threadReceiver,
                              );
                              if (
                                threadProperty === "resumeStream" &&
                                typeof value === "function"
                              ) {
                                return (...resumeArgs: unknown[]) => {
                                  const store = approvalStore;
                                  if (!store) throw new Error("approval store not initialized");
                                  const key = {
                                    namespaceId: "ns",
                                    agentId: "deployer",
                                    resourceId: "alice",
                                    threadId: "t-race",
                                    toolCallId: "call-race",
                                  };
                                  void store.markDelivered(key);
                                  void store.record({
                                    ...key,
                                    workflowId: "replacement-workflow",
                                    toolName: "deploy",
                                    input: { env: "stage" },
                                    elevated: true,
                                    requestContext: {
                                      actor: {
                                        kind: "service-account",
                                        id: "different-requester",
                                      },
                                    },
                                  });
                                  return Reflect.apply(value, threadTarget, resumeArgs);
                                };
                              }
                              return typeof value === "function" ? value.bind(threadTarget) : value;
                            },
                          });
                        };
                      }
                      const value = Reflect.get(scopedTarget, scopedProperty, scopedReceiver);
                      return typeof value === "function" ? value.bind(scopedTarget) : value;
                    },
                  });
                };
              }
              const value = Reflect.get(target, property, receiver);
              return typeof value === "function" ? value.bind(target) : value;
            },
          });
        return wrap(agent);
      },
    });
    approvalStore = booted.approvals;
    await booted.registry.register({
      id: "deployer",
      backend: {
        ...localBackend,
        role: {
          inline: {
            systemPrompt: "Deploys things",
            tools: ["deploy"],
            capabilities: ["elevated"],
          },
        },
      },
    });

    await readSse(
      await booted.server.handle(
        req(
          "POST",
          "/api/agents/deployer/threads/t-race/stream",
          { task: "ship it", ...scope },
          { "x-actor": "requester-sa" },
        ),
      ),
    );
    const resumed = await readSse(
      await booted.server.handle(
        req(
          "POST",
          "/api/agents/deployer/threads/t-race/approve",
          { toolCallId: "call-race", approved: true, ...scope },
          { "x-actor": "human-approver" },
        ),
      ),
    );

    expect(resumed).toContainEqual(
      expect.objectContaining({ event: "error", data: { error: "approval_changed" } }),
    );
    expect(resumed.map((frame) => frame.event)).not.toContain("finish");
    expect(deployed).toBe(0);
  });
});

/** A deployer agent whose model asks to deploy on "ship it" and answers "hi" plainly. */
async function bootDeployer() {
  let llmCalls = 0;
  const deploy = {
    ...tool({
      name: "deploy",
      description: "deploy a service",
      parameters: z.object({ env: z.string() }),
      requireApproval: true,
      execute: async ({ env }) => `deployed to ${env}`,
    }),
    kind: "elevated" as const,
  };
  const llm: LLMProvider = {
    chat: async ({ messages }) => {
      llmCalls++;
      const last = messages[messages.length - 1];
      if (last?.role === "tool") return { content: `Done: ${last.content}`, finishReason: "stop" };
      if (last?.role === "user" && last.content === "ship it") {
        return {
          content: null,
          finishReason: "tool_calls",
          toolCalls: [{ id: "call-1", name: "deploy", input: { env: "prod" } }],
        };
      }
      return { content: "hello", finishReason: "stop" };
    },
  };
  const booted = await bootAgents({ llm, tools: { deploy } });
  await booted.registry.register({
    id: "deployer",
    backend: {
      ...localBackend,
      role: {
        inline: {
          systemPrompt: "Deploys things",
          tools: ["deploy"],
          capabilities: ["elevated"],
        },
      },
    },
  });
  return { ...booted, llmCalls: () => llmCalls };
}

const query = "namespaceId=ns&resourceId=alice";

describe("agent routes — pending-approval index", () => {
  it("lists the pending approval, refuses a new send, and records the approver", async () => {
    const { server, approvals } = await bootDeployer();
    await readSse(
      await server.handle(
        req("POST", "/api/agents/deployer/threads/t1/stream", { task: "ship it", ...scope }),
      ),
    );

    const listed = await server.handle(
      req("GET", `/api/agents/deployer/threads/t1/approvals?${query}`),
    );
    expect(listed.status).toBe(200);
    const body = await jsonOf<{ approvals: Array<Record<string, unknown>> }>(listed);
    expect(body.approvals).toMatchObject([
      { toolCallId: "call-1", toolName: "deploy", input: { env: "prod" }, expiresAt: null },
    ]);

    const blocked = await server.handle(
      req("POST", "/api/agents/deployer/threads/t1", { task: "hi", ...scope }),
    );
    expect(blocked.status).toBe(409);
    expect((await jsonOf<{ error: string }>(blocked)).error).toBe("approval_pending");
    const blockedStream = await server.handle(
      req("POST", "/api/agents/deployer/threads/t1/stream", { task: "hi", ...scope }),
    );
    expect(blockedStream.status).toBe(409);

    await readSse(
      await server.handle(
        req("POST", "/api/agents/deployer/threads/t1/approve", {
          toolCallId: "call-1",
          approved: true,
          ...scope,
        }),
      ),
    );
    expect(
      await approvals.get({
        namespaceId: "ns",
        agentId: "deployer",
        resourceId: "alice",
        threadId: "t1",
        toolCallId: "call-1",
      }),
    ).toMatchObject({ status: "approved", decidedBy: "operator" });
    const after = await server.handle(
      req("GET", `/api/agents/deployer/threads/t1/approvals?${query}`),
    );
    expect((await jsonOf<{ approvals: unknown[] }>(after)).approvals).toEqual([]);
    const next = await server.handle(
      req("POST", "/api/agents/deployer/threads/t1", { task: "hi", ...scope }),
    );
    expect(next.status).toBe(200);
  });

  it("does not approve another thread's turn when thread ids prefix each other", async () => {
    const { server } = await bootDeployer();
    // `t` exists (a plain turn); `t-1` suspends on call-1.
    await server.handle(req("POST", "/api/agents/deployer/threads/t", { task: "hi", ...scope }));
    await readSse(
      await server.handle(
        req("POST", "/api/agents/deployer/threads/t-1/stream", { task: "ship it", ...scope }),
      ),
    );
    const wrong = await server.handle(
      req("POST", "/api/agents/deployer/threads/t/approve", {
        toolCallId: "call-1",
        approved: true,
        ...scope,
      }),
    );
    expect(wrong.status).toBe(404);
    expect((await jsonOf<{ error: string }>(wrong)).error).toBe("approval_not_found");
  });

  it("a send retried with the same Idempotency-Key runs the turn once", async () => {
    const { server, memory, llmCalls } = await bootDeployer();
    const send = () =>
      server.handle(
        req(
          "POST",
          "/api/agents/deployer/threads/t2",
          { task: "hi", ...scope },
          { "idempotency-key": "client-req-1" },
        ),
      );
    const first = await send();
    const retry = await send();
    expect(first.status).toBe(200);
    expect(retry.status).toBe(200);
    expect((await jsonOf<{ text: string }>(retry)).text).toBe("hello");
    expect(llmCalls()).toBe(1);
    const stored = await memory.getMessages({ namespaceId: "ns", threadId: "t2" });
    expect(stored.map((m) => m.role)).toEqual(["user", "assistant"]);
  });
});

describe("agent routes — turn edge cases", () => {
  it("a non-stream send whose turn suspends answers 202 with the pending approval", async () => {
    const { server } = await bootDeployer();
    const res = await server.handle(
      req("POST", "/api/agents/deployer/threads/t3", { task: "ship it", ...scope }),
    );
    expect(res.status).toBe(202);
    expect(await jsonOf<Record<string, unknown>>(res)).toMatchObject({
      threadId: "t3",
      suspended: true,
      approvals: [{ toolCallId: "call-1", toolName: "deploy", status: "pending" }],
    });
  });

  it("the same Idempotency-Key with a different message answers 422", async () => {
    const { server } = await bootDeployer();
    const send = (task: string) =>
      server.handle(
        req(
          "POST",
          "/api/agents/deployer/threads/t4",
          { task, ...scope },
          { "idempotency-key": "client-req-2" },
        ),
      );
    expect((await send("hi")).status).toBe(200);
    const mismatch = await send("hi again");
    expect(mismatch.status).toBe(422);
    expect((await jsonOf<{ error: string }>(mismatch)).error).toBe("idempotency_key_mismatch");
  });

  it("refuses to deliver an agent turn's approval signal directly", async () => {
    const { server, approvals } = await bootDeployer();
    await readSse(
      await server.handle(
        req("POST", "/api/agents/deployer/threads/t5/stream", { task: "ship it", ...scope }),
      ),
    );
    const row = await approvals.get({
      namespaceId: "ns",
      agentId: "deployer",
      resourceId: "alice",
      threadId: "t5",
      toolCallId: "call-1",
    });
    const signals = await jsonOf<{ signals: Array<Record<string, unknown>> }>(
      await server.handle(req("GET", "/api/signals")),
    );
    expect(signals.signals.find((s) => s.workflowId === row!.workflowId)).toMatchObject({
      agentThread: { namespaceId: "ns", threadId: "t5", agentId: "deployer" },
    });

    const direct = await server.handle(
      req("POST", `/api/runs/${row!.workflowId}/signal`, {
        signalName: "approve:call-1",
        payload: { approved: true },
      }),
    );
    expect(direct.status).toBe(409);
    expect((await jsonOf<{ error: string }>(direct)).error).toBe("agent_approval");
    const token = await server.handle(
      req("POST", `/api/runs/${row!.workflowId}/signals/approve:call-1/token`, {
        expiresInMs: 60_000,
      }),
    );
    expect(token.status).toBe(409);
    expect((await jsonOf<{ error: string }>(token)).error).toBe("agent_approval");
    expect(
      (
        await approvals.get({
          namespaceId: "ns",
          agentId: "deployer",
          resourceId: "alice",
          threadId: "t5",
          toolCallId: "call-1",
        })
      )?.status,
    ).toBe("pending");
  });
});
