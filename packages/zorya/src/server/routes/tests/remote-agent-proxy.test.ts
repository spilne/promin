import { describe, expect, it } from "bun:test";
import { RemoteAgent } from "@promin/agent";
import { bootAgents, jsonOf, req } from "./agent-gateway-harness.ts";

const scope = { namespaceId: "team-a", resourceId: "alice" };
const approval = {
  toolCallId: "call-1",
  toolName: "shell",
  input: { cmd: "pwd" },
  elevated: true,
  requestedAt: 10,
  expiresAt: null,
  status: "pending" as const,
};

function remoteHarness() {
  const seen: string[] = [];
  const fetcher = async (url: string, init: RequestInit): Promise<Response> => {
    seen.push(`${init.method} ${url}`);
    if (url.includes("/messages?")) return new Response("node unavailable", { status: 503 });
    if (url.includes("/approvals?")) return Response.json({ approvals: [approval] });
    if (url.endsWith("/stream")) {
      return new Response(
        `event: approval-requested\ndata: ${JSON.stringify(approval)}\n\nevent: suspended\ndata: {}\n\n`,
        { headers: { "content-type": "text/event-stream" } },
      );
    }
    return Response.json(
      { threadId: "t1", suspended: true, approvals: [approval] },
      { status: 202 },
    );
  };
  return {
    seen,
    boot: () =>
      bootAgents({
        backend: {
          type: "remote",
          endpoint: "https://node.example",
          remoteAgentId: "support",
        },
        resolve: () =>
          new RemoteAgent({
            endpoint: "https://node.example",
            remoteAgentId: "support",
            fetch: fetcher,
          }),
      }),
  };
}

describe("remote agent coordinator proxy", () => {
  it("returns a remote non-stream suspension as 202 and lists its approval", async () => {
    const h = remoteHarness();
    const { server } = await h.boot();
    const sent = await server.handle(
      req("POST", "/api/agents/support/threads/t1", { task: "run", ...scope }),
    );
    expect(sent.status).toBe(202);
    expect(await jsonOf<Record<string, unknown>>(sent)).toMatchObject({
      suspended: true,
      approvals: [approval],
    });

    const listed = await server.handle(
      req("GET", "/api/agents/support/threads/t1/approvals?namespaceId=team-a&resourceId=alice"),
    );
    expect(listed.status).toBe(200);
    expect(await jsonOf<Record<string, unknown>>(listed)).toEqual({ approvals: [approval] });
  });

  it("relays stream suspension frames instead of finishing successfully", async () => {
    const h = remoteHarness();
    const { server } = await h.boot();
    const response = await server.handle(
      req("POST", "/api/agents/support/threads/t1/stream", { task: "run", ...scope }),
    );
    expect(response.status).toBe(200);
    const text = await response.text();
    expect(text).toContain("event: approval-requested");
    expect(text).toContain("event: suspended");
    expect(text).not.toContain("event: error");
    expect(text).not.toContain("event: finish");
  });

  it("surfaces a failed message read and refuses insecure approval relay explicitly", async () => {
    const h = remoteHarness();
    const { server } = await h.boot();
    const messages = await server.handle(
      req("GET", "/api/agents/support/threads/t1/messages?namespaceId=team-a&resourceId=alice"),
    );
    expect(messages.status).toBe(500);

    const approve = await server.handle(
      req("POST", "/api/agents/support/threads/t1/approve", {
        ...scope,
        toolCallId: "call-1",
        approved: true,
      }),
    );
    expect(approve.status).toBe(501);
    expect(await jsonOf<Record<string, unknown>>(approve)).toMatchObject({
      error: "resume_unsupported",
    });
    expect(h.seen.every((call) => !call.includes("/approve"))).toBe(true);
  });
});
