import { describe, expect, it } from "bun:test";
import { FakeWallClock } from "@promin/workflow";
import { agent } from "../../agent/agent-builder.ts";
import { scriptedLLM } from "../../testing/scripted-llm.ts";
import { createMcpAbility } from "../mcp-ability.ts";
import { McpClientPool, type McpConnect } from "../mcp-client-pool.ts";
import { createTestMcpServer, inMemoryConnect, text, until } from "./mcp-test-server.ts";

function setup() {
  const clock = FakeWallClock.create(0);
  const { connect } = inMemoryConnect(() =>
    createTestMcpServer({
      tools: [{ name: "search", inputSchema: { type: "object" }, handler: () => text("found") }],
    }),
  );
  let down = true;
  let tries = 0;
  const flaky: McpConnect = (params) => {
    if (params.server.name !== "logs") return connect(params);
    tries++;
    return down ? Promise.reject(new Error("connection refused")) : connect(params);
  };
  const pool = new McpClientPool({ connect: flaky });
  const servers = ["logs", "wiki"].map((name) => ({
    name,
    transport: "stdio" as const,
    command: name,
    requireApproval: false,
  }));
  return { clock, pool, servers, tries: () => tries, recover: () => (down = false) };
}

describe("createMcpAbility", () => {
  it("adds the tools of a server that was down once it answers", async () => {
    const { clock, pool, servers, tries, recover } = setup();
    const unavailable: string[] = [];
    const ability = await createMcpAbility({
      servers,
      pool,
      clock,
      onUnavailable: ({ server }) => unavailable.push(server),
    });
    const llm = scriptedLLM(["one", "two"]);
    const built = agent("a").model(llm).abilities(ability).build({ namespaceId: "n" });
    const offered = (index: number) => llm.calls[index]!.tools!.map(({ name }) => name);
    await (await built.thread("t")).send("hi");
    expect(offered(0)).toEqual(["wiki__search"]);
    expect(unavailable).toEqual(["logs"]);
    recover();
    const before = tries();
    clock.advance(60_000);
    await until(() => tries() > before && clock.pendingCount() === 0);
    await (await built.thread("t")).send("again");
    expect(offered(1).toSorted()).toEqual(["logs__search", "wiki__search"]);
    await pool.closeAll();
  });

  it("fails without a handler for servers that are down", async () => {
    const { pool, servers } = setup();
    await expect(createMcpAbility({ servers, pool })).rejects.toThrow("logs is unavailable");
    await pool.closeAll();
  });
});
