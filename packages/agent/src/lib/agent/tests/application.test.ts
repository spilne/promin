import { expect, test } from "bun:test";
import { workflow, InMemoryWorkflowStorage } from "@promin/workflow";
import { agent, promin, tool, ProminConfigurationError } from "../../../index.ts";
import { echoLLM, scriptedLLM } from "../../../testing.ts";
import { freshRunner } from "../../tests/engine-harness.ts";

const double = workflow<number>("double")
  .step("multiply", ({ input }) => input * 2)
  .build();

test("shares one runner across agents and bound workflows, with local overrides", async () => {
  const storage = new InMemoryWorkflowStorage();
  const base = promin()
    .agents({ helper: agent("helper") })
    .workflows({ double });
  const app = base
    .model(echoLLM({ template: "shared" }))
    .storage(storage)
    .agents({ special: agent("special").model(echoLLM({ template: "local" })) })
    .build();
  expect(await app.agent("helper").stream("hi", { runId: "hello" }).text).toBe("shared");
  expect(await app.agent("special").stream("hi").text).toBe("local");
  expect(app.workflow("double").runner).toBe(app.runner);
  expect(await app.workflow("double").run({ workflowId: "d", input: 21 })).toBe(42);
  expect((await storage.loadWorkflow("hello"))?.status).toBe("completed");
  expect((await storage.loadWorkflow("d"))?.status).toBe("completed");
  expect(() => base.build()).toThrow("model");
  expect(base.model(echoLLM()).build().runner).not.toBe(app.runner);
});

test("rejects duplicate registrations and conflicting dependencies", () => {
  const ping = tool("ping")
    .description("Ping")
    .execute(() => "ok");
  const base = promin()
    .model(echoLLM())
    .agents({ a: agent("a").tools(ping) });
  expect(() => base.agents({ a: agent("b") })).toThrow("Duplicate agent");
  expect(() => base.tools(ping).build()).toThrow("Duplicate tool");
  const { runner, storage } = freshRunner();
  expect(base.build({ runner }).runner).toBe(runner);
  expect(() => base.storage(storage).build({ runner })).toThrow("runner");
});

test("replaying an application turn consumes no further model or tool calls", async () => {
  const model = scriptedLLM([
    {
      content: null,
      finishReason: "tool_calls",
      toolCalls: [{ id: "read", name: "stock", input: {} }],
    },
    "Five left.",
  ]);
  let reads = 0;
  const stock = tool("stock")
    .description("Read stock")
    .execute(() => {
      reads++;
      return 5;
    });
  const app = promin()
    .model(model)
    .tools(stock)
    .agents({ shop: agent("shop") })
    .build();
  for (let attempt = 0; attempt < 2; attempt++) {
    const run = await app.agent("shop").invoke("Stock?", { runId: "stock-check" });
    expect(await run.text).toBe("Five left.");
  }
  model.assertDone();
  expect(model.calls[1]!.messages.at(-1)).toMatchObject({ role: "tool", content: "5" });
  expect(reads).toBe(1);
});

test("reports configuration codes and suggests registered keys for dynamic callers", () => {
  const app = promin()
    .model(echoLLM())
    .agents({ support: agent("internal") })
    .build();
  const failures = [
    [
      () => Reflect.apply(app.agent, app, ["suport"]),
      "unknown_registration",
      "Registered keys: support",
    ],
    [() => Reflect.apply(app.workflow, app, ["unknown"]), "unknown_registration", ".workflows("],
    [
      () =>
        promin()
          .agents({ a: agent("a") })
          .build(),
      "missing_model",
      ".model(provider)",
    ],
    [() => agent("a").maxSteps(-1), "invalid_limit", "positive integer"],
    [() => tool(" "), "invalid_name", "blank"],
  ] as const;
  for (const [act, code, hint] of failures) {
    expect(act).toThrow(ProminConfigurationError);
    expect(act).toThrow(expect.objectContaining({ code, message: expect.stringContaining(hint) }));
  }
});

test("application middleware wraps local hooks and replays the whole chain", async () => {
  const order: string[] = [];
  const model = scriptedLLM(["ok"]);
  const preset = agent("helper").configure({
    hooks: {
      beforeTurn: async ({ messages }) => {
        order.push("local");
        expect(messages[0]?.content).toBe("shared");
      },
      afterTurn: async () => {
        order.push("local done");
      },
    },
  });
  const app = promin()
    .model(model)
    .agents({ preset })
    .use({
      beforeTurn: async ({ messages }) => {
        order.push("outer");
        return [{ role: "system", content: "shared" }, ...messages];
      },
      afterTurn: async () => {
        order.push("outer done");
      },
    })
    .use({
      beforeTurn: async () => {
        order.push("inner");
      },
      afterTurn: async () => {
        order.push("inner done");
      },
    })
    .build();
  for (let i = 0; i < 2; i++) await app.agent("preset").invoke("hi", { runId: "repeat" });
  expect(order).toEqual(["outer", "inner", "local", "local done", "inner done", "outer done"]);
  expect(model.calls[0]!.messages[0]?.content).toBe("shared");
  model.assertDone();
});

test("a failed before hook stops the turn before the model", async () => {
  const model = scriptedLLM([]);
  const app = promin()
    .model(model)
    .agents({ a: agent("a") })
    .use({
      beforeTurn: async () => {
        throw new Error("policy failed");
      },
    })
    .build();
  await expect(app.agent("a").invoke("hi")).rejects.toThrow("policy failed");
  model.assertDone();
});

test("shared tools stay isolated from per-agent additions and preset branches", async () => {
  const model = scriptedLLM(["a", "b", "c"]);
  const ping = tool("ping")
    .description("Ping")
    .execute(() => true);
  const local = tool("local")
    .description("Private")
    .execute(() => true);
  const base = promin()
    .model(model)
    .agents({ a: agent("a").tools(local), b: agent("b") });
  const app = base.tools(ping).build();
  await app.agent("a").invoke("first");
  await app.agent("b").invoke("second");
  await base.build().agent("b").invoke("third");
  expect(model.calls.map((call) => (call.tools ?? []).map((entry) => entry.name))).toEqual([
    ["local", "ping"],
    ["ping"],
    [],
  ]);
  expect(() => base.tools(ping, ping).build()).toThrow("Duplicate tool");
});
