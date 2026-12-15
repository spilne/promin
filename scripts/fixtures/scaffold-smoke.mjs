// Copied into a freshly scaffolded consumer by smoke-package-exports.ts.
import assert from "node:assert/strict";
import { ProminConfigSchema } from "@promin/cli";
import config from "./promin.config.ts";
import { LocalAgent } from "@promin/agent";
import {
  createWorkflowRunner,
  FakeWallClock,
  InMemoryWorkflowStorage,
  InMemoryWorkflowVersionRegistry,
  RecoveryStrategy,
  workflow,
} from "@promin/workflow";
import { assistant } from "./src/agents/assistant.ts";
import { welcome } from "./src/workflows/welcome.ts";
import lookupWeather from "./src/tools/lookup-weather.ts";
import { forecast } from "./src/lib/weather.ts";

const project = ProminConfigSchema.parse(config);
assert.equal(project.name, process.argv[2]);
const manifest = await Bun.file(new URL("./package.json", import.meta.url)).json();
assert.equal(manifest.name, "promin-demo-kyiv");
const model = project.models.find((entry) => entry.provider === "scripted");
assert.ok(model, "The generated configuration must register an offline model");

const multipart = await model.llm.chat({
  messages: [{ role: "user", content: [{ type: "text", text: "Weather in Odesa?" }] }],
});
assert.equal(multipart.toolCalls[0].input.city, "Odesa");

const clock = FakeWallClock.create(0);
const registry = new InMemoryWorkflowVersionRegistry();
const storage = new InMemoryWorkflowStorage({ clock });
const runner = createWorkflowRunner({ storage, registry, clock });
const role = assistant.backend.role.inline;
assert.deepEqual(role.tools, [lookupWeather.name]);
const agent = new LocalAgent({
  agent: {
    name: assistant.id,
    llm: model.llm,
    systemPrompt: role.systemPrompt,
    tools: { [lookupWeather.name]: lookupWeather },
  },
  runner,
  namespaceId: "starter",
});
const reply = await agent.invoke({ task: "Weather in Kyiv?" });
assert.ok((await reply.text).includes(forecast("Kyiv")));

const greeting = await runner.run({
  workflow: welcome,
  workflowId: "welcome-1",
  input: { name: "Ada" },
});
assert.deepEqual(greeting, { greeting: "Hello, Ada!", loud: "HELLO, ADA!" });

const risky = workflow({ name: "risky", version: "1" })
  .step("validate", ({ input }) => {
    if (!input.value) throw new Error("input.value is empty. Provide a value and retry.");
    return input.value;
  })
  .build();
const outcome = await runner.runSafe({
  workflow: risky,
  workflowId: "risky-1",
  input: { value: "" },
});
assert.ok(outcome.error);
assert.match(outcome.failure.message, /input\.value is empty\. Provide a value and retry/);

await registry.register(risky);
await storage.createWorkflow({
  workflowId: "abandoned",
  workflowName: risky.name,
  version: risky.version,
  input: { value: "recovered" },
});
clock.advance(1);
const recovered = await runner.recover(
  RecoveryStrategy.builder().resumeRecent({ concurrent: 1 }).build(),
);
await recovered.settled;
assert.equal(recovered.resumed, 1);
assert.equal((await storage.loadWorkflow("abandoned")).result, "recovered");
