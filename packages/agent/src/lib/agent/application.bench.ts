// bun --conditions=@promin/source packages/agent/src/lib/agent/application.bench.ts
import { agent, promin, tool } from "../../index.ts";
import { echoLLM } from "../testing/mock-llm.ts";

const tools = Array.from({ length: 100 }, (_, i) =>
  tool("tool" + i)
    .description("Test")
    .execute(() => true),
);
const agents = Object.fromEntries(
  Array.from({ length: 100 }, (_, i) => ["agent" + i, agent("agent" + i)]),
);
const base = promin()
  .model(echoLLM())
  .tools(...tools)
  .agents(agents);
for (let i = 0; i < 10; i++) base.build();
const samples: number[] = [];
for (let i = 0; i < 7; i++) {
  const start = performance.now();
  for (let j = 0; j < 100; j++) base.build();
  samples.push((performance.now() - start) / 100);
}
console.log("100 agents and 100 shared tools, median ms/build", samples.sort((a, b) => a - b)[3]);
