import { agent, promin, type LLMProvider } from "../../index.ts";
import { workflow } from "@promin/workflow";
import { z } from "zod";

declare const model: LLMProvider;
const report = agent("report").output(z.object({ n: z.number() }));
const describe = workflow<number>("describe")
  .step("string", ({ input }) => String(input))
  .build();
const app = promin().model(model).agents({ report }).workflows({ describe }).build();
export const result: Promise<string> = app.workflow("describe").run({ workflowId: "ok", input: 1 });
export const output: Promise<{ n: number } | undefined> = app
  .agent("report")
  .stream("count").output;
// @ts-expect-error unknown registration
app.agent("missing");
// @ts-expect-error typed workflows require their own input
app.workflow("describe").run({ workflowId: "bad", input: "one" });
// @ts-expect-error structured output isn't a string
export const wrong: Promise<string> = app.agent("report").stream("count").output;
