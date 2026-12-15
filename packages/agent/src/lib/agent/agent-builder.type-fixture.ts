import { z } from "zod";
import { agent, type LLMProvider } from "../../index.ts";
declare const provider: LLMProvider;
const preset = agent("test")
  .instructions("Answer briefly.")
  .output(z.object({ n: z.number() }));
// @ts-expect-error A model must be supplied before building.
preset.build();
const run = preset.model(provider).maxSteps(2).build().stream("hello");
export const output: Promise<{ n: number } | undefined> = run.output;
// @ts-expect-error The output is inferred from the schema, not any.
export const wrong: Promise<{ n: string } | undefined> = run.output;
