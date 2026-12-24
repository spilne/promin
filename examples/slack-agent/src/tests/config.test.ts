import { describe, expect, it } from "bun:test";
import { readdir } from "node:fs/promises";
import { join } from "node:path";
import { createHttpModel } from "@promin/agent";
import { AgentConfigSchema } from "../config.ts";
import { describeCall } from "../describe.ts";

const root = join(import.meta.dir, "../..");
const presets = (await readdir(join(root, "presets"))).map((name) => `presets/${name}`);

describe("agent.json", () => {
  for (const file of ["k8s/example/agent.json", ...presets]) {
    it(`${file} is valid`, async () => {
      const config = AgentConfigSchema.parse(await Bun.file(join(root, file)).json());
      for (const model of config.models) createHttpModel({ config: model });
      expect(config.limits.steps).toBeGreaterThan(0);
    });
  }

  it("refuses what it does not know, so that a typo cannot switch off a rule", () => {
    const base = { name: "a", instructions: "x", model: { name: "m" } };
    expect(AgentConfigSchema.safeParse(base).success).toBe(true);
    expect(AgentConfigSchema.safeParse({ ...base, aprovers: ["U1"] }).success).toBe(false);
    const rules = [{ tools: ["x"], chanels: ["C1"], action: "run" }];
    expect(AgentConfigSchema.safeParse({ ...base, rules }).success).toBe(false);
  });
});

it("shows no arguments of a command in the channel", () => {
  const shown = (command: string) =>
    describeCall({ name: "shell", input: { workspace: "data", command } });
  expect(shown("cd /tmp && curl -H 'token: abc' x")).toBe("Running curl in data");
  expect(shown("for i in 1 2; do echo secret; done")).toBe("Running a script in data");
  expect(shown("TOKEN=abc curl x")).not.toContain("abc");
});
