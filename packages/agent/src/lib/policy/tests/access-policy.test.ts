import { expect, it } from "bun:test";
import type { ToolScope } from "../../tool.ts";
import { createAccessPolicy } from "../access-policy.ts";

const policy = createAccessPolicy({
  rules: [
    { tools: ["db__*"], threads: ["T1:public:*"], action: { deny: "Not in this channel." } },
    { tools: ["db__read.all", "web_*"], action: "run" },
    { tools: ["db__*"], people: ["U1", "U2"], action: "ask" },
    { tools: ["db__*"], action: { deny: "Ask the data team." } },
  ],
});
const verdict = (name: string, params: { who?: string; threadId?: string } = {}) => {
  const { who, threadId = "T1:private:1" } = params;
  const scope: ToolScope = {
    threadId,
    ...(who && { securityContext: { actor: { kind: "user", id: who } } }),
  };
  return policy({ call: { id: "c", name, input: {} }, tool: undefined, scope });
};

it("lets the first matching rule decide", () => {
  expect(verdict("web_search")).toBe("run");
  expect(verdict("db__read.all")).toBe("run");
  expect(verdict("db__write", { who: "U1" })).toBe("ask");
  expect(verdict("db__read.all", { who: "U1", threadId: "T1:public:9" })).toEqual({
    deny: "Not in this channel.",
  });
});

it("matches whole names, literally", () => {
  expect(verdict("db__readXall")).toEqual({ deny: "Ask the data team." });
  expect(verdict("db__write", { who: "U11" })).toEqual({ deny: "Ask the data team." });
  expect(verdict("my_web_search")).toBeUndefined();
});

it("treats an unknown sender as nobody", () => {
  expect(verdict("db__write")).toEqual({ deny: "Ask the data team." });
});
