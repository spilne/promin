import { expect, it } from "bun:test";
import { runBreakGlassCommand } from "../../security-break-glass-cli.ts";

it("prints help without loading optional PostgreSQL peers or requiring environment secrets", async () => {
  const result = await runBreakGlassCommand(["--help"], {});
  expect(result.usage).toContain("--mode bearer|browser");
});
