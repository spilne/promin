import { expect, it } from "bun:test";
import {
  InMemorySandboxCoordinator,
  type ContainerRuntime,
  type SandboxRequest,
} from "@promin/container";
import { createProductionSandboxRunner } from "./sandbox-runner-host.ts";

const digest = `registry.example/sandbox@sha256:${"a".repeat(64)}`;
const request: SandboxRequest = {
  namespace: "tenant-a",
  sessionId: "session-1",
  image: digest,
  command: ["true"],
  input: "{}",
  memoryLimit: "256Mi",
  cpuLimit: "500m",
  ephemeralStorageLimit: "1Gi",
  ttlMs: 1_000,
};

it("requires and uses the supplied shared sandbox coordinator", async () => {
  let executions = 0;
  const runtime: ContainerRuntime = {
    isolation: "sandbox",
    run: async () => {
      executions++;
      return { exitCode: 0, stdout: "", stderr: "", durationMs: 1 };
    },
  };
  const coordinator = new InMemorySandboxCoordinator({ maxEntries: 0 });
  const runner = createProductionSandboxRunner({ runtime, coordinator });

  await expect(runner.run(request)).rejects.toThrow("ledger");
  expect(executions).toBe(0);
  expect(() => createProductionSandboxRunner({ runtime, coordinator: undefined as never })).toThrow(
    "coordinator",
  );
});
