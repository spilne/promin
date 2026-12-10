// ---------------------------------------------------------------------------
// ZoryaWorker refuses, at construction, workflows that declare `queue`
// limits: it drives steps inline and would silently ignore them.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { InMemoryWorkflowStorage, workflow } from "@promin/workflow";
import { InMemoryWorkerRegistry } from "@promin/workflow/distributed";
import { ZoryaWorker } from "../worker.ts";
import type { ZoryaClient } from "../zorya-client.ts";

const client = {
  url: "http://zorya.test",
  storage: new InMemoryWorkflowStorage(),
  workerRegistry: new InMemoryWorkerRegistry(),
} as unknown as ZoryaClient;

const host = (workflows: ConstructorParameters<typeof ZoryaWorker>[0]["workflows"]) =>
  new ZoryaWorker({ client, workflows, controlSocket: false, pollWorkflowStarts: false });

describe("ZoryaWorker queue limits", () => {
  it("refuses a workflow-level concurrency limit", () => {
    const capped = workflow<null>({ name: "capped", queue: { concurrencyLimit: 2 } })
      .step("s", () => 1)
      .build();
    expect(() => host([capped])).toThrow(
      /workflow "capped": the workflow declares a `queue` limit/,
    );
  });

  it("refuses a step-level limit, naming the step", () => {
    const capped = workflow<null>({ name: "step-capped", version: "2" })
      .step("free", () => 1)
      .step("narrow", () => 2, { queue: { concurrencyLimit: 1 } })
      .build();
    expect(() => host([capped])).toThrow(
      /workflow "step-capped" version "2": step "narrow" declares a `queue` limit/,
    );
  });

  it("refuses a limit on a child workflow it would host", () => {
    const child = workflow<null>({ name: "child", queue: { concurrencyLimit: 1 } })
      .step("s", () => 1)
      .build();
    const parent = workflow<null>({ name: "parent" })
      .subworkflow("c", child, { input: () => null, workflowId: () => "c-1" })
      .build();
    expect(() => host([parent])).toThrow(/workflow "child"/);
  });

  it("accepts workflows without limits", () => {
    const free = workflow<null>({ name: "free" })
      .step("s", () => 1)
      .build();
    expect(() => host([free])).not.toThrow();
  });
});
