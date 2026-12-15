/** Reopen a durable SQLite workflow and replay it without re-running its steps. */
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Database } from "bun:sqlite";
import { promin } from "@promin/agent";
import { workflow } from "@promin/workflow";
import { SqliteWorkflowStorage } from "@promin/sqlite";

export async function replayOrder(): Promise<{ result: string; executions: number }> {
  let executions = 0;
  const order = workflow<{ orderId: string }>("fulfill-order")
    .step("reserve", ({ input }) => {
      executions++;
      return `reservation-${input.orderId}`;
    })
    .step("ship", ({ prev }) => {
      executions++;
      return `shipped ${prev}`;
    })
    .build();

  const directory = await mkdtemp(join(tmpdir(), "promin-order-"));
  const filename = join(directory, "workflow.sqlite");
  const preset = promin().workflows({ order });
  async function run() {
    const db = new Database(filename);
    try {
      const app = preset.storage(SqliteWorkflowStorage.make({ db })).build();
      return await app
        .workflow("order")
        .run({ workflowId: "order-1042", input: { orderId: "1042" } });
    } finally {
      db.close();
    }
  }
  try {
    const first = await run();
    const result = await run();
    if (first !== result || executions !== 2)
      throw new Error("Expected replay of both completed steps");
    return { result, executions };
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
}

if (import.meta.main) console.log(await replayOrder());
