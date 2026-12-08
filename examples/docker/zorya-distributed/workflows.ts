import { DataFrame } from "@promin/data";
import { workflow } from "@promin/workflow";
import { profileRequest, profileWorkflowName, type DatasetId } from "./data-quality.ts";

export interface DistributedJobInput {
  readonly id?: number;
  readonly delayMs?: number;
}

const pause = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

/**
 * A small, deterministic workload for demonstrating queue distribution.
 * Replace the steps with application work; the worker topology is unchanged.
 */
export const distributedJob = workflow<DistributedJobInput>({
  name: "distributed-job",
  type: "docker-example",
  version: "1",
})
  .step("execute", async ({ input }) => {
    const delayMs = Math.max(0, Math.min(input.delayMs ?? 50, 5_000));
    await pause(delayMs);
    return {
      id: input.id ?? null,
      worker: process.env.WORKER_ID ?? "unknown-worker",
      delayMs,
    };
  })
  .step("finalize", async ({ prev }) => ({ ...prev, finalized: true }))
  .build();

const sampleRows = {
  orders: [
    { orderId: "O-101", region: "West", total: 145 },
    { orderId: "O-102", region: null, total: 82 },
    { orderId: "O-102", region: null, total: 82 },
    { orderId: "O-103", region: "East", total: null },
    { orderId: "O-104", region: "West", total: 910 },
    { orderId: "O-105", region: "Central", total: 230 },
  ],
  inventory: [
    { sku: "A-10", warehouse: "North", stock: 25 },
    { sku: "A-11", warehouse: "North", stock: 0 },
    { sku: "B-20", warehouse: null, stock: 6 },
    { sku: "C-30", warehouse: "South", stock: null },
  ],
};

export const profileDataset = workflow<{ datasetId: DatasetId }>({
  name: profileWorkflowName,
  type: "docker-example",
  version: "1",
})
  .step("profile", async ({ input }) => {
    const { datasetId } = profileRequest.parse(input);
    const rows: Record<string, unknown>[] = sampleRows[datasetId];
    const report = await DataFrame.fromArray(rows).profile();
    return {
      datasetId,
      rowCount: report.rowCount,
      duplicateRows: report.duplicateRows,
      columns: Object.entries(report.columns).map(([name, column]) => ({
        name,
        type: column.type,
        missing: column.nullCount,
      })),
    };
  })
  .build();
