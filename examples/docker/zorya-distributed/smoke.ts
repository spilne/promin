import { deepStrictEqual } from "node:assert";

interface WorkerDto {
  readonly workerId: string;
  readonly status: string;
  readonly completedCount?: number;
}

interface RunDto {
  readonly status: string;
  readonly result?: unknown;
}

interface DeploymentDto {
  readonly deploymentId: string;
  readonly endpoint: string;
}

const baseUrl = process.env.ZORYA_URL ?? "http://central:4100";
const apiKey = required("ZORYA_API_KEY");
const workflowRuns = Number(process.env.SMOKE_WORKFLOW_RUNS ?? 64);
const agentInvocations = Number(process.env.SMOKE_AGENT_INVOCATIONS ?? 40);
const agents = ["research-agent", "support-agent"] as const;
const poolWorkerIds = new Set(["worker-one", "worker-two", "worker-three", "worker-four"]);
let workerBaseline = new Map<string, number>();

await waitFor("coordinator readiness", async () => (await fetch(`${baseUrl}/api/ready`)).ok);
await waitFor("four online workers", async () => {
  const body = await api<{ workers: WorkerDto[] }>("/api/workers");
  const online = body.workers.filter(
    (worker) => worker.status === "online" && poolWorkerIds.has(worker.workerId),
  );
  if (online.length !== poolWorkerIds.size) return false;
  workerBaseline = new Map(
    online.map((worker) => [worker.workerId, worker.completedCount ?? 0] as const),
  );
  return true;
});
await waitFor("two remote agents", async () => {
  const body = await api<{ agents: Array<{ id: string }> }>("/api/agents");
  return agents.every((id) => body.agents.some((agent) => agent.id === id));
});
await waitFor("two replicas registered for each remote agent", async () => {
  const body = await api<{ deployments: DeploymentDto[] }>("/api/remote-deployments");
  return agents.every(
    (_, index) =>
      body.deployments.filter(
        (deployment) => deployment.endpoint === `http://agent-${index === 0 ? "one" : "two"}:4200`,
      ).length >= 2,
  );
});

const agentLatencies: number[] = [];
const agentHosts = new Map(agents.map((agent) => [agent, new Set<string>()] as const));
await Promise.all(
  Array.from({ length: agentInvocations }, async (_, index) => {
    const agentId = agents[index % agents.length]!;
    const started = performance.now();
    const result = await api<{ text: string }>(`/api/agents/${agentId}/invoke`, {
      method: "POST",
      body: JSON.stringify({
        task: `request-${index}`,
        namespaceId: "docker-smoke",
        resourceId: "load-client",
      }),
    });
    agentLatencies.push(performance.now() - started);
    assert(result.text.includes(agentId), `${agentId} returned an unexpected response`);
    const host = / on ([^ ]+) heard:/.exec(result.text)?.[1];
    assert(host, `${agentId} response did not identify its replica`);
    agentHosts.get(agentId)!.add(host);
  }),
);
for (const agentId of agents) {
  assert(
    agentHosts.get(agentId)!.size > 1,
    `${agentId} traffic reached only one replica: ${[...agentHosts.get(agentId)!].join(", ")}`,
  );
}

for (let turn = 0; turn < 6; turn++) {
  await api(`/api/agents/research-agent/threads/shared-thread`, {
    method: "POST",
    headers: { "Idempotency-Key": `shared-turn-${turn}` },
    body: JSON.stringify({
      task: `thread-${turn}`,
      namespaceId: "docker-smoke",
      resourceId: "load-client",
    }),
  });
}
const history = await api<{ messages: unknown[] }>(
  "/api/agents/research-agent/threads/shared-thread/messages?namespaceId=docker-smoke&resourceId=load-client",
);
assert(
  history.messages.length === 12,
  `shared thread has ${history.messages.length}, expected 12 messages`,
);

// Losing one replica's registration must immediately fall back to its live
// sibling. The replica will receive 410 on its next heartbeat and re-register.
const registered = await api<{ deployments: DeploymentDto[] }>("/api/remote-deployments");
for (const endpoint of ["http://agent-one:4200", "http://agent-two:4200"]) {
  const leaving = registered.deployments.find((deployment) => deployment.endpoint === endpoint);
  assert(leaving, `no deployment registered for ${endpoint}`);
  const response = await rawApi(`/api/remote-deployments/${leaving.deploymentId}`, {
    method: "DELETE",
  });
  assert(response.status === 204, `unregister ${leaving.deploymentId} returned ${response.status}`);
}
for (const agentId of agents) {
  const result = await api<{ text: string }>(`/api/agents/${agentId}/invoke`, {
    method: "POST",
    body: JSON.stringify({
      task: "after-one-registration-left",
      namespaceId: "docker-smoke",
      resourceId: "load-client",
    }),
  });
  assert(result.text.includes(agentId), `${agentId} disappeared with one sibling registration`);
}

const workflowStarted = performance.now();
const workflowIds = await Promise.all(
  Array.from({ length: workflowRuns }, async (_, index) => {
    const response = await api<{ workflowId: string }>("/api/workflows/distributed-job/runs", {
      method: "POST",
      body: JSON.stringify({ input: { id: index, delayMs: 50 } }),
    });
    return response.workflowId;
  }),
);
await Promise.all(
  workflowIds.map((workflowId) =>
    waitFor(`run ${workflowId}`, async () => {
      const run = await api<RunDto>(`/api/runs/${encodeURIComponent(workflowId)}`);
      if (["failed", "cancelled", "tripwire"].includes(run.status)) {
        throw new Error(`run ${workflowId} ended as ${run.status}`);
      }
      return run.status === "completed";
    }),
  ),
);
const workflowElapsedMs = performance.now() - workflowStarted;

await waitFor("work distributed to all workers", async () => {
  const body = await api<{ workers: WorkerDto[] }>("/api/workers");
  const online = body.workers.filter(
    (worker) => worker.status === "online" && poolWorkerIds.has(worker.workerId),
  );
  return (
    online.length === poolWorkerIds.size &&
    online.every(
      (worker) =>
        (worker.completedCount ?? 0) > (workerBaseline.get(worker.workerId) ?? Number.MAX_VALUE),
    )
  );
});

await checkDataQualityApp();

agentLatencies.sort((a, b) => a - b);
const p50 = percentile(agentLatencies, 0.5);
const p95 = percentile(agentLatencies, 0.95);
const throughput = workflowRuns / (workflowElapsedMs / 1_000);

console.log("\nDistributed Zorya smoke test passed");
console.log(`  topology:         1 coordinator, 4 workers, 2×2 remote-agent replicas`);
console.log(`  agent requests:   ${agentInvocations}`);
console.log(
  `  agent replicas:   ${agents.map((id) => `${id}=${[...agentHosts.get(id)!].join(",")}`).join(" ")}`,
);
console.log(`  agent latency:    p50=${p50.toFixed(1)}ms p95=${p95.toFixed(1)}ms`);
console.log(`  workflow runs:    ${workflowRuns} in ${workflowElapsedMs.toFixed(1)}ms`);
console.log(`  run throughput:   ${throughput.toFixed(1)} completed runs/s`);

async function checkDataQualityApp(): Promise<void> {
  const appUrl = process.env.DATA_QUALITY_URL ?? "http://data-quality:4300";
  await waitFor("data-quality app", async () => (await fetch(appUrl)).ok);
  const page = await (await fetch(appUrl)).text();
  assert(page.includes("Profile dataset"), "data-quality app did not serve its profile page");
  assert(!page.includes(apiKey), "the coordinator key reached the browser");
  await waitFor("registered data-quality agent", async () => {
    const { agents } = await api<{ agents: Array<{ id: string }> }>("/api/agents");
    return agents.some(({ id }) => id === "data-quality-agent");
  });

  function post(path: string, input: object) {
    return fetch(new URL(path, appUrl), {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(input),
    });
  }

  async function readProfile(workflowId: string): Promise<unknown> {
    let report: unknown;
    await waitFor(workflowId, async () => {
      const response = await fetch(new URL(`/api/profiles/${workflowId}`, appUrl));
      if (!response.ok) return false;
      const run = (await response.json()) as RunDto;
      if (run.status !== "completed") return false;
      report = run.result;
      return true;
    });
    return report;
  }

  const direct = await post("/api/profiles", { datasetId: "orders" });
  assert(
    direct.status === 202,
    `profile button returned HTTP ${direct.status}: ${await direct.clone().text()}`,
  );
  const { workflowId } = (await direct.json()) as { workflowId: string };
  const directReport = await readProfile(workflowId);
  deepStrictEqual(directReport, {
    datasetId: "orders",
    rowCount: 6,
    duplicateRows: 1,
    columns: [
      { name: "orderId", type: "string", missing: 0 },
      { name: "region", type: "string", missing: 2 },
      { name: "total", type: "numeric", missing: 1 },
    ],
  });

  const chat = await post("/api/chat", {
    datasetId: "orders",
    question: "What’s wrong with this dataset?",
  });
  assert(
    chat.ok && chat.headers.get("content-type")?.includes("text/event-stream"),
    `chat returned HTTP ${chat.status}`,
  );
  const chatRunId = chat.headers.get("x-profile-run-id");
  assert(chatRunId && chatRunId !== workflowId, "chat did not start a distinct profile run");
  const reply = await chat.text();
  assert(reply.includes('data: {"delta":'), "chat did not stream text deltas");
  assert(
    reply.includes("event: finish") && reply.includes("Profile queued."),
    `chat did not finish: ${reply}`,
  );
  deepStrictEqual(await readProfile(chatRunId), directReport);
  console.log("  data-quality app: profile button and streamed chat returned the same report");
}

async function api<T>(path: string, init: RequestInit = {}): Promise<T> {
  const response = await rawApi(path, init);
  if (!response.ok)
    throw new Error(`${init.method ?? "GET"} ${path}: ${response.status} ${await response.text()}`);
  return (await response.json()) as T;
}

async function rawApi(path: string, init: RequestInit = {}): Promise<Response> {
  return fetch(`${baseUrl}${path}`, {
    ...init,
    headers: {
      authorization: `Bearer ${apiKey}`,
      "content-type": "application/json",
      ...init.headers,
    },
  });
}

async function waitFor(label: string, check: () => Promise<boolean>): Promise<void> {
  const deadline = Date.now() + 60_000;
  let lastError: unknown;
  while (Date.now() < deadline) {
    try {
      if (await check()) return;
    } catch (error) {
      lastError = error;
    }
    await Bun.sleep(200);
  }
  throw new Error(`Timed out waiting for ${label}${lastError ? `: ${String(lastError)}` : ""}`);
}

function percentile(values: readonly number[], quantile: number): number {
  if (values.length === 0) return 0;
  return values[Math.min(values.length - 1, Math.floor(values.length * quantile))]!;
}

function assert(condition: unknown, message: string): asserts condition {
  if (!condition) throw new Error(message);
}

function required(name: string): string {
  const value = process.env[name];
  if (!value) throw new Error(`${name} is required`);
  return value;
}
