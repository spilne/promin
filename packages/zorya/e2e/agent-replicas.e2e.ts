// ---------------------------------------------------------------------------
// Local agents on several Zorya replicas: real `bun` processes on real
// ports, one real Postgres (testcontainers) and one directory they share,
// with requests sent to whichever replica the test picks — as a round-robin
// load balancer without sticky routing would.
//
//   - turns of one thread alternate between replicas and see one history
//   - a second turn on a busy thread is refused by the other replica
//   - a turn running on one replica is cancelled through the other
//   - a tool approval requested on one replica is decided through the
//     other, which runs the tool: its file lands in the shared directory
//     and is read back through the first
//   - a replica killed with SIGKILL mid-turn: the survivor finishes the
//     turn under the same run, the question is in the thread once
//   - a file dropped into the shared fragments folder is registered once,
//     by the replica that leads the scan
//
// These are about processes and wall-clock leases, so they use real time,
// with short leases passed through the environment. Not part of
// `bun run test`: run it with `bun run test:e2e` (the zorya `e2e` target).
// ---------------------------------------------------------------------------

import { afterEach, expect, it } from "bun:test";
import { mkdtemp, readFile, rename, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { postgresDescribe } from "@promin/postgres/testing";
import { migrate } from "@promin/postgres";
import { Proc, freePort, waitUntil } from "./process-harness.ts";

const TEST_TIMEOUT_MS = 120_000;

/** Short leases, so a dead replica's thread and run are taken over within seconds. */
const HOST_ENV = {
  LEASE_TTL_MS: "3000",
  LOCK_MS: "3000",
  LOCK_BEAT_MS: "500",
  RECOVERY_MS: "500",
  GRACE_MS: "1000",
  SCAN_MS: "300",
  CANCEL_WATCH_MS: "200",
  SCHEDULE_MS: "200",
};

const scope = { namespaceId: "acme", resourceId: "alice" };
const query = `namespaceId=${scope.namespaceId}&resourceId=${scope.resourceId}`;

interface StoredMessage {
  readonly role: string;
  readonly content: string | null;
}

const procs: Proc[] = [];
const dirs: string[] = [];
afterEach(async () => {
  await Promise.all(procs.splice(0).map((p) => p.stop()));
  for (const dir of dirs.splice(0)) await rm(dir, { recursive: true, force: true });
}, 30_000);

function post(url: string, body: unknown, headers: Record<string, string> = {}) {
  return fetch(url, {
    method: "POST",
    headers: { "content-type": "application/json", ...headers },
    body: JSON.stringify(body),
  });
}

/** Read until `needle`, cancel that connection, and return its last SSE id. */
async function readAndDetach(response: Response, needle: string) {
  const reader = response.body!.getReader();
  const decoder = new TextDecoder();
  let text = "";
  while (!text.includes(needle)) {
    const { value, done } = await reader.read();
    if (done) throw new Error(`stream ended before ${JSON.stringify(needle)}: ${text}`);
    text += decoder.decode(value, { stream: true });
  }
  await reader.cancel();
  const ids = [...text.matchAll(/^id: (.+)$/gm)].map((match) => match[1]!);
  const lastEventId = ids.at(-1);
  if (!lastEventId) throw new Error(`stream had no event id: ${text}`);
  return { text, lastEventId };
}

/** Retry the brief 404 window while a run/frame becomes visible cross-process. */
async function reattach(url: string, lastEventId: string): Promise<Response> {
  let attached: Response | undefined;
  await waitUntil({
    what: "the durable turn stream to become visible",
    check: async () => {
      const response = await fetch(url, {
        headers: { "last-event-id": lastEventId },
      });
      if (response.status === 404) {
        await response.body?.cancel();
        return false;
      }
      attached = response;
      return true;
    },
  });
  return attached!;
}

postgresDescribe("local agents across replicas", { migrate }, (pg) => {
  async function startReplicas(ids: string[]): Promise<{
    replicas: Array<{ id: string; proc: Proc; url: string }>;
    sharedDir: string;
  }> {
    const sharedDir = await mkdtemp(path.join(tmpdir(), "zorya-replicas-"));
    dirs.push(sharedDir);
    const replicas = await Promise.all(
      ids.map(async (id) => {
        const port = await freePort();
        const proc = new Proc({
          script: "agent-host.ts",
          env: {
            ...HOST_ENV,
            DATABASE_URL: pg.url,
            PORT: String(port),
            INSTANCE_ID: id,
            SHARED_DIR: sharedDir,
          },
        });
        procs.push(proc);
        await proc.waitForLine(/^READY /);
        return { id, proc, url: `http://127.0.0.1:${port}` };
      }),
    );
    return { replicas, sharedDir };
  }

  async function messages(url: string, threadId: string): Promise<StoredMessage[]> {
    const res = await fetch(`${url}/api/agents/worker/threads/${threadId}/messages?${query}`);
    if (res.status === 404) return [];
    expect(res.status).toBe(200);
    return ((await res.json()) as { messages: StoredMessage[] }).messages;
  }

  const transcript = async (url: string, threadId: string) =>
    (await messages(url, threadId)).map((m) => `${m.role}: ${m.content}`);

  it(
    "turns of one thread alternate between replicas and see one history",
    async () => {
      const { replicas } = await startReplicas(["a", "b"]);
      const [a, b] = replicas as [(typeof replicas)[0], (typeof replicas)[0]];
      const thread = `t-${crypto.randomUUID()}`;
      for (const [replica, text] of [
        [a, "one"],
        [b, "two"],
        [a, "three"],
        [b, "four"],
      ] as const) {
        const res = await post(`${replica.url}/api/agents/worker/threads/${thread}`, {
          ...scope,
          task: `echo:${text}`,
        });
        expect(res.status).toBe(200);
        expect(((await res.json()) as { text: string }).text).toBe(`${replica.id} says ${text}`);
      }
      const expected = [
        "user: echo:one",
        "assistant: a says one",
        "user: echo:two",
        "assistant: b says two",
        "user: echo:three",
        "assistant: a says three",
        "user: echo:four",
        "assistant: b says four",
      ];
      // Both replicas read the same thread.
      expect(await transcript(a.url, thread)).toEqual(expected);
      expect(await transcript(b.url, thread)).toEqual(expected);
    },
    TEST_TIMEOUT_MS,
  );

  it(
    "a second turn on a busy thread is refused by the other replica, naming who holds it",
    async () => {
      const { replicas } = await startReplicas(["a", "b"]);
      const [a, b] = replicas as [(typeof replicas)[0], (typeof replicas)[0]];
      const thread = `t-${crypto.randomUUID()}`;
      const first = post(`${a.url}/api/agents/worker/threads/${thread}`, {
        ...scope,
        task: "slow:2500:first",
      });
      await waitUntil({
        what: "the first turn to record its question",
        check: async () => (await messages(b.url, thread)).length === 1,
      });
      const refused = await post(`${b.url}/api/agents/worker/threads/${thread}`, {
        ...scope,
        task: "echo:second",
      });
      expect(refused.status).toBe(409);
      expect(await refused.json()).toMatchObject({
        error: "turn_in_progress",
        currentOwner: "a",
      });
      expect((await first).status).toBe(200);
      // Once the first turn ended, the thread is free on either replica.
      const second = await post(`${b.url}/api/agents/worker/threads/${thread}`, {
        ...scope,
        task: "echo:second",
      });
      expect(second.status).toBe(200);
      expect(await transcript(a.url, thread)).toEqual([
        "user: slow:2500:first",
        "assistant: a says first",
        "user: echo:second",
        "assistant: b says second",
      ]);
    },
    TEST_TIMEOUT_MS,
  );

  it(
    "a dropped stream resumes through the other replica after Last-Event-ID",
    async () => {
      const { replicas } = await startReplicas(["a", "b"]);
      const [a, b] = replicas as [(typeof replicas)[0], (typeof replicas)[0]];
      const thread = `t-${crypto.randomUUID()}`;
      const started = await post(`${a.url}/api/agents/worker/threads/${thread}/stream`, {
        ...scope,
        task: "slow:2500:resumed",
      });
      expect(started.status).toBe(200);
      const turnId = started.headers.get("x-turn-id")!;
      const first = await readAndDetach(started, "event: thread");

      const resumed = await reattach(
        `${b.url}/api/agents/worker/threads/${thread}/stream?${query}&turnId=${encodeURIComponent(turnId)}`,
        first.lastEventId,
      );
      expect(resumed.status).toBe(200);
      const rest = await resumed.text();
      expect(rest).not.toContain(`id: ${first.lastEventId}\n`);
      expect(rest).toContain("event: finish");
      expect(rest).toContain('"text":"a says resumed"');
    },
    TEST_TIMEOUT_MS,
  );

  it(
    "a turn running on one replica is cancelled through the other",
    async () => {
      const { replicas } = await startReplicas(["a", "b"]);
      const [a, b] = replicas as [(typeof replicas)[0], (typeof replicas)[0]];
      const thread = `t-${crypto.randomUUID()}`;
      const stream = await post(`${a.url}/api/agents/worker/threads/${thread}/stream`, {
        ...scope,
        task: "slow:60000:never",
      });
      expect(stream.status).toBe(200);
      const reading = stream.text();
      await waitUntil({
        what: "the turn to record its question",
        check: async () => (await messages(b.url, thread)).length === 1,
      });

      const startedAt = Date.now();
      const cancel = await post(`${b.url}/api/agents/worker/threads/${thread}/cancel`, scope);
      expect(cancel.status).toBe(200);
      expect(await cancel.json()).toMatchObject({
        cancelled: true,
        stopped: true,
      });
      // Replica A's stream ends long before the minute the model would have taken.
      await reading;
      expect(Date.now() - startedAt).toBeLessThan(15_000);

      const next = await post(`${b.url}/api/agents/worker/threads/${thread}`, {
        ...scope,
        task: "echo:after",
      });
      expect(next.status).toBe(200);
      // The cancelled turn produced no answer (at most its "cancelled" marker).
      const after = await transcript(a.url, thread);
      expect(after[0]).toBe("user: slow:60000:never");
      expect(after.slice(-2)).toEqual(["user: echo:after", "assistant: b says after"]);
      expect(after.filter((line) => line.includes("says never"))).toEqual([]);
      expect(after.length).toBeLessThanOrEqual(4);
    },
    TEST_TIMEOUT_MS,
  );

  it(
    "an approval requested on one replica is decided through the other; the file it writes is shared",
    async () => {
      const { replicas, sharedDir } = await startReplicas(["a", "b"]);
      const [a, b] = replicas as [(typeof replicas)[0], (typeof replicas)[0]];
      const thread = `t-${crypto.randomUUID()}`;
      const asked = await post(`${a.url}/api/agents/worker/threads/${thread}`, {
        ...scope,
        task: "write:notes.txt:shared between replicas",
      });
      expect(asked.status).toBe(202);
      const { approvals } = (await asked.json()) as {
        approvals: Array<{ toolCallId: string }>;
      };
      expect(approvals).toHaveLength(1);

      // The approval is visible from the other replica, and decided there.
      const listed = await fetch(`${b.url}/api/agents/worker/threads/${thread}/approvals?${query}`);
      expect(((await listed.json()) as { approvals: unknown[] }).approvals).toHaveLength(1);
      const approved = await post(`${b.url}/api/agents/worker/threads/${thread}/approve`, {
        ...scope,
        toolCallId: approvals[0]!.toolCallId,
        approved: true,
      });
      expect(approved.status).toBe(200);
      expect(await approved.text()).toContain("event: finish");

      // Replica B ran the tool; the file is in the directory both mount.
      expect(await readFile(path.join(sharedDir, "workspace", "notes.txt"), "utf8")).toBe(
        "shared between replicas",
      );
      // And replica A's agent reads it.
      let read: Response | undefined;
      await waitUntil({
        what: "the approval turn lease to be released",
        check: async () => {
          const response = await post(`${a.url}/api/agents/worker/threads/${thread}`, {
            ...scope,
            task: "read:notes.txt",
          });
          if (response.status === 409) {
            await response.body?.cancel();
            return false;
          }
          read = response;
          return true;
        },
      });
      expect(read!.status).toBe(200);
      expect(((await read!.json()) as { text: string }).text).toContain("shared between replicas");
    },
    TEST_TIMEOUT_MS,
  );

  it(
    "a replica killed mid-turn: the survivor finishes the turn, the question is recorded once",
    async () => {
      const { replicas } = await startReplicas(["a", "b"]);
      const [a, b] = replicas as [(typeof replicas)[0], (typeof replicas)[0]];
      const thread = `t-${crypto.randomUUID()}`;
      // The client never hears back from the replica that dies.
      const lost = post(`${a.url}/api/agents/worker/threads/${thread}`, {
        ...scope,
        task: "slow:4000:survived",
      }).catch(() => undefined);
      await waitUntil({
        what: "the turn to record its question",
        check: async () => (await messages(b.url, thread)).length === 1,
      });
      await a.proc.kill9();
      await lost;

      // Nobody retries. The survivor finds the interrupted turn once the dead
      // replica's lease and run lock have run out, and carries it on.
      await waitUntil({
        what: "the surviving replica to finish the interrupted turn",
        check: async () => (await messages(b.url, thread)).length === 2,
        timeoutMs: 60_000,
      });
      expect(await transcript(b.url, thread)).toEqual([
        "user: slow:4000:survived",
        "assistant: b says survived",
      ]);
      await waitUntil({
        what: "the survivor to report the recovered turn",
        check: async () => /RECOVERY b thread-turn-\w+ recovered/.test(b.proc.output),
      });
      expect(b.proc.output).toMatch(/RECOVERY b thread-turn-\w+ recovered/);
      // The thread is free again.
      const next = await post(`${b.url}/api/agents/worker/threads/${thread}`, {
        ...scope,
        task: "echo:next",
      });
      expect(next.status).toBe(200);
    },
    TEST_TIMEOUT_MS,
  );

  it(
    "a stream reattached after its replica is killed resets partial text and finishes",
    async () => {
      const { replicas } = await startReplicas(["a", "b"]);
      const [a, b] = replicas as [(typeof replicas)[0], (typeof replicas)[0]];
      const thread = `t-${crypto.randomUUID()}`;
      const started = await post(`${a.url}/api/agents/worker/threads/${thread}/stream`, {
        ...scope,
        task: "streamkill:4000:survived",
      });
      expect(started.status).toBe(200);
      const turnId = started.headers.get("x-turn-id")!;
      const first = await readAndDetach(started, '"delta":"a partial "');
      await a.proc.kill9();

      const resumed = await reattach(
        `${b.url}/api/agents/worker/threads/${thread}/stream?${query}&turnId=${encodeURIComponent(turnId)}`,
        first.lastEventId,
      );
      expect(resumed.status).toBe(200);
      const rest = await resumed.text();
      expect(rest).toContain("event: reset");
      expect(rest).toContain("event: finish");
      expect(rest).toContain('"text":"b partial b says survived"');
      expect(await transcript(b.url, thread)).toEqual([
        "user: streamkill:4000:survived",
        "assistant: b partial b says survived",
      ]);
    },
    TEST_TIMEOUT_MS,
  );

  it(
    "a non-thread scheduled tick survives its firing replica and later ticks stay on cadence",
    async () => {
      const { replicas } = await startReplicas(["a", "b"]);
      const [a, b] = replicas as [(typeof replicas)[0], (typeof replicas)[0]];
      const scheduleId = `schedule-${crypto.randomUUID()}`;
      const created = await post(`${a.url}/api/schedules`, {
        id: scheduleId,
        intervalMs: 6_000,
        metadata: {
          agentTrigger: true,
          agentId: "worker",
          task: "slow:4000:scheduled",
          namespaceId: scope.namespaceId,
          resourceId: scope.resourceId,
          createdByAgent: "worker",
        },
      });
      expect(created.status).toBe(201);
      const { incarnation } = (await created.json()) as { incarnation: string };

      await waitUntil({
        what: "one replica to start the first scheduled turn",
        check: async () =>
          a.proc.output.includes(`SCHEDULED a [Scheduled trigger ${scheduleId}`) ||
          b.proc.output.includes(`SCHEDULED b [Scheduled trigger ${scheduleId}`),
      });
      const firing = a.proc.output.includes(`SCHEDULED a [Scheduled trigger ${scheduleId}`) ? a : b;
      const survivor = firing === a ? b : a;
      await firing.proc.kill9();

      type Run = {
        workflowId: string;
        status: string;
        createdAt: string;
        metadata?: Record<string, unknown>;
      };
      const runIds = [0, 1].map((tickNumber) => `${scheduleId}.${incarnation}.${tickNumber}`);
      let runs: Run[] = [];
      await waitUntil({
        what: "the survivor to finish the interrupted tick and the following tick",
        timeoutMs: 60_000,
        check: async () => {
          const responses = await Promise.all(
            runIds.map((runId) => fetch(`${survivor.url}/api/runs/${encodeURIComponent(runId)}`)),
          );
          if (responses.some((response) => !response.ok)) return false;
          runs = await Promise.all(
            responses.map(async (response) => (await response.json()) as Run),
          );
          return runs.every((run) => run.status === "completed");
        },
      });

      const [interrupted, next] = runs as [Run, Run];
      expect(interrupted.workflowId).toBe(runIds[0]!);
      expect(survivor.proc.output).toContain(
        `RECOVERY ${survivor.id} ${interrupted.workflowId} recovered`,
      );
      const scheduledAt = next.metadata?.agentScheduleAt;
      expect(typeof scheduledAt).toBe("number");
      expect(Date.parse(next.createdAt) - (scheduledAt as number)).toBeLessThan(3_000);

      type History = {
        history: Array<{ tickNumber: number; workflowId: string; status: string; kind: string }>;
        total: number;
      };
      const historyResponse = await fetch(
        `${survivor.url}/api/schedules/${scheduleId}/history?limit=500`,
      );
      expect(historyResponse.status).toBe(200);
      const history = (await historyResponse.json()) as History;
      const recoveredTicks = history.history.filter((row) => runIds.includes(row.workflowId));
      expect(recoveredTicks).toHaveLength(2);
      expect(recoveredTicks.map((row) => row.workflowId).sort()).toEqual([...runIds].sort());
      expect(recoveredTicks.map((row) => row.tickNumber).sort()).toEqual([0, 1]);
      expect(recoveredTicks.every((row) => row.status === "completed")).toBe(true);
      expect(recoveredTicks.every((row) => row.kind === "agent")).toBe(true);
      expect(history.total).toBeGreaterThanOrEqual(2);
      expect(
        (await fetch(`${survivor.url}/api/schedules/${scheduleId}`, { method: "DELETE" })).status,
      ).toBe(204);
    },
    TEST_TIMEOUT_MS,
  );

  it(
    "a fragment file dropped into the shared folder is registered once, by the scan leader",
    async () => {
      const { replicas, sharedDir } = await startReplicas(["a", "b"]);
      const [a, b] = replicas as [(typeof replicas)[0], (typeof replicas)[0]];
      const id = `tone-${crypto.randomUUID().slice(0, 8)}`;
      // Published the way a deploy should: written aside, then renamed into place.
      const target = path.join(sharedDir, "fragments", `${id}.md`);
      await writeFile(`${target}.tmp`, "## Tone\n\nBe brief.");
      await rename(`${target}.tmp`, target);

      const versions = async (url: string): Promise<unknown[]> => {
        const res = await fetch(`${url}/api/fragments/${id}/versions`);
        if (res.status !== 200) return [];
        return ((await res.json()) as { versions: unknown[] }).versions;
      };
      await waitUntil({
        what: "the fragment to be registered",
        check: async () => (await versions(a.url)).length === 1,
      });
      // Both replicas serve it, and it stays one version however long both keep scanning.
      expect(await versions(b.url)).toHaveLength(1);
      await waitUntil({
        what: "a few more scan intervals to pass",
        check: async () =>
          (await pg.sql`SELECT 1 FROM wf_leader_leases WHERE lease_key LIKE 'zorya/fragment-scan%'`)
            .length === 1,
      });
      expect(await versions(a.url)).toHaveLength(1);
      // One replica did the reconciling.
      const scanned = [a, b].filter((r) => r.proc.output.includes(`SCANNED ${r.id} ${id}`));
      expect(scanned).toHaveLength(1);
    },
    TEST_TIMEOUT_MS,
  );
});
