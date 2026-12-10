// ---------------------------------------------------------------------------
// ZoryaClient transport retries: a transient 5xx is resent for requests that
// are safe to apply twice, a 429 always, `Retry-After` is honored, and a
// request that is not retry-safe gets the error back after one try.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { FakeWallClock, InMemoryWorkflowStorage } from "@promin/workflow";
import { createWorkflowStorageHandler } from "@promin/workflow-remote";
import { ZoryaClient } from "../zorya-client.ts";

/** A server that answers the first `failures` requests with `answer`, then serves storage. */
function flakyServer(params: { failures: number; answer: () => Response }) {
  const storage = new InMemoryWorkflowStorage();
  const handler = createWorkflowStorageHandler(storage);
  const seen = { requests: 0 };
  const fetch = async (req: Request): Promise<Response> => {
    seen.requests++;
    if (seen.requests <= params.failures) return params.answer();
    return handler(req);
  };
  return { storage, fetch, seen };
}

/** Settle `p` while firing the client's backoff timers. */
async function drive<T>(clock: FakeWallClock, p: Promise<T>): Promise<T> {
  let done = false;
  const settled = p.finally(() => {
    done = true;
  });
  // The caller observes the outcome; keep a rejection from counting as unhandled meanwhile.
  settled.catch(() => {});
  for (let i = 0; i < 1_000 && !done; i++) {
    await new Promise((r) => setTimeout(r, 0));
    if (!done && clock.pendingCount() > 0) clock.advance(100);
  }
  return settled;
}

describe("ZoryaClient transport retries", () => {
  it("resends a retry-safe storage call through a burst of 500/502/504", async () => {
    const answers = [500, 502, 504];
    const server = flakyServer({
      failures: answers.length,
      answer: () => new Response("blip", { status: answers.shift() ?? 500 }),
    });
    const clock = FakeWallClock.create(0);
    const client = new ZoryaClient({ url: "http://zorya.test", clock, fetch: server.fetch });

    expect(await drive(clock, client.storage.loadWorkflowStatus("nope"))).toBeNull();
    expect(server.seen.requests).toBe(4);
  });

  it("does not resend a call that is not safe to apply twice", async () => {
    const server = flakyServer({
      failures: 1,
      answer: () => new Response("blip", { status: 500 }),
    });
    const clock = FakeWallClock.create(0);
    const client = new ZoryaClient({ url: "http://zorya.test", clock, fetch: server.fetch });

    await expect(
      drive(clock, client.storage.purgeCompleted({ olderThanMs: 0, limit: 1 })),
    ).rejects.toThrow();
    expect(server.seen.requests).toBe(1);
  });

  it("always resends a 429, waiting out its Retry-After", async () => {
    const server = flakyServer({
      failures: 1,
      answer: () => new Response("slow down", { status: 429, headers: { "retry-after": "2" } }),
    });
    const clock = FakeWallClock.create(0);
    const client = new ZoryaClient({ url: "http://zorya.test", clock, fetch: server.fetch });

    const started = clock.currentTimeMs();
    await drive(clock, client.storage.purgeCompleted({ olderThanMs: 0, limit: 1 }));
    expect(server.seen.requests).toBe(2);
    expect(clock.currentTimeMs() - started).toBeGreaterThanOrEqual(2_000);
  });

  it("gives up with the last answer when the budget runs out", async () => {
    const server = flakyServer({
      failures: 1_000,
      answer: () => new Response("down", { status: 503 }),
    });
    const clock = FakeWallClock.create(0);
    const client = new ZoryaClient({
      url: "http://zorya.test",
      clock,
      fetch: server.fetch,
      retry: { maxElapsedMs: 1_000 },
    });

    await expect(drive(clock, client.storage.loadWorkflowStatus("x"))).rejects.toThrow();
    expect(server.seen.requests).toBeGreaterThan(1);
  });
});

describe("ZoryaClient request timeouts", () => {
  it("aborts a hung attempt and resends a retry-safe call", async () => {
    const storage = new InMemoryWorkflowStorage();
    const handler = createWorkflowStorageHandler(storage);
    let requests = 0;
    const fetch = async (req: Request): Promise<Response> => {
      requests++;
      // The first attempt never answers.
      if (requests === 1) return new Promise<Response>(() => {});
      return handler(req);
    };
    const clock = FakeWallClock.create(0);
    const client = new ZoryaClient({
      url: "http://zorya.test",
      clock,
      fetch,
      requestTimeoutMs: 1_000,
    });

    expect(await drive(clock, client.storage.loadWorkflowStatus("nope"))).toBeNull();
    expect(requests).toBe(2);
  });

  it("reports a timed-out call that is not safe to resend", async () => {
    let requests = 0;
    const fetch = async (): Promise<Response> => {
      requests++;
      return new Promise<Response>(() => {});
    };
    const clock = FakeWallClock.create(0);
    const client = new ZoryaClient({
      url: "http://zorya.test",
      clock,
      fetch,
      requestTimeoutMs: 1_000,
    });

    await expect(
      drive(clock, client.storage.purgeCompleted({ olderThanMs: 0, limit: 1 })),
    ).rejects.toThrow(/timed out after 1000 ms/);
    expect(requests).toBe(1);
  });
});
