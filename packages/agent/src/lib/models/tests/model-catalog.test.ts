import { beforeEach, describe, expect, it } from "bun:test";
import { FakeWallClock, InMemoryBlobStore } from "@promin/workflow";
import { z } from "zod";
import { AgentFiles } from "../../files/agent-files.ts";
import { InMemoryAgentFileStore } from "../../files/in-memory-agent-file-store.ts";
import { InMemoryAgentJobStore } from "../../jobs/in-memory-agent-job-store.ts";
import { AgentJobs } from "../../jobs/jobs-ability.ts";
import { JobFailedError, JobLostError, type AgentJobContext } from "../../jobs/types.ts";
import type { ToolExecuteContext } from "../../tool.ts";
import { catalogModel, createModelCatalog, type CatalogModel } from "../model-catalog.ts";

const thread = { namespaceId: "n", threadId: "t" };
let calls = 0;
const ctx = (): ToolExecuteContext => ({
  scope: thread,
  turnId: "turn",
  toolCallId: `c${++calls}`,
});
let store: InMemoryAgentJobStore;
let files: AgentFiles;
let sent: string[];
let clock: FakeWallClock;

const video = (extra: Partial<CatalogModel> = {}) =>
  catalogModel<{ prompt: string; image?: string; seconds: number }, unknown>({
    name: "clip-maker",
    does: "Makes a short video from a text and an image.",
    limits: "10 seconds",
    input: z.object({ prompt: z.string(), image: z.string().optional(), seconds: z.number() }),
    maxCostUsd: ({ seconds }) => seconds * 0.5,
    start: async ({ prompt, image }, { readFile, idempotencyKey }) => {
      if (image) await readFile(image);
      sent.push(prompt);
      return { ticket: idempotencyKey };
    },
    check: async () => ({ files: [{ name: "clip.mp4", content: [Buffer.from("v")] }], costUsd: 1 }),
    ...extra,
  });

function setup(params: { models?: CatalogModel[]; budget?: number } = {}) {
  const { budget, models = [video()] } = params;
  const jobs = new AgentJobs({
    store,
    waitMs: 0,
    ...(budget !== undefined && { threadBudgetUsd: budget }),
  });
  const { ability, handler } = createModelCatalog({ models, jobs, files, askAboveUsd: 3, clock });
  const [find, run] = ability.tools!;
  const start = (input: Record<string, unknown>, model = "clip-maker") =>
    run!.execute({ model, title: "Clip", input }, ctx());
  /** What a worker does, with the state in the store. */
  const work = async (options: { signal?: AbortSignal; failSave?: number } = {}) => {
    const job = (await store.claim({ namespaceId: "n", kinds: ["model"], leaseMs: 0 }))!;
    let saves = 0;
    const context: AgentJobContext = {
      job,
      signal: options.signal ?? new AbortController().signal,
      saveState: async (state) => {
        if (++saves === options.failSave) throw new JobLostError(job.id);
        await store.saveState({ id: job.id, epoch: job.epoch, state });
      },
    };
    return handler.run(context);
  };
  return { find: find!, run: run!, start, work };
}

beforeEach(() => {
  clock = FakeWallClock.create(0);
  store = new InMemoryAgentJobStore();
  files = new AgentFiles({ store: new InMemoryAgentFileStore(), blobs: new InMemoryBlobStore() });
  sent = [];
});

describe("model catalog", () => {
  it("finds models by what they do, with their input", async () => {
    const speech = video({ name: "voice", does: "Speaks a text aloud." });
    const { find } = setup({ models: [video(), speech] });
    const found = await find.execute({ query: "make a video" }, ctx());
    expect(found).toContain("## clip-maker");
    expect(found).toContain('"seconds":{"type":"number"}');
    expect(found).not.toContain("voice");
    expect(await find.execute({}, ctx())).toContain("- voice: Speaks");
    expect(await find.execute({ query: "xyz" }, ctx())).toContain("Nothing matches");
  });

  it("runs one and saves what it made in the conversation", async () => {
    const { start, work } = setup();
    expect(await start({ prompt: "cat", seconds: 4 })).toContain("Started job");
    expect(await store.cost({ thread })).toBe(2);
    const { result, costUsd } = await work();
    expect(costUsd).toBe(1);
    const [file] = await files.list({ thread });
    expect(file!.name).toEndWith("-clip.mp4");
    expect(result).toBe(`Saved ${file!.name} (1 bytes).`);
  });

  it("refuses wrong input, unknown models and too much spending", async () => {
    const { start } = setup({ budget: 5 });
    expect(await start({ prompt: "cat" })).toContain("Not started");
    expect(await start({}, "none")).toContain("There is no model none");
    await start({ prompt: "cat", seconds: 8 });
    expect(await start({ prompt: "cat", seconds: 8 })).toContain("set aside $4.00 of its $5.00");
    expect(await store.list({ thread })).toHaveLength(1);
  });

  it("asks before an expensive run", async () => {
    const { run } = setup();
    const ask = run.requireApproval as (input: unknown) => boolean;
    const input = (seconds: number) => ({
      model: "clip-maker",
      title: "t",
      input: { prompt: "", seconds },
    });
    expect(ask(input(6))).toBe(false);
    expect(ask(input(7))).toBe(true);
  });

  it("continues with the ticket after a crash, without sending again", async () => {
    const stop = new AbortController();
    const model = video({
      check: async () => {
        if (stop.signal.aborted) return { text: "ready" };
        stop.abort(new Error("the worker stops"));
        return null;
      },
    });
    const { start, work } = setup({ models: [model] });
    await start({ prompt: "cat", seconds: 1 });
    await expect(work({ signal: stop.signal })).rejects.toThrow("the worker stops");
    expect(await work()).toEqual({ result: "ready", costUsd: 0.5 });
    expect(sent).toEqual(["cat"]);
  });

  /** Lets the time of the catalog pass until the work ends. */
  const finish = async <T>(work: Promise<T>): Promise<T> => {
    let open = true;
    const done = work.finally(() => (open = false));
    done.catch(() => {});
    for (let i = 0; i < 20_000 && open; i++) {
      await new Promise((resolve) => setTimeout(resolve, 0));
      clock.advance(60_000);
    }
    return done;
  };

  it("asks again when the provider does not answer for a while", async () => {
    let checks = 0;
    const model = video({
      check: async () => {
        checks++;
        if (checks % 4 !== 0) throw new Error("HTTP 502");
        return checks < 20 ? null : { text: "ready" };
      },
    });
    const { start, work } = setup({ models: [model] });
    await start({ prompt: "cat", seconds: 1 });
    expect(await finish(work())).toMatchObject({ result: "ready" });
  });

  it("leaves it to another attempt when the provider stays away", async () => {
    const model = video({ check: () => Promise.reject(new Error("HTTP 502")) });
    const { start, work } = setup({ models: [model] });
    await start({ prompt: "cat", seconds: 1 });
    await expect(finish(work())).rejects.toThrow("HTTP 502");
  });

  it("gives up a run that never ends, also over several workers", async () => {
    const cancelled: unknown[] = [];
    const model = video({
      check: async () => null,
      cancel: async (ticket) => void cancelled.push(ticket),
    });
    const { start, work } = setup({ models: [model] });
    await start({ prompt: "cat", seconds: 2 });
    const stop = new AbortController();
    const first = work({ signal: stop.signal });
    first.catch(() => {});
    for (let i = 0; i < 100 && clock.pendingCount() === 0; i++) await Bun.sleep(0);
    stop.abort(new Error("the worker stops"));
    await expect(first).rejects.toThrow("the worker stops");
    clock.advance(3 * 60 * 60_000);
    const failure = await work().catch((error: unknown) => error);
    expect(failure).toBeInstanceOf(JobFailedError);
    expect(String(failure)).toContain("not finished after 120 minutes");
    expect(failure).toMatchObject({ costUsd: 1 });
    expect(cancelled).toHaveLength(1);
  });

  it("does not send again when nobody knows whether it was sent", async () => {
    const { start, work } = setup();
    await start({ prompt: "cat", seconds: 2 });
    // Sent, and the worker died before it could note the ticket.
    await expect(work({ failSave: 2 })).rejects.toThrow(JobLostError);
    const failure = await work().catch((error: unknown) => error);
    expect(failure).toBeInstanceOf(JobFailedError);
    expect(failure).toMatchObject({ costUsd: 1 });
    expect(sent).toEqual(["cat"]);
  });

  it("sends again when the entry says that it does no harm", async () => {
    const { start, work } = setup({ models: [video({ repeatable: true })] });
    await start({ prompt: "cat", seconds: 2 });
    await expect(work({ failSave: 2 })).rejects.toThrow(JobLostError);
    expect((await work()).costUsd).toBe(1);
    expect(sent).toEqual(["cat", "cat"]);
  });

  it("counts a failed request as paid, unless it was surely refused", async () => {
    const refusing = (error: Error) => video({ start: () => Promise.reject(error) });
    const unknown = setup({ models: [refusing(new Error("timeout"))] });
    await unknown.start({ prompt: "cat", seconds: 2 });
    expect(await unknown.work().catch((e: unknown) => e)).toMatchObject({ costUsd: 1 });
    store = new InMemoryAgentJobStore();
    const { start, work } = setup();
    await start({ prompt: "cat", seconds: 2, image: "none.png" });
    expect(await work().catch((e: unknown) => e)).toMatchObject({
      name: "JobFailedError",
      costUsd: 0,
    });
    expect(sent).toEqual([]);
  });

  it("cancels at the provider when the user cancels", async () => {
    const cancelled: unknown[] = [];
    const model = video({
      check: async () => null,
      cancel: async (ticket) => void cancelled.push(ticket),
    });
    const { start, work } = setup({ models: [model] });
    await start({ prompt: "cat", seconds: 2 });
    const stop = new AbortController();
    const working = work({ signal: stop.signal });
    working.catch(() => {});
    for (let i = 0; i < 100 && clock.pendingCount() === 0; i++) await Bun.sleep(0);
    const [job] = await store.list({ thread });
    await store.cancel({ id: job!.id });
    stop.abort(new Error("cancelled"));
    await expect(working).rejects.toThrow("cancelled");
    expect(cancelled).toEqual([job!.id]);
  });
});
