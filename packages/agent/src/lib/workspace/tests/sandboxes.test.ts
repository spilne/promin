import { afterAll, beforeAll, beforeEach, describe, expect, it, setDefaultTimeout } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { InMemoryBlobStore } from "@promin/workflow";
import { agent } from "../../agent/agent-builder.ts";
import { AgentFiles } from "../../files/agent-files.ts";
import { createFilesAbility } from "../../files/files-ability.ts";
import { InMemoryAgentFileStore } from "../../files/in-memory-agent-file-store.ts";
import { AgentJobWorker } from "../../jobs/agent-job-worker.ts";
import { createCommandJobs } from "../../jobs/command-jobs.ts";
import { InMemoryAgentJobStore } from "../../jobs/in-memory-agent-job-store.ts";
import { AgentJobs } from "../../jobs/jobs-ability.ts";
import type { AgentJob, AgentJobContext } from "../../jobs/types.ts";
import { scriptedLLM } from "../../testing/scripted-llm.ts";
import type { AgentTool, ToolExecuteContext } from "../../tool.ts";
import { InMemoryWorkspaceStore } from "../in-memory-workspace-store.ts";
import { Sandboxes } from "../sandboxes.ts";
import { LocalSandboxHost } from "./local-sandbox-host.ts";

setDefaultTimeout(60_000);

let image: string;
let host: LocalSandboxHost;
let files: AgentFiles;
let store: InMemoryWorkspaceStore;
let sandboxes: Sandboxes;

beforeAll(async () => {
  image = await mkdtemp(join(tmpdir(), "promin-image-"));
});
afterAll(() => rm(image, { recursive: true, force: true }));

beforeEach(() => {
  host = new LocalSandboxHost();
  store = new InMemoryWorkspaceStore();
  const blobs = new InMemoryBlobStore();
  files = new AgentFiles({ store: new InMemoryAgentFileStore(), blobs });
  // The sandbox is a folder of this machine, so its repository is where it starts.
  sandboxes = new Sandboxes({
    specs: ["data", "media"].map((name) => ({ name, description: `For ${name}.`, image })),
    host,
    store,
    blobs,
    files,
    directory: ".",
  });
});

const thread = { namespaceId: "n", threadId: "t" };
let calls = 0;
function ctx(extra: Partial<ToolExecuteContext> = {}): ToolExecuteContext {
  return { scope: thread, turnId: "turn", toolCallId: `c${++calls}`, ...extra };
}
function run(params: {
  tools: ReadonlyArray<AgentTool<any, any>> | undefined;
  name: string;
  input: unknown;
  ctx?: ToolExecuteContext;
}) {
  const found = params.tools!.find(({ name }) => name === params.name)!;
  return found.execute(found.parameters.parse(params.input), params.ctx ?? ctx());
}
const shell = (params: { workspace: string; command: string; ctx?: ToolExecuteContext }) => {
  const { ctx: context, ...input } = params;
  const call = { tools: sandboxes.tools, name: "shell", input };
  return run({ ...call, ...(context && { ctx: context }) });
};
const fence = (epoch: number, signal = new AbortController().signal) => ({ epoch, signal });
const settle = (turnFence?: ReturnType<typeof fence>) =>
  sandboxes.hooks!.settled!({ scope: thread, fence: turnFence, workflowId: "turn" });

describe("Sandboxes", () => {
  it("keeps the work of an agent between turns, and no sandbox", async () => {
    const call = (id: string, command: string) => ({
      content: null,
      finishReason: "tool_calls" as const,
      toolCalls: [{ id, name: "shell", input: { workspace: "data", command } }],
    });
    // A provider that numbers its calls anew in each turn.
    const llm = scriptedLLM([
      call("c0", "echo 42 > answer.txt"),
      "saved",
      call("c0", "cat answer.txt"),
      "done",
    ]);
    const built = agent("general")
      .model(llm)
      .abilities(createFilesAbility({ files }), sandboxes)
      .build({ namespaceId: "n" });
    const conversation = await built.thread("t");
    await conversation.send("one");
    expect(host.created).toHaveLength(1);
    expect(host.sandboxes.size).toBe(0);
    await conversation.send("two");
    expect(JSON.stringify(llm.calls.at(-1)!.messages)).toContain("exit code: 0\\n42");
    expect(host.sandboxes.size).toBe(0);
    expect(String(llm.calls[0]!.messages[0]!.content)).toContain("- media: For media.");
  });

  it("starts only what is used, apart for every thread", async () => {
    await shell({ workspace: "data", command: "echo a > a.txt" });
    const elsewhere = ctx({ scope: { ...thread, threadId: "t2" } });
    const other = await shell({ workspace: "data", command: "ls", ctx: elsewhere });
    expect(other).not.toContain("a.txt");
    expect(host.created).toEqual(["n/t:data", "n/t2:data"]);
    await settle();
    expect([...host.sandboxes.keys()]).toEqual(["n/t2:data"]);
  });

  it("does not touch the sandboxes of the worker that took over", async () => {
    const lost = new AbortController();
    const first = fence(1, lost.signal);
    await shell({ workspace: "data", command: "true", ctx: ctx({ turnFence: first }) });
    lost.abort();
    await settle(first);
    expect(host.sandboxes.size).toBe(1);
    // Now in the same process, with a newer lease.
    const second = ctx({ turnFence: fence(2) });
    await shell({ workspace: "data", command: "true", ctx: second });
    await settle(fence(1));
    expect(host.sandboxes.size).toBe(1);
    const late = shell({ workspace: "data", command: "true", ctx: ctx({ turnFence: first }) });
    await expect(late).rejects.toThrow("owned by another worker");
    await settle(fence(2));
    expect(host.sandboxes.size).toBe(0);
  });

  it("moves files between the conversation and the workspaces", async () => {
    await files.save({ thread, name: "in.csv", content: [Buffer.from("1,2\n")] });
    const input = { workspace: "data", name: "in.csv" };
    await run({ tools: sandboxes.tools, name: "fetch_file", input });
    await shell({ workspace: "data", command: "tr , ';' < in.csv > out.csv" });
    const saved = { workspace: "data", path: "out.csv" };
    await run({ tools: sandboxes.tools, name: "save_file", input: saved });
    const taken = { workspace: "media", name: "out.csv" };
    await run({ tools: sandboxes.tools, name: "fetch_file", input: taken });
    expect(await shell({ workspace: "media", command: "cat out.csv" })).toContain("1;2");
  });
});

describe("command jobs", () => {
  const input = {
    workspace: "data",
    title: "Render",
    command: "cat a.txt > out.txt; echo b >> out.txt; echo c > a.txt",
    outputs: ["out.txt", "none.txt"],
  };
  function setup() {
    const jobStore = new InMemoryAgentJobStore();
    const jobs = new AgentJobs({ store: jobStore, waitMs: 0 });
    const made = createCommandJobs({ sandboxes, jobs, workspaces: ["data", "media"] });
    const start = (context = ctx(), extra: Partial<typeof input> = {}) => {
      const call = { ...input, ...extra };
      const { tools } = made.ability;
      return run({ tools, name: "run_in_background", input: call, ctx: context });
    };
    const context = (job: AgentJob, signal = new AbortController().signal): AgentJobContext => ({
      job,
      signal,
      saveState: async () => {},
    });
    const claim = async () =>
      (await jobStore.claim({ namespaceId: "n", kinds: ["command"], leaseMs: 0 }))!;
    return { ...made, jobStore, start, context, claim };
  }

  it("run on a copy of the workspace and save their outputs", async () => {
    const { handler, jobStore, start } = setup();
    await shell({ workspace: "data", command: "echo a > a.txt" });
    const call = ctx();
    expect(await start(call)).toContain("Started job job-");
    await shell({ workspace: "data", command: "echo changed > a.txt" });
    expect(await start(call)).toContain("Started job job-");
    expect(await jobStore.list({ thread })).toHaveLength(1);
    const reported: AgentJob[] = [];
    const worker = new AgentJobWorker({
      store: jobStore,
      namespaceId: "n",
      handlers: [handler],
      pollMs: 20,
      report: async (job) => void reported.push(job),
    });
    worker.start();
    for (let i = 0; i < 500 && reported.length === 0; i++) await Bun.sleep(20);
    await worker.stop();
    expect(reported[0]!.status).toBe("done");
    expect(reported[0]!.result).toContain("Saved out.txt as out.txt (4 bytes).");
    expect(reported[0]!.result).toContain("Not saved: there is no file none.txt.");
    const file = (await files.get({ thread, name: "out.txt" }))!;
    const bytes = await Array.fromAsync(files.read({ namespaceId: "n", file }));
    expect(Buffer.concat(bytes).toString()).toBe("a\nb\n");
    // Neither its sandbox nor its changes to the copy are left.
    expect([...host.sandboxes.keys()]).toEqual(["n/t:data"]);
    expect(await shell({ workspace: "data", command: "cat a.txt" })).toContain("changed");
  });

  it("start with what the calls before them wrote", async () => {
    const { start, claim } = setup();
    await shell({ workspace: "data", command: "true" });
    host.before = () => Bun.sleep(20);
    const file = { workspace: "data", path: "a.txt", content: "new" };
    await Promise.all([run({ tools: sandboxes.tools, name: "write_file", input: file }), start()]);
    host.before = () => {};
    const { snapshot } = (await claim()).input as { snapshot: { checkpoint: string | null } };
    expect(snapshot.checkpoint).not.toBeNull();
  });

  it("keep outputs with the same name apart", async () => {
    const { handler, start, context, claim } = setup();
    const command = "mkdir en de; echo en > en/a.srt; echo de > de/a.srt; echo b > b.txt";
    await start(ctx(), { command, outputs: ["en/a.srt", "./de/a.srt", "b.txt", "./b.txt"] });
    const { result } = await handler.run(context(await claim()));
    expect(result).toContain("Saved en/a.srt as en-a.srt");
    const names = (await files.list({ thread })).map(({ name }) => name);
    expect(names.toSorted()).toEqual(["b.txt", "de-a.srt", "en-a.srt"]);
  });

  it("start over from the copy when their worker died", async () => {
    const { handler, start, context, claim } = setup();
    await shell({ workspace: "data", command: "echo a > a.txt" });
    await start();
    // The first worker dies after the command, before the outputs are saved.
    const first = await claim();
    host.after = ({ script }) => {
      if (script.includes("exit code")) throw new Error("the worker died");
    };
    await expect(handler.run(context(first))).rejects.toThrow("the worker died");
    host.after = () => {};
    const { result } = await handler.run(context(await claim()));
    expect(result).toContain("Saved out.txt as out.txt (4 bytes).");
    expect([...host.sandboxes.keys()]).toEqual(["n/t:data"]);
  });

  it("fail when the command fails, and end when they are cancelled", async () => {
    const { handler, start, context, claim } = setup();
    await start(ctx(), { command: "echo broken; exit 3", outputs: [] });
    await expect(handler.run(context(await claim()))).rejects.toThrow("exit code: 3\nbroken");
    const cancel = new AbortController();
    cancel.abort(new Error("cancelled"));
    await start(ctx());
    const second = await claim();
    await expect(handler.run(context(second, cancel.signal))).rejects.toThrow();
    expect(host.sandboxes.size).toBe(0);
  });
});
