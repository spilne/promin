import {
  afterAll,
  afterEach,
  beforeAll,
  beforeEach,
  describe,
  expect,
  it,
  setDefaultTimeout,
} from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { InMemoryBlobStore } from "@promin/workflow";
import { Workspace, type WorkspaceConfig } from "../workspace.ts";
import { InMemoryWorkspaceStore } from "../in-memory-workspace-store.ts";
import { AgentFiles } from "../../files/agent-files.ts";
import { InMemoryAgentFileStore } from "../../files/in-memory-agent-file-store.ts";
import { SCRATCH_COMMIT, scratchWorkspaceSetup } from "../scratch.ts";
import { sharedRepositorySetup } from "../shared-repository.ts";
import { createWorkspaceTools } from "../workspace-tools.ts";
import { StaleWorkspaceError, type SandboxCommand } from "../types.ts";
import { workspaceStoreTestSuite } from "../workspace-store-test-suite.ts";
import { LocalSandboxHost } from "./local-sandbox-host.ts";

// Every step starts git processes, which takes long on a busy machine.
setDefaultTimeout(60_000);

workspaceStoreTestSuite(() => new InMemoryWorkspaceStore());

let image: string;
let baseCommit: string;
let host: LocalSandboxHost;
let store: InMemoryWorkspaceStore;
let blobs: InMemoryBlobStore;
let events: string[];

beforeAll(async () => {
  image = await mkdtemp(join(tmpdir(), "promin-image-"));
  const setup = `printf 'one\\ntwo\\n' > a.txt; echo ignored > .gitignore
    export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_SYSTEM=/dev/null
    git init -q . && git add -A && git -c user.name=t -c user.email=t@example.invalid commit -qm base && git rev-parse HEAD`;
  const child = Bun.spawnSync(["sh", "-c", setup], { cwd: image });
  baseCommit = child.stdout.toString().trim();
  expect(baseCommit).toMatch(/^[0-9a-f]{40}$/);
});
afterAll(() => rm(image, { recursive: true, force: true }));

beforeEach(async () => {
  host = new LocalSandboxHost();
  store = new InMemoryWorkspaceStore();
  blobs = new InMemoryBlobStore();
  events = [];
  await store.create({ id: "w", image, baseCommit });
});
afterEach(() => host.lose("w"));

function workspace(config: { epoch: number } & Partial<WorkspaceConfig>): Workspace {
  return new Workspace({
    id: "w",
    store,
    host,
    blobs,
    directory: ".",
    onEvent: (event) => events.push(event.type),
    ...config,
  });
}

const write = (params: { callId: string; path?: string; content?: string }) => ({
  path: "b.txt",
  content: "new\n",
  ...params,
});
/** The script that writes a file, as opposed to those that restore or save. */
const isWrite = (command: SandboxCommand) => command.script.includes("Wrote $1.");

describe("Workspace", () => {
  it("edits files and gives the change as a patch", async () => {
    const ws = workspace({ epoch: 1 });
    await ws.open();
    expect(await ws.readFile({ path: "a.txt" })).toBe("one\ntwo\n");
    expect(await ws.readFile({ path: "none" })).toBeNull();
    await ws.writeFile(write({ callId: "c1", path: "dir/b.txt" }));
    await ws.editFile({ callId: "c2", path: "a.txt", oldText: "two", newText: "$& three" });
    const again = { callId: "c3", path: "a.txt", oldText: "o", newText: "x" };
    expect(await ws.editFile({ ...again, oldText: "missing" })).toContain("occurs 0 times");
    const patch = new TextDecoder().decode(await ws.patch());
    expect(patch).toContain("+$& three");
    expect(patch).toContain("dir/b.txt");
    expect(patch).not.toContain("promin-ready");
  });

  it("brings the work back after both the worker and the sandbox are lost", async () => {
    const first = workspace({ epoch: 1 });
    await first.open();
    await first.writeFile(write({ callId: "c1" }));
    await host.lose("w");
    const second = workspace({ epoch: 2 });
    await second.open();
    expect(await second.readFile({ path: "b.txt" })).toBe("new\n");
    expect(host.created).toHaveLength(2);
  });

  it("answers a replayed call from the record", async () => {
    const first = workspace({ epoch: 1 });
    await first.open();
    const edit = { callId: "c1", path: "a.txt", oldText: "two", newText: "2" };
    const output = await first.editFile(edit);
    const second = workspace({ epoch: 2 });
    await second.open();
    expect(await second.editFile(edit)).toBe(output);
    expect(events).toContain("answered-from-record");
    expect(await second.readFile({ path: "a.txt" })).toBe("one\n2\n");
  });

  it("undoes a call that was cut off, before anything else runs", async () => {
    const first = workspace({ epoch: 1 });
    await first.open();
    await first.writeFile(write({ callId: "c1" }));
    host.after = (command) => {
      if (isWrite(command)) throw new Error("worker died");
    };
    const cut = first.writeFile(write({ callId: "c2", path: "half.txt" }));
    await expect(cut).rejects.toThrow("worker died");
    host.after = () => {};
    const second = workspace({ epoch: 2 });
    await second.open();
    expect(await second.readFile({ path: "half.txt" })).toBeNull();
    expect(await second.readFile({ path: "b.txt" })).toBe("new\n");
    expect(host.created).toHaveLength(1);
  });

  it("starts a call over when the sandbox goes away under it", async () => {
    const ws = workspace({ epoch: 1 });
    await ws.open();
    let losses = 1;
    host.after = async (command) => {
      if (isWrite(command) && losses-- > 0) await host.lose("w");
    };
    expect(await ws.writeFile(write({ callId: "c1" }))).toContain("Wrote b.txt");
    expect(await ws.readFile({ path: "b.txt" })).toBe("new\n");
    expect(events.filter((e) => e === "sandbox-lost")).toHaveLength(1);
  });

  it("opens again when the sandbox goes away while it starts", async () => {
    let losses = 1;
    host.after = async () => {
      if (losses-- > 0) await host.lose("w");
    };
    const ws = workspace({ epoch: 1 });
    await ws.open();
    expect(host.created).toHaveLength(2);
    host.after = () => host.lose("w");
    await expect(workspace({ epoch: 2 }).open()).rejects.toThrow("lost 3 times");
  });

  it("saves an edit that git's file times do not show", async () => {
    const ws = workspace({ epoch: 1 });
    await ws.open();
    const direct = (script: string) => host.run({ id: "w", epoch: 1, script });
    // Same size, same time as the index: git must compare the content.
    const old = "touch -t 202601010000";
    await direct(
      `git config core.trustctime false; ${old} a.txt; git update-index --refresh; ${old} .git/index`,
    );
    host.after = async () => {
      host.after = () => {};
      await direct(`${old} a.txt`);
    };
    await ws.writeFile({ callId: "c1", path: "a.txt", content: "ONE\ntwo\n" });
    await host.lose("w");
    expect(await ws.readFile({ path: "a.txt" })).toBe("ONE\ntwo\n");
  });

  it("gives a new owner the patch before anything else", async () => {
    await workspace({ epoch: 1 }).writeFile(write({ callId: "c1" }));
    const stale: unknown[] = [];
    const next = workspace({ epoch: 2, onStale: (error) => stale.push(error) });
    expect(new TextDecoder().decode(await next.patch())).toContain("b.txt");
    expect(stale).toEqual([]);
  });

  it("gives up on a call that keeps losing its sandbox, and tells the model", async () => {
    const ws = workspace({ epoch: 1 });
    await ws.open();
    await ws.writeFile(write({ callId: "c0" }));
    host.after = async (command) => {
      if (isWrite(command)) await host.lose("w");
    };
    const output = await ws.writeFile(write({ callId: "c1", path: "big.txt" }));
    expect(output).toContain("lost 3 times");
    host.after = () => {};
    expect(await ws.readFile({ path: "big.txt" })).toBeNull();
    expect(await ws.readFile({ path: "b.txt" })).toBe("new\n");
  });

  it("stops a worker that was replaced, and saves nothing of it", async () => {
    let stale = 0;
    const first = workspace({ epoch: 1, onStale: () => stale++ });
    await first.open();
    const second = workspace({ epoch: 2 });
    host.after = async (command) => {
      if (isWrite(command) && command.epoch === 1) await second.open();
    };
    const late = first.writeFile(write({ callId: "c1" }));
    await expect(late).rejects.toBeInstanceOf(StaleWorkspaceError);
    await expect(first.patch()).rejects.toBeInstanceOf(StaleWorkspaceError);
    await expect(first.open()).rejects.toBeInstanceOf(StaleWorkspaceError);
    expect(stale).toBe(3);
    expect(await second.readFile({ path: "b.txt" })).toBeNull();
  });

  it("undoes a call that destroys the repository or changes too much", async () => {
    const ws = workspace({ epoch: 1, maxPatchBytes: 2_000 });
    await ws.open();
    await ws.writeFile(write({ callId: "c1" }));
    const big = write({ callId: "c2", path: "big.txt", content: "x".repeat(5_000) });
    expect(await ws.writeFile(big)).toContain("over the limit of 2000");
    expect(await ws.readFile({ path: "big.txt" })).toBeNull();
    const broken = write({ callId: "c3", path: ".git/index", content: "garbage" });
    expect(await ws.writeFile(broken)).toContain("damaged the git repository");
    expect(await ws.readFile({ path: "b.txt" })).toBe("new\n");
  });

  it("runs parallel calls one after the other and masks what they print", async () => {
    let running = 0;
    host.before = () => void expect(++running).toBe(1);
    host.after = () => void running--;
    const ws = workspace({ epoch: 1, redact: (output) => output.replaceAll("b.txt", "***") });
    await ws.open();
    const outputs = await Promise.all([
      ws.writeFile(write({ callId: "c1" })),
      ws.writeFile(write({ callId: "c2", content: "second\n" })),
    ]);
    expect(outputs).toEqual(["Wrote ***.\n", "Wrote ***.\n"]);
    expect(await store.getOutput({ id: "w", callId: "c1" })).toBe("Wrote ***.\n");
    expect(await ws.readFile({ path: "b.txt" })).toBe("second\n");
  });

  it("undoes a call the user stopped", async () => {
    const ws = workspace({ epoch: 1 });
    await ws.open();
    const controller = new AbortController();
    host.after = (command) => {
      if (isWrite(command)) controller.abort(new Error("stopped"));
    };
    const stopped = ws.writeFile({ ...write({ callId: "c1" }), signal: controller.signal });
    await expect(stopped).rejects.toThrow("stopped");
    host.after = () => {};
    expect(await ws.readFile({ path: "b.txt" })).toBeNull();
  });

  it("takes the repository from a read-only shared mirror instead of the image", async () => {
    const empty = await mkdtemp(join(tmpdir(), "promin-empty-"));
    const mirror = await mkdtemp(join(tmpdir(), "promin-mirror-"));
    try {
      expect(Bun.spawnSync(["git", "clone", "-q", "--mirror", image, mirror]).exitCode).toBe(0);
      const shared = (commit: string, install?: string) => ({
        epoch: 1,
        directory: "repo",
        setup: sharedRepositorySetup({ mirror, commit, directory: "repo", install }),
      });
      await store.create({ id: "s", image: empty, baseCommit });
      const ws = workspace({ id: "s", ...shared(baseCommit, "echo installed > ignored") });
      await ws.open();
      await ws.writeFile(write({ callId: "c1" }));
      await host.lose("s");
      expect(await ws.readFile({ path: "b.txt" })).toBe("new\n");
      expect(await ws.readFile({ path: "a.txt" })).toBe("one\ntwo\n");
      expect(await ws.readFile({ path: "ignored" })).toBe("installed\n");
      expect(new TextDecoder().decode(await ws.patch())).not.toContain("installed");

      await store.create({ id: "t", image: empty, baseCommit });
      const broken = workspace({ id: "t", ...shared(baseCommit, "echo no lockfile; false") });
      await expect(broken.open()).rejects.toThrow("no lockfile");
    } finally {
      await Promise.all([host.lose("s"), host.lose("t")]);
      for (const path of [empty, mirror]) await rm(path, { recursive: true, force: true });
    }
  });

  it("works on two repositories in one conversation, each with its own patch", async () => {
    const opened = new Map<string, Promise<Workspace>>();
    const open = async (name: string) => {
      await store.create({ id: name, image, baseCommit });
      const ws = workspace({ id: name, epoch: 1 });
      await ws.open();
      return ws;
    };
    const tools = createWorkspaceTools({
      workspace: {
        names: ["api", "client"],
        open: (name: string) => {
          const ws = opened.get(name) ?? open(name);
          opened.set(name, ws);
          return ws;
        },
      },
    });
    const call = async (params: { tool: string; id: string; input: unknown }) => {
      const found = tools.find((t) => t.name === params.tool)!;
      return found.execute(found.parameters.parse(params.input), { toolCallId: params.id });
    };
    try {
      const file = { path: "b.txt", content: "x" };
      // Same call id in both: the record is per workspace.
      await Promise.all([
        call({ tool: "write_file", id: "1", input: { workspace: "api", ...file } }),
        call({
          tool: "write_file",
          id: "1",
          input: { workspace: "client", ...file, content: "y" },
        }),
      ]);
      const read = (workspace: string) =>
        call({ tool: "read_file", id: "2", input: { workspace, path: "b.txt" } });
      expect(await Promise.all([read("api"), read("client")])).toEqual(["x", "y"]);
      expect(host.created.toSorted()).toEqual(["api", "client"]);
      const unknown = call({
        tool: "shell",
        id: "3",
        input: { workspace: "other", command: "ls" },
      });
      await expect(unknown).rejects.toThrow();
      await expect(call({ tool: "shell", id: "4", input: { command: "ls" } })).rejects.toThrow();
    } finally {
      await Promise.all([host.lose("api"), host.lose("client")]);
    }
  });

  it("lets the model see, restart and reset its sandbox", async () => {
    const ws = workspace({ epoch: 1 });
    const sandbox = createWorkspaceTools({ workspace: ws }).find((t) => t.name === "sandbox")!;
    const act = (action: string) => sandbox.execute({ action }, { toolCallId: action });
    await ws.writeFile(write({ callId: "c1" }));
    await ws.editFile({ callId: "c2", path: "a.txt", oldText: "one", newText: "1" });
    const status = await act("status");
    expect(status).toContain(`base commit: ${baseCommit}`);
    expect(status).toContain("M\ta.txt");
    expect(status).toContain("new  b.txt");
    expect(await act("restart")).toContain("new  b.txt");
    expect(host.created).toHaveLength(2);
    expect(await act("reset")).toContain("All changes are gone");
    expect(await ws.readFile({ path: "b.txt" })).toBeNull();
    expect((await ws.patch()).byteLength).toBe(0);
    await host.lose("w");
    expect(await ws.readFile({ path: "a.txt" })).toBe("one\ntwo\n");
  });

  it("gives up its sandbox while it waits, and comes back with the work", async () => {
    const ws = workspace({ epoch: 1 });
    await ws.open();
    await ws.writeFile(write({ callId: "c1" }));
    await ws.suspend();
    expect(host.sandboxes.size).toBe(0);
    expect(await ws.readFile({ path: "b.txt" })).toBe("new\n");
  });

  it("masks what it reads and lists, but edits the real text", async () => {
    const redact = (output: string) => output.replaceAll("two", "***");
    const ws = workspace({ epoch: 1, redact });
    expect(await ws.readFile({ path: "a.txt" })).toBe("one\n***\n");
    await ws.writeFile(write({ callId: "c1", path: "two.txt" }));
    expect(await ws.status()).toContain("new  ***.txt");
    await ws.editFile({ callId: "c2", path: "a.txt", oldText: "one", newText: "1" });
    expect(new TextDecoder().decode(await ws.patch())).toContain(" two");
  });

  it("refuses to edit a file that is not UTF-8, and keeps a byte order mark", async () => {
    const ws = workspace({ epoch: 1 });
    await ws.shell({ callId: "c1", command: "printf 'M\\374ller\\nx\\n' > latin.txt" });
    const edit = { path: "latin.txt", oldText: "x", newText: "y" };
    expect(await ws.editFile({ callId: "c2", ...edit })).toContain("not UTF-8");
    await ws.shell({ callId: "c3", command: "printf '\\357\\273\\277x\\n' > bom.txt" });
    await ws.editFile({ callId: "c4", ...edit, path: "bom.txt" });
    const shown = await ws.shell({ callId: "c5", command: "od -An -tx1 latin.txt bom.txt" });
    expect(shown.replace(/\s+/g, " ")).toContain("4d fc 6c 6c 65 72 0a 78 0a ef bb bf 79 0a");
  });

  it("takes only a part of a large file out of the sandbox", async () => {
    const ws = workspace({ epoch: 1, maxReadBytes: 1_000 });
    await ws.shell({ callId: "c1", command: "seq 1 100000 > big.txt" });
    const sizes: number[] = [];
    const run = host.run.bind(host);
    host.run = async (command) => {
      const result = await run(command);
      sizes.push(result.stdout.byteLength);
      return result;
    };
    expect(await ws.readFile({ path: "big.txt", offset: 50_000, limit: 2 })).toBe("50000\n50001");
    const cut = (await ws.readFile({ path: "big.txt" }))!;
    expect(cut).toStartWith("1\n2\n");
    expect(cut).toContain("588.9 KB");
    expect(Math.max(...sizes)).toBeLessThan(1_100);
    const edit = { callId: "c2", path: "big.txt", oldText: "99999", newText: "x" };
    const limited = workspace({ epoch: 2, maxEditBytes: 1_000 });
    expect(await limited.editFile(edit)).toContain("too large to edit");
  });

  it("says that a repository inside the workspace is not kept", async () => {
    const ws = workspace({ epoch: 1 });
    const init = "git init -q $0 && echo x > $0/x.txt";
    const commit =
      "cd full && git add -A && git -c user.name=t -c user.email=t@example.invalid commit -qm x";
    const made = await ws.shell({
      callId: "c1",
      command: `sh -c '${init}' empty; sh -c '${init}' full; (${commit}); echo kept > b.txt`,
    });
    expect(made).toContain("exit code: 0");
    expect(made).toContain("empty, full");
    expect(made).toContain(".git");
    expect(await ws.writeFile(write({ callId: "c2", path: "c.txt" }))).toBe("Wrote c.txt.\n");
    expect(new TextDecoder().decode(await ws.patch())).not.toContain("Subproject");
    await ws.shell({ callId: "c3", command: "rm -rf full/.git" });
    await host.lose("w");
    expect(await ws.readFile({ path: "b.txt" })).toBe("kept\n");
    expect(await ws.readFile({ path: "full/x.txt" })).toBe("x\n");
  });

  describe("with files of the conversation", () => {
    const thread = { namespaceId: "n", threadId: "t" };
    const large = "x".repeat(3_000);
    let conversation: AgentFiles;
    const open = (epoch = 1) =>
      workspace({
        epoch,
        largeFileBytes: 1_000,
        files: { store: conversation, thread },
      });
    const save = (params: { name: string; text: string }) =>
      conversation.save({ thread, name: params.name, content: [Buffer.from(params.text)] });
    const contentOf = async (name: string) => {
      const file = (await conversation.get({ thread, name }))!;
      const read = conversation.read({ namespaceId: "n", file });
      return Buffer.concat(await Array.fromAsync(read)).toString();
    };
    beforeEach(() => {
      conversation = new AgentFiles({
        store: new InMemoryAgentFileStore(),
        blobs,
        chunkBytes: 700,
      });
    });

    it("puts large files back into a new sandbox, but not into the patch", async () => {
      await save({ name: "in.bin", text: large });
      await save({ name: "small.txt", text: "small" });
      const ws = open();
      const odd = "media dir/it's [1].bin";
      expect(await ws.importFile({ callId: "c1", name: "in.bin", path: odd })).toBe(
        `Copied in.bin (3.0 KB) to ${odd}.`,
      );
      await ws.importFile({ callId: "c2", name: "small.txt", path: "small.txt" });
      const patch = new TextDecoder().decode(await ws.patch());
      expect(patch).toContain("small.txt");
      expect(patch).not.toContain("media dir");
      await host.lose("w");
      const next = open(2);
      expect(await next.readFile({ path: odd })).toBe(large);
      expect(await next.readFile({ path: "small.txt" })).toBe("small");
      expect(await next.importFile({ callId: "c3", name: "none", path: "x" })).toContain("no file");
    });

    it("keeps a large file whatever way its path is written", async () => {
      await save({ name: "in.bin", text: large });
      const ws = open();
      const copied = await ws.importFile({ callId: "c1", name: "in.bin", path: "./in.bin" });
      expect(copied).not.toContain("Too large");
      const next = await ws.importFile({ callId: "c2", name: "in.bin", path: "x/../dir//b.bin" });
      expect(next).not.toContain("Too large");
      await host.lose("w");
      expect(await ws.readFile({ path: "in.bin" })).toBe(large);
      expect(await ws.readFile({ path: "dir/b.bin" })).toBe(large);
    });

    it("saves a result once, and keeps it from then on", async () => {
      const ws = open();
      const made = await ws.writeFile({ callId: "c1", path: "out.bin", content: large });
      expect(made).toContain("Too large to keep with the sandbox: out.bin (3.0 KB)");
      const params = { callId: "c2", path: "out.bin", name: "result.bin" };
      expect(await ws.exportFile(params)).toBe("Saved out.bin as result.bin (3.0 KB).");
      expect(await contentOf("result.bin")).toBe(large);
      expect(await ws.exportFile(params)).toContain("Saved");
      expect(events).toContain("answered-from-record");
      await ws.exportFile({ callId: "c3", path: "a.txt", name: "a.txt" });
      expect(await contentOf("a.txt")).toBe("one\ntwo\n");
      expect(await ws.exportFile({ ...params, callId: "c4", path: "none" })).toContain("Not saved");
      await host.lose("w");
      expect(await ws.readFile({ path: "out.bin" })).toBe(large);
    });

    it("does not bring back a stored file that was changed or deleted since", async () => {
      await save({ name: "one.bin", text: large });
      await save({ name: "two.bin", text: large });
      const ws = open();
      await ws.importFile({ callId: "c1", name: "one.bin", path: "one.bin" });
      await ws.importFile({ callId: "c2", name: "two.bin", path: "two.bin" });
      const changed = await ws.writeFile({ callId: "c3", path: "one.bin", content: `${large}y` });
      expect(changed).toContain("Too large to keep with the sandbox: one.bin");
      await host.run({ id: "w", epoch: 1, script: "rm two.bin" });
      expect(await ws.writeFile(write({ callId: "c5" }))).toBe("Wrote b.txt.\n");
      expect((await store.get({ id: "w" }))!.files).toEqual([]);
      await host.lose("w");
      expect(await ws.readFile({ path: "one.bin" })).toBeNull();
      expect(await ws.readFile({ path: "two.bin" })).toBeNull();
    });

    it("keeps an imported file that git ignores", async () => {
      await save({ name: "ignored", text: "small" });
      const ws = open();
      await ws.importFile({ callId: "c1", name: "ignored", path: "ignored" });
      await host.lose("w");
      expect(await ws.readFile({ path: "ignored" })).toBe("small");
    });

    it("starts a copy over when the sandbox goes away half way", async () => {
      await save({ name: "in.bin", text: large });
      let pieces = 0;
      host.after = async (command) => {
        if (command.script.startsWith("cat") && ++pieces === 2) await host.lose("w");
      };
      const ws = open();
      expect(await ws.importFile({ callId: "c1", name: "in.bin", path: "in.bin" })).toContain(
        "Copied",
      );
      expect(await ws.readFile({ path: "in.bin" })).toBe(large);
    });

    it("works in an empty folder without a repository", async () => {
      const empty = await mkdtemp(join(tmpdir(), "promin-empty-"));
      try {
        await store.create({ id: "s", image: empty, baseCommit: SCRATCH_COMMIT });
        const ws = workspace({
          id: "s",
          epoch: 1,
          directory: "it's work",
          setup: scratchWorkspaceSetup({ directory: "it's work" }),
        });
        await ws.writeFile(write({ callId: "c1" }));
        await host.lose("s");
        expect(await ws.readFile({ path: "b.txt" })).toBe("new\n");
        expect(await ws.reset({ callId: "c2" })).toContain("changes are gone");
        expect(await ws.readFile({ path: "b.txt" })).toBeNull();
      } finally {
        await host.lose("s");
        await rm(empty, { recursive: true, force: true });
      }
    });
  });
});
