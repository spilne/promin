// End to end: scaffold a project, run `promin dev` on it as a user would
// (supervisor + host child processes), drive it over HTTP, edit files and
// watch the host reload them, then stop it with SIGINT.

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { mkdir, mkdtemp, readFile, readdir, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { scaffoldProject } from "../scaffold.ts";

const WORKSPACE_ROOT = path.resolve(import.meta.dir, "../../../../..");
const CLI_BIN = path.join(
  path.dirname(fileURLToPath(import.meta.resolve("@promin/cli/package.json"))),
  "src/bin/promin.ts",
);
const DEADLINE_MS = 30_000;

/** Poll `probe` (with short real sleeps) until it returns a value, or fail after `DEADLINE_MS`. */
async function eventually<T>(label: string, probe: () => Promise<T | undefined>): Promise<T> {
  const deadline = performance.now() + DEADLINE_MS;
  for (;;) {
    const value = await probe().catch(() => undefined);
    if (value !== undefined) return value;
    if (performance.now() > deadline) throw new Error(`timed out waiting for ${label}`);
    await Bun.sleep(100);
  }
}

interface AgentRow {
  readonly id: string;
  readonly version: string;
  readonly metadata: { readonly description: string | null };
}

describe("promin dev on a scaffolded project", () => {
  let dir: string;
  let proc: ReturnType<typeof Bun.spawn<"ignore", "pipe", "pipe">>;
  let output = "";
  let baseUrl: string;

  beforeAll(async () => {
    dir = await mkdtemp(path.join(tmpdir(), "promin-dev-e2e-"));
    await scaffoldProject({ targetDir: dir, projectName: "e2e-app", force: true });
    // Point the project's dependencies at the workspace (packages resolve to
    // their sources through the @promin/source condition).
    await mkdir(path.join(dir, "node_modules"));
    for (const name of await readdir(path.join(WORKSPACE_ROOT, "node_modules"))) {
      if (name === ".bin") continue;
      await symlink(
        path.join(WORKSPACE_ROOT, "node_modules", name),
        path.join(dir, "node_modules", name),
      );
    }
    const env: Record<string, string | undefined> = { ...process.env };
    for (const key of [
      "ANTHROPIC_API_KEY",
      "OPENAI_API_KEY",
      "OLLAMA_URL",
      "PROMIN_MODEL_PROVIDER",
    ]) {
      delete env[key];
    }
    proc = Bun.spawn({
      cmd: [
        process.execPath,
        "--conditions=@promin/source",
        CLI_BIN,
        "dev",
        "--port",
        "0",
        "--dir",
        dir,
      ],
      cwd: dir,
      env,
      stdin: "ignore",
      stdout: "pipe",
      stderr: "pipe",
    });
    const collect = async (stream: ReadableStream<Uint8Array>) => {
      const decoder = new TextDecoder();
      for await (const chunk of stream) output += decoder.decode(chunk);
    };
    void collect(proc.stdout);
    void collect(proc.stderr);
    baseUrl = await eventually(
      "the startup banner",
      async () => /Local:\s+(http:\/\/\S+)/.exec(output)?.[1],
    );
  }, 60_000);

  afterAll(async () => {
    if (proc.exitCode === null) proc.kill("SIGKILL");
    await rm(dir, { recursive: true, force: true });
  });

  async function agents(): Promise<AgentRow[]> {
    const res = await fetch(`${baseUrl}/api/agents`);
    return ((await res.json()) as { agents: AgentRow[] }).agents;
  }

  it("serves health and the discovered project", async () => {
    await eventually("health", async () =>
      (await fetch(`${baseUrl}/api/health`)).ok ? true : undefined,
    );
    expect(output).toMatch(/Agents:\s+assistant/);
    expect(output).toMatch(/Tools:\s+lookupWeather/);
    expect(output).toMatch(/Workflows:\s+welcome/);
    expect(output).toMatch(/Eval suites:\s+assistant-weather/);
    expect((await agents()).map((a) => a.id)).toEqual(["assistant"]);
  });

  async function ask(task: string): Promise<string> {
    const res = await fetch(`${baseUrl}/api/agents/assistant/invoke`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ task, namespaceId: "default", resourceId: "e2e" }),
    });
    expect(res.status).toBe(200);
    return ((await res.json()) as { text: string }).text;
  }

  it("answers with the scripted offline model and the project's tool", async () => {
    expect(await ask("What is the weather in Kyiv?")).toMatch(/°C in Kyiv$/);
  });

  it("reloads a module that a tool imports", async () => {
    // Not a scanned file itself: only a fresh host process sees the edit.
    const file = path.join(dir, "src/lib/weather.ts");
    const source = await readFile(file, "utf8");
    await writeFile(file, source.replace("return `${", "return `Edited: ${"));
    const answer = await eventually("the edited forecast", async () => {
      const text = await ask("What is the weather in Kyiv?");
      return text.startsWith("Edited: ") ? text : undefined;
    });
    expect(answer).toMatch(/°C in Kyiv$/);
  }, 60_000);

  it("reloads an edited agent file", async () => {
    const file = path.join(dir, "src/agents/assistant.ts");
    const source = await readFile(file, "utf8");
    await writeFile(
      file,
      source.replace(
        "Answers weather questions with the lookupWeather tool.",
        "Edited while running.",
      ),
    );
    const edited = await eventually("the edited agent", async () => {
      const row = (await agents()).find((a) => a.id === "assistant");
      return row?.metadata.description === "Edited while running." ? row : undefined;
    });
    expect(edited.version).not.toBe("v1");
    // A host started by an earlier restart can load the edit before the
    // watcher, holding the change until that restart is done, logs it.
    await eventually("the change logged", async () =>
      output.includes("changed: src/agents/assistant.ts") ? true : undefined,
    );
  }, 60_000);

  it("registers a new workflow file", async () => {
    await writeFile(
      path.join(dir, "src/workflows/added.ts"),
      `import { workflow } from "@promin/workflow";
export const added = workflow<{ n: number }>({ name: "added" }).step("double", async ({ input }) => input.n * 2).build();
`,
    );
    const run = await eventually("a run of the new workflow", async () => {
      const res = await fetch(`${baseUrl}/api/workflows/added/runs`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ input: { n: 21 } }),
      });
      return res.ok ? ((await res.json()) as { workflowId: string }) : undefined;
    });
    const result = await eventually("the run's result", async () => {
      const res = await fetch(`${baseUrl}/api/runs/${run.workflowId}`);
      const body = (await res.json()) as { status: string; result?: unknown };
      return body.status === "completed" ? body.result : undefined;
    });
    expect(result).toBe(42);
  }, 60_000);

  it("shuts down cleanly on SIGINT", async () => {
    proc.kill("SIGINT");
    const code = await Promise.race([proc.exited, Bun.sleep(DEADLINE_MS).then(() => "timeout")]);
    expect(code).toBe(0);
    expect(output).toContain("SIGINT — stopping");
    await expect(fetch(`${baseUrl}/api/health`)).rejects.toThrow();
  }, 60_000);
});
