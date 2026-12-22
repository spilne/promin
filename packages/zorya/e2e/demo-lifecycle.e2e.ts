import { expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

function launch({ db, script, port = "0" }: { db: string; script: string; port?: string }) {
  const child = Bun.spawn({
    cmd: [
      process.execPath,
      "--conditions=@promin/source",
      join(import.meta.dir, "..", script),
      "--no-watch",
    ],
    env: { PATH: process.env.PATH, PORT: port, ZORYA_DB: db, ZORYA_INSECURE: "1" },
    stdout: "pipe",
    stderr: "pipe",
  });
  let log = "";
  async function drain(stream: ReadableStream<Uint8Array>) {
    const reader = stream.getReader();
    const decoder = new TextDecoder();
    for (;;) {
      const { value, done } = await reader.read();
      if (done) break;
      log += decoder.decode(value, { stream: true });
    }
  }
  const drained = Promise.all([drain(child.stdout), drain(child.stderr)]);
  const exited = child.exited.then(async (code) => {
    await drained;
    return code;
  });
  const timer = setTimeout(() => child.kill("SIGKILL"), 25_000);
  void exited.finally(() => clearTimeout(timer));
  return {
    child,
    exited,
    log: () => log,
    async ready(pattern: RegExp) {
      const deadline = Date.now() + 15_000;
      while (Date.now() < deadline && child.exitCode === null) {
        const match = log.match(pattern);
        if (match) return match[1]!;
        await Bun.sleep(50);
      }
      throw new Error(`Launcher failed to reach ${pattern}: ${log}`);
    },
  };
}

test("demo launchers own their server, reject duplicates and release the database on Ctrl-C", async () => {
  const dir = mkdtempSync(join(tmpdir(), "zorya-launch-"));
  const db = join(dir, "demo.db");
  const first = launch({ db, script: "examples/start-all.ts" });
  try {
    const port = await first.ready(/Worker .* connected to http:\/\/localhost:(\d+)/);
    for (const [database, script, requestedPort, message] of [
      [db, "scripts/dev.ts", "0", /already running/],
      [join(dir, "other.db"), "examples/start-all.ts", port, /EADDRINUSE|port .* in use/i],
    ] as const) {
      const other = launch({ db: database, script, port: requestedPort });
      expect(await other.exited).toBe(1);
      expect(other.log()).not.toContain("started worker.ts");
      expect(other.log()).toMatch(message);
    }
    expect((await fetch(`http://localhost:${port}/api/health`)).ok).toBe(true);
    first.child.kill("SIGINT");
    expect(await first.exited).toBe(0);
    expect(first.log()).not.toMatch(/forcing shutdown|shutdown failed/);
    const next = launch({ db, script: "scripts/dev.ts", port });
    try {
      expect(await next.ready(/Zorya demo server on http:\/\/[^:]+:(\d+)/)).toBe(port);
    } finally {
      next.child.kill("SIGTERM");
      expect(await next.exited).toBe(0);
    }
  } finally {
    first.child.kill("SIGTERM");
    await first.exited;
    rmSync(dir, { recursive: true, force: true });
  }
}, 60_000);
