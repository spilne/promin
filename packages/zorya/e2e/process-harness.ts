// ---------------------------------------------------------------------------
// Shared by the end-to-end suites: spawning the host and worker programs of
// this folder as real `bun` processes, and waiting on what they do.
// ---------------------------------------------------------------------------

import path from "node:path";

const E2E_DIR = import.meta.dir;

/** A spawned `bun` process whose stdout is scanned for readiness lines. */
export class Proc {
  readonly child: ReturnType<typeof Bun.spawn>;
  private out = "";
  private readonly exited: Promise<number>;

  constructor(params: { script: string; env: Record<string, string> }) {
    this.child = Bun.spawn(
      ["bun", "--conditions=@promin/source", path.join(E2E_DIR, params.script)],
      { env: { ...process.env, ...params.env }, stdout: "pipe", stderr: "pipe" },
    );
    void this.drain(this.child.stdout as ReadableStream<Uint8Array>, true);
    void this.drain(this.child.stderr as ReadableStream<Uint8Array>, false);
    this.exited = this.child.exited;
  }

  get pid(): number {
    return this.child.pid;
  }

  /** Everything the process has written to stdout so far. */
  get output(): string {
    return this.out;
  }

  async waitForLine(pattern: RegExp, timeoutMs = 30_000): Promise<string> {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      const line = this.out.split("\n").find((l) => pattern.test(l));
      if (line) return line;
      await sleep(25);
    }
    throw new Error(`no line matching ${pattern} within ${timeoutMs}ms; got:\n${this.out}`);
  }

  /** `kill -9`: no cleanup of any kind. */
  async kill9(): Promise<void> {
    this.child.kill(9);
    await this.exited;
  }

  async stop(): Promise<void> {
    if (this.child.exitCode !== null || this.child.signalCode !== null) return;
    this.child.kill("SIGTERM");
    const done = await Promise.race([
      this.exited.then(() => true),
      sleep(15_000).then(() => false),
    ]);
    if (!done) await this.kill9();
  }

  private async drain(stream: ReadableStream<Uint8Array>, keep: boolean): Promise<void> {
    const decoder = new TextDecoder();
    for await (const chunk of stream) {
      const text = decoder.decode(chunk);
      if (keep) this.out += text;
      else if (process.env.E2E_VERBOSE) process.stderr.write(text);
    }
  }
}

export function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

export async function waitUntil(params: {
  what: string;
  check: () => Promise<boolean>;
  timeoutMs?: number;
}): Promise<void> {
  const deadline = Date.now() + (params.timeoutMs ?? 60_000);
  while (Date.now() < deadline) {
    if (await params.check()) return;
    await sleep(100);
  }
  throw new Error(`timed out waiting for ${params.what}`);
}

export async function freePort(): Promise<number> {
  const probe = Bun.serve({ port: 0, hostname: "127.0.0.1", fetch: () => new Response("") });
  const port = probe.port as number;
  await probe.stop(true);
  return port;
}
