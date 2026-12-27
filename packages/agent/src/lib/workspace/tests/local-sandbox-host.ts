import { chmodSync, mkdtempSync, writeFileSync } from "node:fs";
import { cp, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  SandboxLostError,
  StaleWorkspaceError,
  type SandboxCommand,
  type WorkspaceSandboxHost,
} from "../types.ts";

/** macOS has no `setsid`, which every sandbox image has. */
const PATH = Bun.which("setsid") ? process.env["PATH"] : `${setsidFolder()}:${process.env["PATH"]}`;

function setsidFolder(): string {
  const folder = mkdtempSync(join(tmpdir(), "promin-setsid-"));
  const file = join(folder, "setsid");
  writeFileSync(file, `#!/bin/sh\nexec perl -MPOSIX -e 'POSIX::setsid(); exec @ARGV' "$@"\n`);
  chmodSync(file, 0o755);
  return folder;
}

interface Sandbox {
  readonly directory: string;
  epoch: number;
}

/**
 * Sandboxes as folders of this machine, for trusted test scripts only. An
 * image is a folder with a git repository; `$REPO` in its path stands for the
 * sandbox. `lose` drops a sandbox the way a cluster does.
 */
export class LocalSandboxHost implements WorkspaceSandboxHost {
  readonly sandboxes = new Map<string, Sandbox>();
  readonly created: string[] = [];
  /** Runs before each script; throw to break it. */
  before: (command: SandboxCommand) => void | Promise<void> = () => {};
  /** Runs after each script, before its result is returned. */
  after: (command: SandboxCommand) => void | Promise<void> = () => {};
  private readonly highest = new Map<string, number>();

  async attach(params: { id: string; epoch: number }): Promise<boolean> {
    this.fence(params);
    const sandbox = this.sandboxes.get(params.id);
    if (sandbox) sandbox.epoch = params.epoch;
    return sandbox !== undefined;
  }

  async create(params: { id: string; epoch: number; image: string }): Promise<void> {
    this.fence(params);
    await this.lose(params.id);
    const directory = await mkdtemp(join(tmpdir(), "promin-sandbox-"));
    await cp(params.image, directory, { recursive: true });
    this.sandboxes.set(params.id, { directory, epoch: params.epoch });
    this.created.push(params.id);
  }

  async run(command: SandboxCommand) {
    this.fence(command);
    await this.before(command);
    const sandbox = this.sandboxes.get(command.id);
    if (!sandbox) throw new SandboxLostError("no sandbox");
    const child = Bun.spawn(["sh", "-c", command.script, "sh", ...(command.args ?? [])], {
      cwd: sandbox.directory,
      env: { ...process.env, PATH },
      stdin: command.stdin ?? "ignore",
      stdout: "pipe",
      stderr: "ignore",
    });
    const stdout = new Uint8Array(await new Response(child.stdout).arrayBuffer());
    const code = await child.exited;
    await this.after(command);
    if (!this.sandboxes.has(command.id)) throw new SandboxLostError("sandbox went away");
    return { code, stdout };
  }

  async delete(params: { id: string }): Promise<void> {
    await this.lose(params.id);
  }

  async lose(id: string): Promise<void> {
    const sandbox = this.sandboxes.get(id);
    this.sandboxes.delete(id);
    if (sandbox) await rm(sandbox.directory, { recursive: true, force: true });
  }

  private fence(params: { id: string; epoch: number }): void {
    const highest = this.highest.get(params.id) ?? 0;
    if (params.epoch < highest) throw new StaleWorkspaceError(params.id);
    this.highest.set(params.id, params.epoch);
  }
}
