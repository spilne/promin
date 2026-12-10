import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { ContainerResult, ContainerRuntime, ContainerSpec } from "./container-runtime.ts";

export interface DockerRuntimeConfig {
  dockerPath?: string;
  tmpDir?: string;
  /** An explicitly provisioned network. Omit for deny-all networking. */
  network?: string;
  /** Escape hatch for trusted workloads. Never use this for untrusted code. */
  extraArgs?: string[];
}

export function buildDockerRunArgs(params: {
  spec: ContainerSpec;
  dir: string;
  name: string;
  stepName: string;
  workflowId: string;
  network?: string;
  extraArgs?: string[];
}): string[] {
  const { spec } = params;
  const args = [
    "run",
    "--rm",
    "--name",
    params.name,
    "--network",
    params.network ?? "none",
    "--read-only",
    "--cap-drop",
    "ALL",
    "--security-opt",
    "no-new-privileges",
    "--user",
    "65532:65532",
    "--pids-limit",
    String(spec.pidsLimit ?? 128),
    "--tmpfs",
    "/tmp:rw,noexec,nosuid,nodev,size=64m",
    "-v",
    `${params.dir}:/pipeline:rw,nosuid,nodev`,
    "-e",
    "PIPELINE_INPUT_PATH=/pipeline/input.json",
    "-e",
    "PIPELINE_OUTPUT_PATH=/pipeline/output.json",
    "-e",
    `PIPELINE_STEP_NAME=${params.stepName}`,
    "-e",
    `PIPELINE_WORKFLOW_ID=${params.workflowId}`,
  ];
  for (const [key, value] of Object.entries(spec.env ?? {})) args.push("-e", `${key}=${value}`);
  if (spec.memoryLimit) args.push("--memory", spec.memoryLimit);
  if (spec.cpuLimit) args.push("--cpus", spec.cpuLimit);
  if (spec.workDir) args.push("-w", spec.workDir);
  args.push(...(params.extraArgs ?? []), spec.image, ...spec.command);
  return args;
}

/** Hardened container execution for trusted hosts. Docker is not a VM security boundary. */
export class DockerRuntime implements ContainerRuntime {
  readonly isolation = "container" as const;
  private readonly dockerPath: string;
  private readonly tmpDir: string;
  private readonly network?: string;
  private readonly extraArgs: string[];

  constructor(config?: DockerRuntimeConfig) {
    this.dockerPath = config?.dockerPath ?? "docker";
    this.tmpDir = config?.tmpDir ?? tmpdir();
    this.network = config?.network;
    this.extraArgs = config?.extraArgs ?? [];
  }

  async run(params: {
    spec: ContainerSpec;
    input: string;
    stepName: string;
    workflowId: string;
    signal?: AbortSignal;
  }): Promise<ContainerResult> {
    const startTime = Date.now();
    const name = `promin-${crypto.randomUUID()}`;
    const dir = await mkdtemp(join(this.tmpDir, "promin-docker-"));
    const outputPath = join(dir, "output.json");
    let timedOut = false;
    let cancelled = false;
    let timeoutHandle: ReturnType<typeof setTimeout> | undefined;
    try {
      await writeFile(join(dir, "input.json"), params.input, "utf-8");
      const args = buildDockerRunArgs({
        spec: params.spec,
        dir,
        name,
        stepName: params.stepName,
        workflowId: params.workflowId,
        ...(this.network === undefined ? {} : { network: this.network }),
        extraArgs: this.extraArgs,
      });
      const proc = Bun.spawn([this.dockerPath, ...args], { stdout: "pipe", stderr: "pipe" });
      const destroy = () => {
        Bun.spawnSync([this.dockerPath, "rm", "-f", name], { stdout: "ignore", stderr: "ignore" });
        proc.kill("SIGKILL");
      };
      const onAbort = () => {
        cancelled = true;
        destroy();
      };
      params.signal?.addEventListener("abort", onAbort, { once: true });
      if (params.signal?.aborted) onAbort();
      if (params.spec.timeoutMs)
        timeoutHandle = setTimeout(() => {
          timedOut = true;
          destroy();
        }, params.spec.timeoutMs);
      const exitCode = await proc.exited;
      if (timeoutHandle) clearTimeout(timeoutHandle);
      params.signal?.removeEventListener("abort", onAbort);
      const stdout = await new Response(proc.stdout).text();
      const stderr = await new Response(proc.stderr).text();
      if (timedOut || cancelled)
        return {
          exitCode: -1,
          stdout,
          stderr: timedOut
            ? `Container timed out after ${params.spec.timeoutMs}ms`
            : "Container cancelled",
          durationMs: Date.now() - startTime,
        };
      let output: unknown;
      try {
        output = JSON.parse(await readFile(outputPath, "utf-8"));
      } catch {
        /* optional */
      }
      return { exitCode, stdout, stderr, output, durationMs: Date.now() - startTime };
    } finally {
      if (timeoutHandle) clearTimeout(timeoutHandle);
      await rm(dir, { recursive: true, force: true }).catch(() => {});
    }
  }
}
