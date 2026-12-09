// ---------------------------------------------------------------------------
// The machine and runtime a benchmark ran on, recorded with its results.
// ---------------------------------------------------------------------------

import os from "node:os";

export interface Environment {
  readonly date: string;
  readonly gitCommit: string;
  readonly os: string;
  readonly arch: string;
  readonly cpu: string;
  readonly cores: number;
  readonly memoryGb: number;
  readonly bun: string;
  readonly docker: string;
}

function command(argv: string[]): string {
  try {
    const out = Bun.spawnSync(argv, { stdout: "pipe", stderr: "ignore" });
    return out.exitCode === 0 ? out.stdout.toString().trim() : "unknown";
  } catch {
    return "unknown";
  }
}

export function collectEnvironment(): Environment {
  const cpus = os.cpus();
  return {
    date: new Date().toISOString(),
    gitCommit: command(["git", "rev-parse", "--short", "HEAD"]),
    os: `${os.type()} ${os.release()}`,
    arch: os.arch(),
    cpu: cpus[0]?.model ?? "unknown",
    cores: cpus.length,
    memoryGb: Math.round(os.totalmem() / 1024 ** 3),
    bun: Bun.version,
    docker: command(["docker", "version", "--format", "{{.Server.Version}}"]),
  };
}
