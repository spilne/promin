// ---------------------------------------------------------------------------
// runCli — what the `promin` binary does with its arguments.
//
//   promin dev             supervisor: watches the project and runs
//                          `promin dev --no-watch` as a child, restarting
//                          it on changes (see dev-supervisor.ts)
//   promin dev --no-watch  the dev host, in this process
//   promin start           the production host, in this process
//
// Hosts stop cleanly on SIGINT / SIGTERM: the server drains, background
// services release their leases, the database closes. Further signals while
// stopping are ignored; the supervisor kills a host that does not stop in
// time.
// ---------------------------------------------------------------------------

import { readFileSync } from "node:fs";
import { createServer } from "node:net";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { ProminConfigError, loadProminConfig } from "../config/load-config.ts";
import { isWatchedPath, startDevSupervisor, type HostProcess } from "../dev/dev-supervisor.ts";
import { HostConfigError, startProjectHost, type HostMode } from "../host/project-host.ts";
import type { Env } from "../host/model-catalog.ts";
import { CliUsageError, USAGE, parseCliArgs } from "./args.ts";
import { formatBanner } from "./banner.ts";

/** Environment variable carrying the restart count from the supervisor to its host. */
const GENERATION_ENV = "PROMIN_DEV_GENERATION";

/** This package's version. */
export function cliVersion(): string {
  // src/lib/cli and dist/lib/cli both sit three levels below the package root.
  const manifest = fileURLToPath(new URL("../../../package.json", import.meta.url));
  const parsed: unknown = JSON.parse(readFileSync(manifest, "utf8"));
  const version = (parsed as { readonly version?: unknown } | null)?.version;
  return typeof version === "string" ? version : "0.0.0";
}

/** The binary this module belongs to, for the supervisor to run as the host. */
function binPath(): string {
  const here = fileURLToPath(import.meta.url);
  return path.join(path.dirname(here), "..", "..", "bin", `promin${path.extname(here)}`);
}

/** `--conditions` flags this process runs with, so the host resolves packages the same way. */
export function conditionArgs(execArgv: ReadonlyArray<string>): string[] {
  const out: string[] = [];
  for (let i = 0; i < execArgv.length; i++) {
    const arg = execArgv[i]!;
    if (arg.startsWith("--conditions=")) out.push(arg);
    else if (arg === "--conditions" && execArgv[i + 1] !== undefined) {
      out.push(arg, execArgv[i + 1]!);
      i += 1;
    }
  }
  return out;
}

/** A port nothing listens on right now. */
async function freePort(hostname: string): Promise<number> {
  return new Promise((resolve, reject) => {
    const server = createServer();
    server.once("error", reject);
    server.listen(0, hostname, () => {
      const address = server.address();
      const port = typeof address === "object" && address !== null ? address.port : 0;
      server.close(() => resolve(port));
    });
  });
}

/**
 * Resolves on the first SIGINT or SIGTERM. Later signals are swallowed, so
 * a second Ctrl+C does not cut a clean shutdown short.
 */
function shutdownSignal(): Promise<NodeJS.Signals> {
  return new Promise((resolve) => {
    let received = false;
    const onSignal = (signal: NodeJS.Signals): void => {
      if (received) return;
      received = true;
      resolve(signal);
    };
    process.on("SIGINT", onSignal);
    process.on("SIGTERM", onSignal);
  });
}

async function runHost(params: {
  readonly mode: HostMode;
  readonly dir: string;
  readonly port?: number;
  readonly hostname?: string;
  readonly env: Env;
}): Promise<number> {
  const signal = shutdownSignal();
  const project = await loadProminConfig({
    dir: params.dir,
    overrides: {
      ...(params.port !== undefined && { port: params.port }),
      ...(params.hostname !== undefined && { hostname: params.hostname }),
    },
  });
  const host = await startProjectHost({ project, mode: params.mode, env: params.env });
  const generation = Number(params.env[GENERATION_ENV] ?? 0);
  console.log(
    formatBanner({
      mode: params.mode,
      name: project.name,
      root: project.root,
      url: host.url,
      dashboard: host.dashboard,
      storage: host.storage,
      blobs: host.blobs,
      summary: await host.summary(),
      generation: Number.isInteger(generation) ? generation : 0,
    }),
  );
  const received = await signal;
  console.log(`[promin] ${received} — shutting down`);
  await host.stop();
  return 0;
}

async function runDevSupervisor(params: {
  readonly dir: string;
  readonly port?: number;
  readonly hostname?: string;
  readonly env: Env;
}): Promise<number> {
  const signal = shutdownSignal();
  // Validate the config up front: a broken file fails here, once, with its message.
  const project = await loadProminConfig({
    dir: params.dir,
    overrides: {
      ...(params.port !== undefined && { port: params.port }),
      ...(params.hostname !== undefined && { hostname: params.hostname }),
    },
  });
  const hostname = project.config.hostname ?? "127.0.0.1";
  // Every restart must come back on the same port, so pick a concrete one now.
  const port = project.config.port === 0 ? await freePort(hostname) : project.config.port;
  const dataDir = path.relative(project.root, project.dataDir);
  const bin = binPath();
  const supervisor = startDevSupervisor({
    root: project.root,
    shouldRestart: (relativePath) => isWatchedPath({ relativePath, ignore: [dataDir] }),
    spawnHost: ({ generation }): HostProcess => {
      const proc = Bun.spawn({
        cmd: [
          process.execPath,
          ...conditionArgs(process.execArgv),
          bin,
          "dev",
          "--no-watch",
          "--dir",
          project.root,
          "--port",
          String(port),
          "--host",
          hostname,
        ],
        env: { ...process.env, [GENERATION_ENV]: String(generation) },
        stdin: "ignore",
        stdout: "inherit",
        stderr: "inherit",
      });
      return {
        exited: proc.exited.then(() => proc.exitCode),
        kill: (sig) => proc.kill(sig),
      };
    },
  });
  console.log(`[promin] watching ${project.root} for changes (Ctrl+C to stop)`);
  const received = await signal;
  console.log(`[promin] ${received} — stopping`);
  await supervisor.stop();
  return 0;
}

/** Run the binary with `argv` (without the runtime and script paths). Resolves with the exit code. */
export async function runCli(params: {
  readonly argv: ReadonlyArray<string>;
  readonly cwd: string;
  readonly env: Env;
}): Promise<number> {
  try {
    const command = parseCliArgs({ argv: params.argv, cwd: params.cwd });
    switch (command.kind) {
      case "help":
        console.log(USAGE);
        return 0;
      case "version":
        console.log(cliVersion());
        return 0;
      case "dev": {
        const options = {
          dir: command.dir,
          env: params.env,
          ...(command.port !== undefined && { port: command.port }),
          ...(command.hostname !== undefined && { hostname: command.hostname }),
        };
        return command.watch
          ? await runDevSupervisor(options)
          : await runHost({ mode: "dev", ...options });
      }
      case "start":
        return await runHost({
          mode: "start",
          dir: command.dir,
          env: params.env,
          ...(command.port !== undefined && { port: command.port }),
          ...(command.hostname !== undefined && { hostname: command.hostname }),
        });
    }
  } catch (err) {
    if (err instanceof CliUsageError) {
      console.error(`promin: ${err.message}\n\n${USAGE}`);
      return 2;
    }
    if (err instanceof ProminConfigError || err instanceof HostConfigError) {
      console.error(`promin: ${err.message}`);
      return 1;
    }
    throw err;
  }
}
