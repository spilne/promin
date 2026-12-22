import type { Subprocess } from "bun";
import { SystemWallClock, type WallClock } from "@promin/workflow";
import { ZORYA_DEV_PATHS, ensureUiBuilt, watchUi } from "./dev-ui.ts";
import { watchDemoSources } from "./demo-watch.ts";

function launch(params: {
  script: string;
  env: Record<string, string>;
  ipc?: (message: unknown) => void;
}) {
  const { script, env, ipc = () => {} } = params;
  const child = Bun.spawn({
    cmd: [process.execPath, "--conditions=@promin/source", script],
    stdout: "inherit",
    stderr: "inherit",
    env: { ...process.env, ...env },
    ipc,
  });
  console.log(`[zorya] started ${script.split("/").pop()} pid=${child.pid}`);
  return child;
}

async function stop({ child, clock }: { child: Subprocess | undefined; clock: WallClock }) {
  if (!child || child.exitCode !== null || child.signalCode !== null) return;
  child.kill("SIGTERM");
  const timer = clock.setTimeout(() => {
    console.error(`[zorya] forcing shutdown of pid=${child.pid}`);
    child.kill("SIGKILL");
  }, 12_000);
  try {
    await child.exited;
  } finally {
    timer.clear();
  }
}

export async function runDemo({
  withWorker,
  clock = SystemWallClock,
}: {
  withWorker: boolean;
  /** Time source of the startup and shutdown limits. */
  clock?: WallClock;
}): Promise<number> {
  const watch = !process.argv.includes("--no-watch");
  await ensureUiBuilt({ forceRebuild: process.argv.includes("--rebuild") });
  let stopping = false;
  let interrupt = Promise.withResolvers<void>();
  const shutdown = () => {
    stopping = true;
    interrupt.resolve();
  };
  process.on("SIGINT", shutdown);
  process.on("SIGTERM", shutdown);
  const ui =
    watch &&
    watchUi({
      onRebuildStart: (file) => console.log(`[zorya] rebuild → ${file}`),
      onRebuildDone: () => console.log("[zorya] reload broadcast"),
      onRebuildError: (err) => console.error("[zorya] rebuild failed:", err.message),
    });
  const unwatch =
    watch &&
    watchDemoSources({
      clock,
      onChange: (file) => {
        console.log(`[zorya] restarting after change to ${file}`);
        interrupt.resolve();
      },
    });
  let runApp = withWorker && process.env.USER_APP === "true";
  let started = false;
  try {
    while (!stopping) {
      let failure: string | undefined;
      interrupt = Promise.withResolvers<void>();
      const listening = Promise.withResolvers<number>();
      const server = launch({
        script: ZORYA_DEV_PATHS.demoScript,
        env: {
          ZORYA_DEV_RELOAD: "1",
          ...(withWorker ? { ZORYA_INSECURE: "1" } : {}),
        },
        ipc: (message) => {
          if (typeof message === "number") listening.resolve(message);
        },
      });
      let worker: Subprocess | undefined;
      let app: Subprocess | undefined;
      // Only this child's IPC channel can establish ownership of the port.
      const timeout = clock.setTimeout(
        () => listening.reject(new Error("Demo startup timed out")),
        30_000,
      );
      try {
        const port = await Promise.race([
          listening.promise,
          server.exited.then(() => null),
          interrupt.promise,
        ]);
        timeout.clear();
        if (port === undefined) continue;
        if (port === null) {
          failure = "demo server exited during startup";
        } else {
          started = true;
          const env = { ZORYA_URL: `http://localhost:${port}` };
          if (withWorker) worker = launch({ script: ZORYA_DEV_PATHS.workerScript, env });
          if (runApp) {
            app = launch({ script: ZORYA_DEV_PATHS.userAppScript, env });
            runApp = false;
          }
          const exit = await Promise.race([
            interrupt.promise,
            server.exited,
            ...(worker ? [worker.exited] : []),
          ]);
          if (exit !== undefined) failure = `demo server or worker exited unexpectedly (${exit})`;
        }
      } finally {
        timeout.clear();
        await Promise.all([stop({ child: app, clock }), stop({ child: worker, clock })]);
        await stop({ child: server, clock });
      }
      if (failure !== undefined && !stopping) {
        console.error(`[zorya] ${failure}`);
        // A first launch that fails is final. After that, a broken edit is
        // fixed by the next one.
        if (!watch || !started) return 1;
        console.log("[zorya] waiting for a change before restarting");
        await interrupt.promise;
      }
    }
    return 0;
  } finally {
    if (ui) ui.stop();
    if (unwatch) unwatch();
    process.off("SIGINT", shutdown);
    process.off("SIGTERM", shutdown);
  }
}
