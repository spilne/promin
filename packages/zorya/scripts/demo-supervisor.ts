import type { Subprocess } from "bun";
import { ZORYA_DEV_PATHS, ensureUiBuilt, watchUi } from "./dev-ui.ts";
import { watchDemoSources } from "./demo-watch.ts";

function launch(
  script: string,
  env: Record<string, string>,
  ipc: (message: unknown) => void = () => {},
) {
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

async function stop(child: Subprocess | undefined) {
  if (!child || child.exitCode !== null || child.signalCode !== null) return;
  child.kill("SIGTERM");
  const timer = setTimeout(() => {
    console.error(`[zorya] forcing shutdown of pid=${child.pid}`);
    child.kill("SIGKILL");
  }, 12_000);
  try {
    await child.exited;
  } finally {
    clearTimeout(timer);
  }
}

export async function runDemo({ withWorker }: { withWorker: boolean }): Promise<number> {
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
    watchDemoSources((file) => {
      console.log(`[zorya] restarting after change to ${file}`);
      interrupt.resolve();
    });
  let runApp = withWorker && process.env.USER_APP === "true";
  try {
    while (!stopping) {
      interrupt = Promise.withResolvers<void>();
      const listening = Promise.withResolvers<number>();
      const server = launch(
        ZORYA_DEV_PATHS.demoScript,
        {
          ZORYA_DEV_RELOAD: "1",
          ...(withWorker ? { ZORYA_INSECURE: "1" } : {}),
        },
        (message) => {
          if (typeof message === "number") listening.resolve(message);
        },
      );
      let worker: Subprocess | undefined;
      let app: Subprocess | undefined;
      // Only this child's IPC channel can establish ownership of the port.
      const timeout = setTimeout(
        () => listening.reject(new Error("Demo startup timed out")),
        30_000,
      );
      try {
        const port = await Promise.race([
          listening.promise,
          server.exited.then(() => null),
          interrupt.promise,
        ]);
        clearTimeout(timeout);
        if (port === undefined) continue;
        if (port === null) return 1;
        const env = { ZORYA_URL: `http://localhost:${port}` };
        if (withWorker) worker = launch(ZORYA_DEV_PATHS.workerScript, env);
        if (runApp) {
          app = launch(ZORYA_DEV_PATHS.userAppScript, env);
          runApp = false;
        }
        const exit = await Promise.race([
          interrupt.promise,
          server.exited,
          ...(worker ? [worker.exited] : []),
        ]);
        if (exit !== undefined && !stopping) {
          console.error(`[zorya] demo server or worker exited unexpectedly (${exit})`);
          return 1;
        }
      } finally {
        clearTimeout(timeout);
        await Promise.all([stop(app), stop(worker)]);
        await stop(server);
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
