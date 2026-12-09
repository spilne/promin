import { describe, expect, it } from "bun:test";
import { FakeWallClock } from "@promin/workflow";
import {
  isWatchedPath,
  startDevSupervisor,
  type HostProcess,
  type ProjectWatcher,
} from "../dev-supervisor.ts";

interface FakeHost extends HostProcess {
  readonly generation: number;
  readonly signals: string[];
  /** Exit on its own (a crash). */
  exit(code: number): void;
}

function harness(params: { readonly ignoresSigterm?: boolean } = {}) {
  const clock = FakeWallClock.create(0);
  const hosts: FakeHost[] = [];
  const logs: string[] = [];
  let emit: (relativePath: string) => void = () => {};
  let watcherClosed = false;
  const watcher: ProjectWatcher = ({ onChange }) => {
    emit = onChange;
    return { close: () => (watcherClosed = true) };
  };
  const supervisor = startDevSupervisor({
    root: "/project",
    clock,
    watcher,
    debounceMs: 100,
    stopTimeoutMs: 1_000,
    logger: { info: (m) => logs.push(m), warn: (m) => logs.push(m) },
    spawnHost: ({ generation }) => {
      let resolveExit: (code: number | null) => void = () => {};
      const exited = new Promise<number | null>((r) => (resolveExit = r));
      const signals: string[] = [];
      const host: FakeHost = {
        generation,
        signals,
        exited,
        kill: (signal) => {
          signals.push(signal);
          if (signal === "SIGKILL" || !params.ignoresSigterm) resolveExit(null);
        },
        exit: (code) => resolveExit(code),
      };
      hosts.push(host);
      return host;
    },
  });
  return {
    clock,
    hosts,
    logs,
    supervisor,
    emit: (p: string) => emit(p),
    closed: () => watcherClosed,
  };
}

/** Yield to the event loop until `condition` holds, a bounded number of times. */
async function until(condition: () => boolean): Promise<void> {
  for (let i = 0; i < 200 && !condition(); i++) await new Promise((r) => setTimeout(r, 0));
  expect(condition()).toBe(true);
}

describe("startDevSupervisor", () => {
  it("restarts the host once per burst of changes, after the quiet period", async () => {
    const h = harness();
    expect(h.hosts.map((x) => x.generation)).toEqual([0]);
    h.emit("src/agents/a.ts");
    h.clock.advance(50);
    h.emit("src/agents/b.ts");
    h.clock.advance(99);
    expect(h.hosts).toHaveLength(1);
    h.clock.advance(1);
    await until(() => h.hosts.length === 2);
    expect(h.hosts[0]!.signals).toEqual(["SIGTERM"]);
    expect(h.hosts[1]!.generation).toBe(1);
    expect(h.supervisor.restarts).toBe(1);
    expect(h.logs.some((l) => l.includes("src/agents/a.ts, src/agents/b.ts"))).toBe(true);
    await h.supervisor.stop();
  });

  it("ignores changes the filter rejects", async () => {
    const h = harness();
    h.emit(".promin/dev.db");
    h.emit("node_modules/x/index.js");
    h.emit("notes.txt");
    expect(h.clock.pendingCount()).toBe(0);
    await h.supervisor.stop();
    expect(h.hosts).toHaveLength(1);
  });

  it("leaves a crashed host down until the next change", async () => {
    const h = harness();
    h.hosts[0]!.exit(1);
    await until(() => h.logs.some((l) => l.includes("exited with code 1")));
    expect(h.hosts).toHaveLength(1);
    h.emit("src/tools/t.ts");
    h.clock.advance(100);
    await until(() => h.hosts.length === 2);
    expect(h.hosts[0]!.signals).toEqual([]);
    await h.supervisor.stop();
  });

  it("kills a host that does not stop in time", async () => {
    const h = harness({ ignoresSigterm: true });
    const stopped = h.supervisor.stop();
    await until(() => h.clock.pendingCount() === 1);
    h.clock.advance(1_000);
    await stopped;
    expect(h.hosts[0]!.signals).toEqual(["SIGTERM", "SIGKILL"]);
  });

  it("stops watching and stops the host; later changes start nothing", async () => {
    const h = harness();
    await h.supervisor.stop();
    expect(h.closed()).toBe(true);
    expect(h.hosts[0]!.signals).toEqual(["SIGTERM"]);
    h.emit("src/agents/a.ts");
    h.clock.advance(1_000);
    expect(h.hosts).toHaveLength(1);
    await h.supervisor.stop();
  });
});

describe("isWatchedPath", () => {
  it("watches module, JSON and Markdown files outside ignored directories", () => {
    const watched = (relativePath: string, ignore?: string[]) =>
      isWatchedPath({ relativePath, ...(ignore !== undefined && { ignore }) });
    expect(watched("src/agents/a.ts")).toBe(true);
    expect(watched("promin.config.ts")).toBe(true);
    expect(watched("src/skills/review/SKILL.md")).toBe(true);
    expect(watched("package.json")).toBe(true);
    expect(watched(".promin/dev.db")).toBe(false);
    expect(watched(".git/HEAD")).toBe(false);
    expect(watched("node_modules/zod/index.js")).toBe(false);
    expect(watched("dist/index.js")).toBe(false);
    expect(watched("src/a.ts~")).toBe(false);
    expect(watched("data/dev.db-wal")).toBe(false);
    expect(watched("data/seed.json", ["data"])).toBe(false);
    expect(watched("database.ts", ["data"])).toBe(true);
  });
});
