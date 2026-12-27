// ---------------------------------------------------------------------------
// In-process worker plane for tests: ZoryaWorker control sockets bridged
// straight into a ZoryaServer's worker-socket handlers (no port), and
// helpers that drive a FakeWallClock until a condition holds.
// ---------------------------------------------------------------------------

import { expect } from "bun:test";
import type { ServerWebSocket } from "bun";
import type { FakeWallClock } from "@promin/workflow";
import type { ZoryaServer } from "../../../server/server.ts";

/** Yield until the code under test has parked on clock timers (bounded by iterations). */
export async function settle(clock: FakeWallClock): Promise<void> {
  let last = -1;
  let stable = 0;
  for (let i = 0; i < 1_000 && stable < 5; i++) {
    await new Promise<void>((r) => setImmediate(r));
    const pending = clock.pendingCount();
    stable = pending > 0 && pending === last ? stable + 1 : 0;
    last = pending;
  }
}

/** Settle, then advance `stepMs`, until `done()` holds; resolves with the clock time spent. */
export async function driveUntil(params: {
  clock: FakeWallClock;
  done: () => boolean | Promise<boolean>;
  stepMs?: number;
  maxSteps?: number;
}): Promise<number> {
  const { clock, done, stepMs = 5, maxSteps = 4_000 } = params;
  const start = clock.currentTimeMs();
  for (let i = 0; i < maxSteps; i++) {
    await settle(clock);
    if (await done()) return clock.currentTimeMs() - start;
    clock.advance(stepMs);
  }
  expect(await done()).toBe(true);
  return clock.currentTimeMs() - start;
}

/**
 * A `WebSocket` class whose instances talk to `server.workerWs` through its
 * Bun handlers. `drop(message)` true loses a server → worker message.
 */
export function bridgedWebSocket(params: {
  server: ZoryaServer;
  drop?: (message: { kind: string }) => boolean;
}): typeof WebSocket {
  const handlers = params.server.workerWs.websocketHandlers();
  const deliver = (fn: () => void) => setImmediate(fn);
  class BridgedWebSocket extends EventTarget {
    static readonly CONNECTING = 0;
    static readonly OPEN = 1;
    static readonly CLOSING = 2;
    static readonly CLOSED = 3;
    readyState = 0;
    private readonly serverSide: ServerWebSocket<any>;
    constructor(_url: string) {
      super();
      this.serverSide = {
        data: { lastPongAt: 0 },
        send: (text: string) => {
          const msg = JSON.parse(text) as { kind: string };
          if (params.drop?.(msg)) return 0;
          deliver(() => this.dispatchEvent(new MessageEvent("message", { data: text })));
          return text.length;
        },
        close: () => this.shut(),
      } as unknown as ServerWebSocket<any>;
      deliver(() => {
        handlers.open?.(this.serverSide);
        this.readyState = 1;
        this.dispatchEvent(new Event("open"));
      });
    }
    send(text: string): void {
      handlers.message?.(this.serverSide, text);
    }
    close(): void {
      this.shut();
    }
    private shut(): void {
      if (this.readyState === 3) return;
      this.readyState = 3;
      handlers.close?.(this.serverSide, 1000, "");
      deliver(() => this.dispatchEvent(new Event("close")));
    }
  }
  return BridgedWebSocket as unknown as typeof WebSocket;
}
