import { SystemWallClock, type WallClock } from "@promin/workflow";
import { SlackApiError, isRecord, type SlackClient } from "./slack-client.ts";
import { parseSlackPayload, type SlackInbound } from "./slack-inbound.ts";

const MAX_RECONNECT_DELAY_MS = 30_000;

/** The part of a WebSocket the connection uses. */
export interface SlackWebSocket {
  send(data: string): void;
  close(): void;
  onmessage: ((event: { data: unknown }) => void) | null;
  onclose: (() => void) | null;
}

export interface SlackSocketConfig {
  /** A client with the app-level token (`xapp-`, scope `connections:write`). */
  readonly client: SlackClient;
  /**
   * Store the event, then return: Slack gets its receipt only after this
   * resolves, and sends the event again when it does not within 3 seconds.
   */
  readonly onInbound: (inbound: SlackInbound) => Promise<void>;
  readonly onError?: (error: unknown) => void;
  readonly connect?: (url: string) => SlackWebSocket;
  readonly clock?: WallClock;
}

/**
 * Receives events over a connection the app opens itself (Socket Mode), so a
 * cluster needs no public address. Several replicas may each hold one: Slack
 * sends every event to one of them.
 */
export class SlackSocket {
  private readonly config: SlackSocketConfig;
  private readonly clock: WallClock;
  private readonly sockets = new Set<SlackWebSocket>();
  private readonly handling = new Set<Promise<void>>();
  private current: SlackWebSocket | undefined;
  private failures = 0;
  private stopped = false;
  private retry: { clear(): void } | undefined;

  constructor(config: SlackSocketConfig) {
    this.config = config;
    this.clock = config.clock ?? SystemWallClock;
  }

  /** Whether Slack confirmed the current connection. */
  get connected(): boolean {
    return this.current !== undefined;
  }

  /** Connects, and keeps reconnecting. Fails only when Slack refuses the token. */
  async start(): Promise<void> {
    try {
      await this.open();
    } catch (error) {
      if (error instanceof SlackApiError && !error.code.startsWith("http_5")) throw error;
      this.reconnect(error);
    }
  }

  /** Stops receiving, and waits for events that are being stored. */
  async stop(): Promise<void> {
    this.stopped = true;
    this.retry?.clear();
    this.current = undefined;
    await Promise.allSettled(this.handling);
    for (const socket of this.sockets) socket.close();
  }

  private async open(): Promise<void> {
    const { url } = await this.config.client.call({ method: "apps.connections.open" });
    if (typeof url !== "string") throw new Error("Slack returned no Socket Mode URL");
    if (this.stopped) return;
    const socket = (this.config.connect ?? connectWebSocket)(url);
    this.sockets.add(socket);
    let replaced = false;
    const replace = (reason?: unknown) => {
      if (replaced) return;
      replaced = true;
      if (this.current === socket) this.current = undefined;
      this.reconnect(reason);
    };
    socket.onclose = () => {
      this.sockets.delete(socket);
      replace();
    };
    socket.onmessage = ({ data }) => {
      const message = parseJson(data);
      if (!isRecord(message)) return;
      if (message["type"] === "hello") {
        this.failures = 0;
        this.current = socket;
      } else if (message["type"] === "disconnect") {
        // Slack closes this socket soon and may still use it until then.
        replace();
      } else if (typeof message["envelope_id"] === "string") {
        const work = this.receive({
          socket,
          envelopeId: message["envelope_id"],
          payload: message["payload"],
        }).finally(() => this.handling.delete(work));
        this.handling.add(work);
      }
    };
  }

  private async receive(params: {
    readonly socket: SlackWebSocket;
    readonly envelopeId: string;
    readonly payload: unknown;
  }): Promise<void> {
    try {
      const inbound = parseSlackPayload(params.payload);
      if (inbound) await this.config.onInbound(inbound);
      params.socket.send(JSON.stringify({ envelope_id: params.envelopeId }));
    } catch (error) {
      // No receipt: Slack delivers the event again.
      this.config.onError?.(error);
    }
  }

  private reconnect(error?: unknown): void {
    if (error !== undefined) this.config.onError?.(error);
    if (this.stopped) return;
    const delay =
      this.failures === 0 ? 0 : Math.min(MAX_RECONNECT_DELAY_MS, 500 * 2 ** this.failures);
    this.failures++;
    this.retry = this.clock.setTimeout(() => {
      this.open().catch((cause: unknown) => this.reconnect(cause));
    }, delay);
  }
}

function connectWebSocket(url: string): SlackWebSocket {
  const socket = new WebSocket(url);
  const adapter: SlackWebSocket = {
    send: (data) => socket.send(data),
    close: () => socket.close(),
    onmessage: null,
    onclose: null,
  };
  socket.addEventListener("message", (event) => adapter.onmessage?.({ data: event.data }));
  socket.addEventListener("close", () => adapter.onclose?.());
  return adapter;
}

function parseJson(data: unknown): unknown {
  try {
    return JSON.parse(String(data));
  } catch {
    return undefined;
  }
}
