import type { AgentInbox, InboxItem } from "./types.ts";

interface Row {
  item: InboxItem;
  readonly order: number;
  held: boolean;
  /** Order in which it was dealt with. */
  doneAt?: number;
}

/** Single-process inbox for tests and local runs. */
export class InMemoryAgentInbox implements AgentInbox {
  private readonly rows = new Map<string, Row>();
  private readonly stops = new Map<string, { threadId: string; order: number }>();
  private order = 0;

  async add(item: {
    id: string;
    threadId: string;
    payload: unknown;
    kind?: "event" | "notice";
  }): Promise<boolean> {
    if (this.rows.has(item.id)) return false;
    this.rows.set(item.id, {
      item: { kind: "event", ...item, attempts: 0, state: null },
      order: ++this.order,
      held: false,
    });
    return true;
  }

  async requestStop(params: { id: string; threadId: string }): Promise<void> {
    if (this.stops.has(params.id)) return;
    this.stops.set(params.id, { threadId: params.threadId, order: ++this.order });
  }

  async stopRequested(params: { id: string }): Promise<boolean> {
    const row = this.rows.get(params.id);
    if (!row) return false;
    return [...this.stops.values()].some(
      (stop) => stop.threadId === row.item.threadId && stop.order > row.order,
    );
  }

  async waitingThreads(params: { limit: number }): Promise<string[]> {
    const threads = new Set(this.open().map(({ item }) => item.threadId));
    return [...threads].slice(0, params.limit);
  }

  async next(params: { threadId: string }): Promise<InboxItem | null> {
    const row = this.open().find(({ item }) => item.threadId === params.threadId);
    if (!row) return null;
    row.item = { ...row.item, attempts: row.item.attempts + 1 };
    return row.item;
  }

  async saveState(params: { id: string; state: unknown }): Promise<void> {
    const row = this.rows.get(params.id);
    if (row) row.item = { ...row.item, state: params.state };
  }

  async hold(params: { id: string }): Promise<void> {
    const row = this.rows.get(params.id);
    if (row) row.held = true;
  }

  async releaseHeld(params: { threadId: string }): Promise<void> {
    for (const row of this.rows.values()) {
      if (row.item.threadId === params.threadId) row.held = false;
    }
  }

  async done(params: { id: string }): Promise<void> {
    const row = this.rows.get(params.id);
    if (row) row.doneAt ??= ++this.order;
  }

  async handled(params: { threadId: string; limit: number }): Promise<InboxItem[]> {
    return [...this.rows.values()]
      .filter(
        ({ item, doneAt }) =>
          doneAt !== undefined && item.kind === "event" && item.threadId === params.threadId,
      )
      .toSorted((a, b) => b.doneAt! - a.doneAt!)
      .slice(0, params.limit)
      .map(({ item }) => item);
  }

  private open(): Row[] {
    return [...this.rows.values()].filter(({ doneAt, held }) => doneAt === undefined && !held);
  }
}
