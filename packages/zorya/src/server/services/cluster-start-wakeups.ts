// ---------------------------------------------------------------------------
// ClusterStartWakeups — carries "these starts need a worker" between Zorya
// instances over a cluster's wake channel (`Wakeups`, e.g. `PgWakeups`:
// LISTEN/NOTIFY), on the `"starts"` topic.
//
// `WorkerWakeups` publishes the starts its own workers cannot take (none
// has room, or they are still unclaimed at the follow-up); every other
// instance hears them and wakes its workers with room. A message carries
// (workflow name, version, count) groups and the sender's instance id, so
// an instance skips its own. Groups are packed into as few messages as fit
// `MAX_MESSAGE_BYTES` (NOTIFY payloads are capped at 8000 bytes; `PgWakeups`
// drops a key over 4000). A wake without a key (the channel reconnected)
// names no starts and is ignored: the workers' polls cover what was missed.
// ---------------------------------------------------------------------------

import type { Wakeups } from "@promin/workflow/distributed";
import type { RemoteStartGroup, RemoteStartWakeups } from "./worker-wakeups.ts";

/** Largest message published, in bytes of its JSON. */
export const MAX_MESSAGE_BYTES = 3_800;

/** A message on the `"starts"` topic: sender id and `[name, version, count]` groups. */
interface StartsMessage {
  readonly i: string;
  readonly g: ReadonlyArray<readonly [string, string, number]>;
}

export interface ClusterStartWakeupsConfig {
  /** The cluster's wake channel, shared by every instance. */
  readonly wakeups: Wakeups;
  /** This instance's id (`ZoryaCluster.instanceId`): its own messages are skipped. */
  readonly instanceId: string;
  /** Starts another instance published. */
  readonly onStarts: (groups: readonly RemoteStartGroup[]) => void;
  /** A failed publish or a malformed message. Default: ignored. */
  readonly onError?: (error: unknown) => void;
}

export class ClusterStartWakeups implements RemoteStartWakeups {
  private readonly wakeups: Wakeups;
  private readonly instanceId: string;
  private readonly onError: (error: unknown) => void;
  private readonly onStarts: (groups: readonly RemoteStartGroup[]) => void;
  private unsubscribe?: () => void;

  constructor(config: ClusterStartWakeupsConfig) {
    this.wakeups = config.wakeups;
    this.instanceId = config.instanceId;
    this.onStarts = config.onStarts;
    this.onError = config.onError ?? (() => {});
  }

  /** Start hearing other instances (the channel may open a connection now). Idempotent. */
  start(): void {
    this.unsubscribe ??= this.wakeups.onWake({
      topic: "starts",
      handler: (key) => {
        if (key === undefined) return;
        const groups = this.parse(key);
        if (groups && groups.length > 0) this.onStarts(groups);
      },
    });
  }

  publish(groups: readonly RemoteStartGroup[]): void {
    for (const key of this.pack(groups)) {
      try {
        const sent = this.wakeups.notify({ topic: "starts", key });
        if (sent) sent.catch((error: unknown) => this.onError(error));
      } catch (error) {
        this.onError(error);
      }
    }
  }

  /** Stop hearing other instances. Idempotent. */
  stop(): void {
    this.unsubscribe?.();
    this.unsubscribe = undefined;
  }

  /** `groups` as message keys of at most `MAX_MESSAGE_BYTES` each. */
  private pack(groups: readonly RemoteStartGroup[]): string[] {
    const keys: string[] = [];
    let batch: Array<readonly [string, string, number]> = [];
    const encode = (g: StartsMessage["g"]) => JSON.stringify({ i: this.instanceId, g });
    for (const group of groups) {
      if (!(group.count > 0)) continue;
      const entry = [group.workflowName, group.version ?? "", group.count] as const;
      if (Buffer.byteLength(encode([entry])) > MAX_MESSAGE_BYTES) continue; // a name too long to send
      if (batch.length > 0 && Buffer.byteLength(encode([...batch, entry])) > MAX_MESSAGE_BYTES) {
        keys.push(encode(batch));
        batch = [];
      }
      batch.push(entry);
    }
    if (batch.length > 0) keys.push(encode(batch));
    return keys;
  }

  /** The groups of another instance's message; `undefined` for one of ours or a malformed one. */
  private parse(key: string): RemoteStartGroup[] | undefined {
    let message: unknown;
    try {
      message = JSON.parse(key);
    } catch (error) {
      this.onError(error);
      return undefined;
    }
    if (typeof message !== "object" || message === null) return undefined;
    const { i, g } = message as Partial<StartsMessage>;
    if (i === this.instanceId || !Array.isArray(g)) return undefined;
    const groups: RemoteStartGroup[] = [];
    for (const entry of g) {
      if (!Array.isArray(entry)) continue;
      const [workflowName, version, count] = entry as unknown[];
      if (typeof workflowName !== "string" || typeof version !== "string") continue;
      if (typeof count !== "number" || !Number.isInteger(count) || count <= 0) continue;
      groups.push({ workflowName, ...(version !== "" && { version }), count });
    }
    return groups;
  }
}
