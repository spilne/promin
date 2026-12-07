// ---------------------------------------------------------------------------
// Who reconciles a scanned folder when several instances run.
//
// Every instance scans its recipes, skills and fragments once at start, so
// it serves them from its first request. After that, in a cluster, one
// instance at a time keeps reconciling the folder into the shared registry
// (leader lease `zorya/<key>`): the others would only repeat its reads, and
// two instances that briefly see different files (a rolling deploy, a
// network filesystem catching up) would otherwise take turns promoting
// their own view. Without a cluster this process always scans.
// ---------------------------------------------------------------------------

import { leaderElectionFor, type ZoryaCluster } from "./workflows/cluster.ts";

const DEFAULT_SCAN_INTERVAL_MS = 5_000;

export interface ScanLeadership {
  /** For the scan loop's `shouldScan`; absent when this process always scans. */
  readonly shouldScan?: () => Promise<boolean>;
  /** Give the leadership up (on stop), so a peer takes over at once. */
  release(): Promise<void>;
}

export function scanLeadershipFor(params: {
  readonly cluster: ZoryaCluster | undefined;
  /** Names the lease: `agent-scan`, `skill-scan`, `fragment-scan`. */
  readonly key: string;
  readonly intervalMs: number | undefined;
}): ScanLeadership {
  if (!params.cluster) return { release: async () => {} };
  const election = leaderElectionFor({
    cluster: params.cluster,
    key: params.key,
    intervalMs: params.intervalMs ?? DEFAULT_SCAN_INTERVAL_MS,
  });
  let leading = false;
  return {
    shouldScan: async () => {
      leading = await election.tryAcquire();
      return leading;
    },
    release: async () => {
      if (!leading) return;
      leading = false;
      await election.release().catch(() => {});
    },
  };
}
