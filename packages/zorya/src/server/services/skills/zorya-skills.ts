// ---------------------------------------------------------------------------
// ZoryaSkills — owns the SkillRegistry + an optional folder scan loop.
// Sibling of ZoryaAgents. The server config expects this object when skills
// functionality is enabled; it backs the /api/skills CRUD routes, the
// /api/agents/_catalog/skills picker source, and (via its `registry`) the
// agent resolver's catalog injection.
// ---------------------------------------------------------------------------

import type { ScanLoopHandle, ScanLoopTick, SkillRegistry } from "@promin/agent";
import { FILE_SOURCE, listAllVersioned, startSkillScanLoop } from "@promin/agent";
import { scanLeadershipFor, type ScanLeadership } from "../scan-leadership.ts";
import type { ZoryaCluster } from "../workflows/cluster.ts";

export interface ZoryaSkillsScanConfig {
  /** Filesystem root to scan for skill manifests (.ts modules or SKILL.md). */
  root: string;
  /** Poll interval in ms. Default 5000. */
  intervalMs?: number;
  /** Remove scanner-written entries whose file is gone (never operator-authored ones). Default false. */
  sync?: boolean;
  /**
   * Complete scans in a row an entry must be missing from before `sync`
   * removes it. Default 3: a folder listing that is briefly behind (a
   * network filesystem, a folder being replaced) deletes nothing.
   */
  syncAfterMisses?: number;
  /**
   * The operator vouches for every skill under `root` (first-party skills
   * in the host's own repo): they register as trusted. Default false —
   * new and edited skills need an operator's review before agents see them.
   */
  trusted?: boolean;
  /** Fired after each scan tick. */
  onTick?: (tick: ScanLoopTick) => void;
  /** A failed scan tick lands here. Default: console. */
  onError?: (err: unknown) => void;
}

export interface ZoryaSkillsConfig {
  registry: SkillRegistry;
  /** Filesystem hot-reload scan loop. Omit to disable. */
  scan?: ZoryaSkillsScanConfig;
}

export class ZoryaSkills {
  readonly registry: SkillRegistry;
  private readonly scanConfig?: ZoryaSkillsScanConfig;
  private scanHandle?: ScanLoopHandle<ScanLoopTick>;
  private cluster?: ZoryaCluster;
  private scanLeadership?: ScanLeadership;

  constructor(config: ZoryaSkillsConfig) {
    this.registry = config.registry;
    if (config.scan) this.scanConfig = config.scan;
  }

  /**
   * Ids whose active version a file scan wrote. Read from the registry, so
   * every replica agrees from boot.
   */
  async fileManagedIds(): Promise<string[]> {
    const managed = await listAllVersioned({ registry: this.registry, source: FILE_SOURCE });
    return managed.map((e) => e.id);
  }

  /**
   * Installed by a clustered ZoryaServer: after the scan at start, one
   * instance at a time keeps reconciling the folder (see `scanLeadershipFor`).
   */
  configureCluster(cluster: ZoryaCluster): void {
    this.cluster = cluster;
  }

  async start(): Promise<void> {
    if (this.scanHandle || !this.scanConfig) return;
    const leadership = scanLeadershipFor({
      cluster: this.cluster,
      key: "skill-scan",
      intervalMs: this.scanConfig.intervalMs,
    });
    this.scanLeadership = leadership;
    const userOnTick = this.scanConfig.onTick;
    this.scanHandle = startSkillScanLoop({
      registry: this.registry,
      root: this.scanConfig.root,
      ...(this.scanConfig.intervalMs !== undefined && { intervalMs: this.scanConfig.intervalMs }),
      ...(this.scanConfig.sync !== undefined && { sync: this.scanConfig.sync }),
      ...(this.scanConfig.syncAfterMisses !== undefined && {
        syncAfterMisses: this.scanConfig.syncAfterMisses,
      }),
      ...(leadership.shouldScan !== undefined && { shouldScan: leadership.shouldScan }),
      ...(this.scanConfig.onError !== undefined && { onError: this.scanConfig.onError }),
      ...(this.scanConfig.trusted !== undefined && { trusted: this.scanConfig.trusted }),
      ...(userOnTick !== undefined && { onTick: userOnTick }),
    });
    // Populate immediately so scanned skills are available right after boot
    // instead of after the first interval.
    await this.scanHandle.tick();
  }

  async stop(): Promise<void> {
    if (this.scanHandle) {
      this.scanHandle.stop();
      this.scanHandle = undefined;
    }
    await this.scanLeadership?.release();
    this.scanLeadership = undefined;
  }
}
