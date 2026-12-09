// ---------------------------------------------------------------------------
// The startup banner: where the host listens and what it discovered.
// ---------------------------------------------------------------------------

import path from "node:path";
import type { HostMode, ProjectSummary } from "../host/project-host.ts";

function list(items: ReadonlyArray<string>): string {
  return items.length === 0 ? "(none)" : items.join(", ");
}

/** An "Attachments" row when attachments live outside the database. */
function attachmentRows(params: {
  readonly blobs: { readonly kind: string; readonly location: string } | undefined;
  readonly storageKind: string;
}): Array<[string, string]> {
  const { blobs } = params;
  if (blobs === undefined || blobs.kind === params.storageKind) return [];
  return [["Attachments", `${blobs.kind} (${blobs.location})`]];
}

/** The banner `promin dev` and `promin start` print once the host serves. */
export function formatBanner(params: {
  readonly mode: HostMode;
  readonly name: string;
  readonly root: string;
  readonly url: string;
  readonly dashboard: boolean;
  readonly storage: { readonly kind: "sqlite" | "postgres"; readonly location: string };
  /** Where chat attachments live, when not in the database above. */
  readonly blobs?: { readonly kind: string; readonly location: string };
  readonly summary: ProjectSummary;
  /** Restarts so far (`promin dev`); 0 on the first boot. */
  readonly generation?: number;
}): string {
  const { summary, storage } = params;
  const location =
    storage.kind === "sqlite" ? path.relative(params.root, storage.location) : storage.location;
  const reloaded = (params.generation ?? 0) > 0 ? ` (reloaded #${params.generation})` : "";
  const rows: Array<[string, string]> = [
    ["Local", params.url],
    [
      "Dashboard",
      params.dashboard
        ? `${params.url}/`
        : "not built (in the promin repo: bun run build:ui) — the API still serves",
    ],
    ["Storage", `${storage.kind} (${location})`],
    ...attachmentRows({ blobs: params.blobs, storageKind: storage.kind }),
    ["Agents", list(summary.agents)],
    ["Tools", list(summary.tools)],
    ["Skills", list(summary.skills)],
    ["Workflows", list(summary.workflows)],
    ["Eval suites", list(summary.evalSuites)],
    ["Models", list(summary.models)],
  ];
  const width = Math.max(...rows.map(([label]) => label.length)) + 2;
  return [
    `promin ${params.mode} · ${params.name}${reloaded}`,
    ...rows.map(([label, value]) => `  ${`${label}:`.padEnd(width)}${value}`),
  ].join("\n");
}
