// ---------------------------------------------------------------------------
// GET /metrics — the Prometheus text exposition of the observability
// registry. On the operator plane like `/api/metrics`: a scraper
// authenticates with an operator key (or a service account) holding
// `usage:read`.
// ---------------------------------------------------------------------------

import type { Router } from "../router.ts";
import {
  PROMETHEUS_METRICS_PATH,
  type ZoryaObservability,
} from "../observability/zorya-observability.ts";
import { PROMETHEUS_CONTENT_TYPE } from "../observability/prometheus-registry.ts";
import { orgTarget, protectedAccess } from "./route-security.ts";

export function mountObservability(params: {
  readonly router: Router;
  readonly observability: ZoryaObservability;
}): void {
  const registry = params.observability.prometheus;
  if (!registry) return;
  params.router.route({
    method: "GET",
    path: PROMETHEUS_METRICS_PATH,
    access: protectedAccess({
      resource: "usage",
      action: "read",
      target: orgTarget({ kind: "usage" }),
    }),
    handler: async () =>
      new Response(await registry.render(), {
        status: 200,
        headers: { "content-type": PROMETHEUS_CONTENT_TYPE },
      }),
  });
}
