// ---------------------------------------------------------------------------
// Ids of the per-tenant datasets operator feedback writes. The namespace is
// part of the id so a run can check a stored dataset belongs to its tenant.
// ---------------------------------------------------------------------------

import type { DatasetSpec } from "@promin/evals";

const FEEDBACK_PREFIX = "agent-feedback";
const REGRESSION_PREFIX = "agent-regression";

function datasetId(params: {
  prefix: string;
  namespaceId: string;
  agentId: string;
  resourceId: string;
}): string {
  const parts = [params.namespaceId, params.agentId, params.resourceId].map(encodeURIComponent);
  return [params.prefix, ...parts].join(":");
}

/** A stable dataset per tenant and agent, usable by a stored eval suite. */
export function feedbackDatasetId(
  namespaceId: string,
  agentId: string,
  resourceId: string,
): string {
  return datasetId({ prefix: FEEDBACK_PREFIX, namespaceId, agentId, resourceId });
}

export function regressionDatasetId(
  namespaceId: string,
  agentId: string,
  resourceId: string,
): string {
  return datasetId({ prefix: REGRESSION_PREFIX, namespaceId, agentId, resourceId });
}

/**
 * The namespace a feedback / regression dataset id belongs to, or null for
 * any other id (operator-managed datasets are not tenant-bound).
 */
export function feedbackDatasetNamespace(id: string): string | null {
  const [prefix, namespace] = id.split(":");
  if ((prefix !== FEEDBACK_PREFIX && prefix !== REGRESSION_PREFIX) || namespace === undefined) {
    return null;
  }
  try {
    return decodeURIComponent(namespace);
  } catch {
    return "";
  }
}

/** The window each side of a week-over-week rate comparison covers. */
export const RATE_ALERT_WINDOW_MS = 7 * 86_400_000;
/** Fewest samples each window needs before a rise counts. */
export const RATE_ALERT_MIN_COUNT = 5;
/** Smallest rise of a bad-outcome rate (0..1) that raises an alert. */
export const RATE_ALERT_RISE = 0.2;

/** A bad-outcome rate over one window: negative ratings, failing live scores. */
export interface WindowRate {
  readonly count: number;
  readonly rate: number;
}

/**
 * Whether a bad-outcome rate rose enough over the previous window to alert
 * on: both windows have `RATE_ALERT_MIN_COUNT` samples and the rate rose by
 * `RATE_ALERT_RISE` or more. Shared by the operator feedback trend
 * (negative ratings) and live scores (failing scores).
 */
export function rateRose(params: { recent: WindowRate; previous: WindowRate }): boolean {
  const { recent, previous } = params;
  return (
    recent.count >= RATE_ALERT_MIN_COUNT &&
    previous.count >= RATE_ALERT_MIN_COUNT &&
    recent.rate - previous.rate >= RATE_ALERT_RISE
  );
}

/**
 * Whether a suite reads a feedback dataset of a namespace other than the
 * one its run executes in. Such a run would replay another tenant's user
 * content, so it is refused.
 */
export function readsForeignFeedback(params: {
  dataset: DatasetSpec;
  namespaceId: string;
}): boolean {
  if (params.dataset.kind !== "stored") return false;
  const namespace = feedbackDatasetNamespace(params.dataset.datasetId);
  return namespace !== null && namespace !== params.namespaceId;
}
