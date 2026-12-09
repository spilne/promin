// ---------------------------------------------------------------------------
// Per-request correlation: the request id (`x-request-id`) and the route
// pattern the router matched, kept beside the `Request` object.
// ---------------------------------------------------------------------------

/** Header a request id is read from and echoed on. */
export const REQUEST_ID_HEADER = "x-request-id";

const REQUEST_ID_PATTERN = /^[A-Za-z0-9._:-]{1,128}$/;
const requestIds = new WeakMap<Request, string>();
const matchedRoutes = new WeakMap<Request, string>();

/**
 * The request's correlation id: a well-formed incoming `x-request-id`
 * (letters, digits, `._:-`, at most 128 characters), else a fresh UUID.
 * Stable for the request once assigned.
 */
export function assignRequestId(request: Request): string {
  const existing = requestIds.get(request);
  if (existing !== undefined) return existing;
  const incoming = request.headers.get(REQUEST_ID_HEADER);
  const id = incoming && REQUEST_ID_PATTERN.test(incoming) ? incoming : crypto.randomUUID();
  requestIds.set(request, id);
  return id;
}

/** The request id assigned to `request`, if any. */
export function requestIdOf(request: Request): string | undefined {
  return requestIds.get(request);
}

/** Record the route pattern (`/api/runs/:id`) the router matched. */
export function setMatchedRoute(params: {
  readonly request: Request;
  readonly route: string;
}): void {
  matchedRoutes.set(params.request, params.route);
}

/** The route pattern the router matched for `request`, if any. */
export function matchedRouteOf(request: Request): string | undefined {
  return matchedRoutes.get(request);
}
