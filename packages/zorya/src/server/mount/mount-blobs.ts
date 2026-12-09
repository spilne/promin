// ---------------------------------------------------------------------------
// Blob API (`routes/blobs.ts`): mounted only when the server has a
// `BlobStore`. Uploading needs the right to send a chat turn in the
// namespace, downloading the right to read a thread's messages there.
// ---------------------------------------------------------------------------

import type { BlobStore, NamespaceRegistry } from "@promin/workflow";
import type { Router } from "../router.ts";
import type { ScopeAuthorizer } from "../routes/agent-gateway-kit.ts";
import { downloadBlob, uploadBlob, type BlobRouteDeps } from "../routes/blobs.ts";
import { protectedAccess, queryNamespaceTarget } from "./route-security.ts";

export function mountBlobs(params: {
  readonly router: Router;
  readonly blobs: BlobStore;
  /** Registry the namespace of an upload is checked against. */
  readonly namespaces: NamespaceRegistry | undefined;
  /** The agents service's scope authorizer, applied to the namespace a request names. */
  readonly authorizeScope: ScopeAuthorizer | undefined;
}): void {
  const deps: BlobRouteDeps = {
    blobs: params.blobs,
    ...(params.namespaces !== undefined && { namespaces: params.namespaces }),
    ...(params.authorizeScope !== undefined && { authorizeScope: params.authorizeScope }),
  };
  const target = queryNamespaceTarget({ kind: "thread" });
  params.router.route({
    method: "POST",
    path: "/api/blobs",
    access: protectedAccess({ resource: "thread", action: "send", target }),
    handler: uploadBlob(deps),
  });
  const download = downloadBlob(deps);
  for (const method of ["GET", "HEAD"]) {
    params.router.route({
      method,
      path: "/api/blobs/:ref",
      access: protectedAccess({ resource: "thread", action: "read", target }),
      handler: download,
    });
  }
}
