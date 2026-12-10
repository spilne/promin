// ---------------------------------------------------------------------------
// RemoteWorkerRegistry — the WorkerRegistry conformance suite over the
// worker RPC (in-process Request objects, no TCP) against an in-memory
// registry, so every register / list parameter survives the wire.
// ---------------------------------------------------------------------------

import { describe } from "bun:test";
import { InMemoryWorkerRegistry } from "@promin/workflow/distributed";
import { workerRegistryConformance } from "@promin/workflow/testing";
import { createWorkerApiHandler } from "../worker-http-handler.ts";
import { RemoteWorkerRegistry } from "../remote-worker-registry.ts";

describe("RemoteWorkerRegistry conformance", () => {
  workerRegistryConformance({
    factory: async ({ clock }) => {
      const handler = createWorkerApiHandler({
        workerRegistry: new InMemoryWorkerRegistry({ clock }),
      });
      return new RemoteWorkerRegistry({ url: "http://test.local/rpc/worker", fetch: handler });
    },
  });
});
