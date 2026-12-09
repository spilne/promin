// Runs the conformance suite against an S3-compatible server (adobe/s3mock)
// in a testcontainer, through Bun's built-in S3 client.

import { afterAll, beforeAll, describe, expect, it, setDefaultTimeout } from "bun:test";
import { S3Client } from "bun";
import { GenericContainer, Wait, type StartedTestContainer } from "testcontainers";
import { blobStoreTestSuite } from "../blob-store-test-suite.ts";
import { S3BlobStore } from "../s3-blob-store.ts";

const S3_IMAGE = "adobe/s3mock:5.2.3";
const BUCKET = "promin-blobs";
const STARTUP_TIMEOUT_MS = 180_000;

setDefaultTimeout(30_000);

describe("S3BlobStore", () => {
  let container: StartedTestContainer | undefined;
  let client: S3Client | undefined;

  beforeAll(async () => {
    container = await new GenericContainer(S3_IMAGE)
      .withEnvironment({ COM_ADOBE_TESTING_S3MOCK_STORE_INITIAL_BUCKETS: BUCKET })
      .withExposedPorts(9090)
      .withWaitStrategy(Wait.forLogMessage(/Started S3MockApplication/))
      .withStartupTimeout(STARTUP_TIMEOUT_MS)
      .start();
    client = new S3Client({
      bucket: BUCKET,
      endpoint: `http://${container.getHost()}:${container.getMappedPort(9090)}`,
      accessKeyId: "test",
      secretAccessKey: "test",
      region: "us-east-1",
    });
  }, STARTUP_TIMEOUT_MS);

  afterAll(async () => {
    await container?.stop();
  });

  const store = (prefix: string) => {
    if (!client) throw new Error("S3 container not started");
    return new S3BlobStore({ client, prefix });
  };

  // Each test gets its own key prefix, so the shared bucket starts empty.
  blobStoreTestSuite({
    name: "S3BlobStore",
    factory: () => store(`t-${crypto.randomUUID()}/`),
  });

  it("stores the media type as the object's Content-Type", async () => {
    const prefix = `ct-${crypto.randomUUID()}/`;
    const info = await store(prefix).put({
      scope: "acme",
      data: new Uint8Array([137, 80, 78, 71]),
      mediaType: "image/png",
    });
    const stat = await client!.file(`${prefix}acme/${info.ref}`).stat();
    expect(stat.type.startsWith("image/png")).toBe(true);
  });
});
