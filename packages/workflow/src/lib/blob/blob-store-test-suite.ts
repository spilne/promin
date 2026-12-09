// ---------------------------------------------------------------------------
// Portable `BlobStore` conformance suite. Every implementation (in-memory,
// file system, S3, SQLite, Postgres) must pass identically.
//
// Usage:
//   import { blobStoreTestSuite } from "@promin/workflow/testing";
//   blobStoreTestSuite({ name: "InMemoryBlobStore", factory: () => new InMemoryBlobStore() });
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { computeBlobRef, InvalidBlobInputError, type BlobStore } from "./blob-store.ts";

export interface BlobStoreTestSuiteOptions {
  /** Label of the `describe` block. */
  name: string;
  /** A store over empty storage. Called once per test. */
  factory: () => BlobStore | Promise<BlobStore>;
}

const bytes = (text: string) => new TextEncoder().encode(text);

export function blobStoreTestSuite(options: BlobStoreTestSuiteOptions): void {
  describe(`${options.name} (BlobStore conformance)`, () => {
    it("puts bytes under their SHA-256 ref and reads them back", async () => {
      const store = await options.factory();
      const data = bytes("hello blob");
      const info = await store.put({ data, mediaType: "text/plain" });
      expect(info.ref).toBe(await computeBlobRef(data));
      expect(info.ref).toMatch(/^sha256-[0-9a-f]{64}$/);
      expect(info.size).toBe(data.byteLength);
      expect(info.mediaType).toBe("text/plain");
      expect(typeof info.createdAt).toBe("number");

      const got = await store.get({ ref: info.ref });
      expect(got?.info).toEqual(info);
      expect(new TextDecoder().decode(got!.data)).toBe("hello blob");
      expect(await store.head({ ref: info.ref })).toEqual(info);
    });

    it("stores binary data byte for byte", async () => {
      const store = await options.factory();
      const data = new Uint8Array(256 * 1024);
      for (let i = 0; i < data.length; i++) data[i] = (i * 31 + 7) % 256;
      const info = await store.put({ data, mediaType: "application/octet-stream" });
      const got = await store.get({ ref: info.ref });
      expect(got?.data.byteLength).toBe(data.byteLength);
      expect(Buffer.from(got!.data).equals(Buffer.from(data))).toBe(true);
    });

    it("dedupes identical bytes and keeps the first put's info", async () => {
      const store = await options.factory();
      const first = await store.put({ data: bytes("same"), mediaType: "text/plain" });
      const second = await store.put({ data: bytes("same"), mediaType: "application/json" });
      expect(second).toEqual(first);
      expect((await store.list({})).blobs).toHaveLength(1);
    });

    it("returns null for an unknown ref and false when deleting it", async () => {
      const store = await options.factory();
      const ref = await computeBlobRef(bytes("never stored"));
      expect(await store.get({ ref })).toBeNull();
      expect(await store.head({ ref })).toBeNull();
      expect(await store.delete({ ref })).toBe(false);
    });

    it("deletes a blob", async () => {
      const store = await options.factory();
      const info = await store.put({ data: bytes("bye"), mediaType: "text/plain" });
      expect(await store.delete({ ref: info.ref })).toBe(true);
      expect(await store.get({ ref: info.ref })).toBeNull();
      expect(await store.head({ ref: info.ref })).toBeNull();
      expect(await store.delete({ ref: info.ref })).toBe(false);
      // Put again after delete: stored afresh.
      const again = await store.put({ data: bytes("bye"), mediaType: "text/plain" });
      expect((await store.get({ ref: again.ref }))?.data.byteLength).toBe(3);
    });

    it("keeps scopes apart", async () => {
      const store = await options.factory();
      const a = await store.put({
        scope: "tenant-a",
        data: bytes("secret"),
        mediaType: "text/plain",
      });
      expect(await store.get({ scope: "tenant-b", ref: a.ref })).toBeNull();
      expect(await store.head({ ref: a.ref })).toBeNull();
      expect(await store.delete({ scope: "tenant-b", ref: a.ref })).toBe(false);
      expect((await store.list({ scope: "tenant-b" })).blobs).toEqual([]);
      expect(await store.head({ scope: "tenant-a", ref: a.ref })).toEqual(a);

      // The same bytes in another scope are a separate blob.
      const b = await store.put({
        scope: "tenant-b",
        data: bytes("secret"),
        mediaType: "text/plain",
      });
      expect(b.ref).toBe(a.ref);
      expect(await store.delete({ scope: "tenant-b", ref: b.ref })).toBe(true);
      expect(await store.head({ scope: "tenant-a", ref: a.ref })).toEqual(a);
    });

    it("accepts scopes with any characters", async () => {
      const store = await options.factory();
      for (const scope of ["a/b", "../up", "ns:one two", "%2F", "é"]) {
        const info = await store.put({ scope, data: bytes(scope), mediaType: "text/plain" });
        expect((await store.list({ scope })).blobs.map((b) => b.ref)).toEqual([info.ref]);
      }
      expect((await store.list({ scope: "a" })).blobs).toEqual([]);
    });

    it("lists a scope's blobs in ref order, in pages", async () => {
      const store = await options.factory();
      const infos = [];
      for (let i = 0; i < 7; i++) {
        infos.push(await store.put({ data: bytes(`blob ${i}`), mediaType: "text/plain" }));
      }
      const refs = infos.map((i) => i.ref).sort();
      const seen: string[] = [];
      let after: string | undefined;
      let pages = 0;
      for (;;) {
        const page = await store.list({ limit: 3, ...(after !== undefined && { after }) });
        pages += 1;
        expect(page.blobs.length).toBeLessThanOrEqual(3);
        seen.push(...page.blobs.map((b) => b.ref));
        if (page.next === undefined) break;
        after = page.next;
      }
      expect(seen).toEqual(refs);
      expect(pages).toBe(3);
    });

    it("lists only blobs put before createdBefore", async () => {
      const store = await options.factory();
      const info = await store.put({ data: bytes("old"), mediaType: "text/plain" });
      expect((await store.list({ createdBefore: info.createdAt })).blobs).toEqual([]);
      expect((await store.list({ createdBefore: info.createdAt + 1 })).blobs).toEqual([info]);
    });

    it("rejects malformed refs and media types", async () => {
      const store = await options.factory();
      await expect(store.get({ ref: "../etc/passwd" })).rejects.toBeInstanceOf(
        InvalidBlobInputError,
      );
      await expect(store.head({ ref: "sha256-XYZ" })).rejects.toBeInstanceOf(InvalidBlobInputError);
      await expect(store.delete({ ref: "" })).rejects.toBeInstanceOf(InvalidBlobInputError);
      await expect(store.list({ after: "nope" })).rejects.toBeInstanceOf(InvalidBlobInputError);
      await expect(store.put({ data: bytes("x"), mediaType: "png" })).rejects.toBeInstanceOf(
        InvalidBlobInputError,
      );
    });

    it("stores an empty blob", async () => {
      const store = await options.factory();
      const info = await store.put({ data: new Uint8Array(0), mediaType: "text/plain" });
      expect(info.size).toBe(0);
      expect((await store.get({ ref: info.ref }))?.data.byteLength).toBe(0);
    });
  });
}
