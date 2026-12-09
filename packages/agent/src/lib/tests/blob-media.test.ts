import { describe, expect, it } from "bun:test";
import { InMemoryBlobStore } from "@promin/workflow";
import {
  BlobBytesCache,
  blobResolvingLLM,
  offloadInlineMedia,
  resolveBlobMedia,
} from "../blob-media.ts";
import type { ContentPart } from "../content-part.ts";
import { filePart, imagePart, textPart } from "../content-text.ts";
import type { LLMChatParams, LLMProvider } from "../llm-provider.ts";
import type { Message } from "../message.ts";
import { UnsupportedContentError, assertMediaSupported } from "../adapters/content-support.ts";

const PDF = Buffer.from("%PDF-1.7 fake").toString("base64");

describe("offloadInlineMedia", () => {
  it("moves inline parts into the store and keeps the rest", async () => {
    const blobs = new InMemoryBlobStore();
    const content: ContentPart[] = [
      textPart("read this"),
      filePart({ data: PDF, mediaType: "application/pdf", filename: "a.pdf" }),
      imagePart({ url: "https://example.com/x.png" }),
    ];
    const out = (await offloadInlineMedia({
      content,
      blobs,
      scope: "s",
      minBytes: 0,
    })) as ContentPart[];
    expect(out[0]).toEqual(content[0]!);
    expect(out[2]).toEqual(content[2]!);
    expect(out[1]).toMatchObject({
      type: "file",
      filename: "a.pdf",
      source: { type: "blob", mediaType: "application/pdf", size: 13 },
    });
    expect((await blobs.list({ scope: "s" })).blobs).toHaveLength(1);
  });

  it("returns the same content when nothing qualifies", async () => {
    const blobs = new InMemoryBlobStore();
    const content: ContentPart[] = [filePart({ data: PDF, mediaType: "application/pdf" })];
    expect(await offloadInlineMedia({ content, blobs })).toBe(content);
    expect(await offloadInlineMedia({ content: "plain", blobs })).toBe("plain");
  });

  it("gives the same refs for the same bytes", async () => {
    const blobs = new InMemoryBlobStore();
    const content: ContentPart[] = [filePart({ data: PDF, mediaType: "application/pdf" })];
    const a = await offloadInlineMedia({ content, blobs, minBytes: 0 });
    const b = await offloadInlineMedia({ content, blobs, minBytes: 0 });
    expect(a).toEqual(b);
  });
});

describe("resolveBlobMedia", () => {
  it("round-trips offloaded content back to the original", async () => {
    const blobs = new InMemoryBlobStore();
    const content: ContentPart[] = [
      textPart("look"),
      imagePart({ data: PDF, mediaType: "image/png", alt: "x" }),
    ];
    const offloaded = await offloadInlineMedia({ content, blobs, scope: "s", minBytes: 0 });
    const messages: Message[] = [
      { role: "system", content: "sys" },
      { role: "user", content: offloaded },
    ];
    const resolved = await resolveBlobMedia({ messages, blobs, scope: "s" });
    expect(resolved).toEqual([messages[0]!, { role: "user", content }]);
    // Another scope cannot read it.
    const other = await resolveBlobMedia({ messages, blobs, scope: "t" });
    expect((other[1]!.content as ContentPart[])[1]).toEqual(textPart("[image unavailable: x]"));
  });

  it("returns the same array when no message holds a blob", async () => {
    const messages: Message[] = [{ role: "user", content: "hi" }];
    expect(await resolveBlobMedia({ messages, blobs: new InMemoryBlobStore() })).toBe(messages);
  });

  it("reads each blob once through the cache", async () => {
    const blobs = new InMemoryBlobStore();
    let gets = 0;
    const counting = Object.assign(Object.create(blobs) as InMemoryBlobStore, {
      get: (p: { scope?: string; ref: string }) => {
        gets += 1;
        return blobs.get(p);
      },
    });
    const content = await offloadInlineMedia({
      content: [filePart({ data: PDF, mediaType: "application/pdf" })],
      blobs,
      minBytes: 0,
    });
    const cache = new BlobBytesCache();
    const messages: Message[] = [{ role: "user", content }];
    await resolveBlobMedia({ messages, blobs: counting, cache });
    await resolveBlobMedia({ messages, blobs: counting, cache });
    expect(gets).toBe(1);
  });
});

describe("BlobBytesCache", () => {
  it("evicts least recently used entries past its budget", () => {
    const cache = new BlobBytesCache({ maxBytes: 10 });
    cache.set({ key: "a", base64: "aaaa" });
    cache.set({ key: "b", base64: "bbbb" });
    cache.get("a");
    cache.set({ key: "c", base64: "cccc" });
    expect(cache.get("a")).toBe("aaaa");
    expect(cache.get("b")).toBeUndefined();
    expect(cache.get("c")).toBe("cccc");
    cache.set({ key: "huge", base64: "x".repeat(11) });
    expect(cache.get("huge")).toBeUndefined();
  });
});

describe("blobResolvingLLM", () => {
  it("resolves blob parts for chat and chatStream, and keeps chatStream optional", async () => {
    const blobs = new InMemoryBlobStore();
    const content = await offloadInlineMedia({
      content: [imagePart({ data: PDF, mediaType: "image/png" })],
      blobs,
      scope: "s",
      minBytes: 0,
    });
    const seen: LLMChatParams[] = [];
    const inner: LLMProvider = {
      chat: async (p) => {
        seen.push(p);
        return { content: "ok", finishReason: "stop" };
      },
      async *chatStream(p) {
        seen.push(p);
        yield { delta: "ok" };
      },
    };
    const llm = blobResolvingLLM({ llm: inner, blobs, scope: "s" });
    await llm.chat({ messages: [{ role: "user", content }] });
    for await (const _ of llm.chatStream!({ messages: [{ role: "user", content }] })) void _;
    for (const p of seen) {
      const part = (p.messages[0]!.content as ContentPart[])[0]!;
      expect(part).toEqual(imagePart({ data: PDF, mediaType: "image/png" }));
    }
    expect(blobResolvingLLM({ llm: { chat: inner.chat }, blobs }).chatStream).toBeUndefined();
  });
});

describe("adapters and blob sources", () => {
  it("refuses an unresolved blob part", () => {
    const part = imagePart({
      blob: { ref: `sha256-${"0".repeat(64)}`, mediaType: "image/png" },
    });
    expect(() =>
      assertMediaSupported({
        provider: "test",
        support: { image: { base64: true, url: true } },
        part,
      }),
    ).toThrow(UnsupportedContentError);
  });
});
