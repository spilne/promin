import { describe, expect, it } from "bun:test";
import { InMemoryBlobStore } from "@promin/workflow";
import { AgentFiles, FileTooLargeError, mediaTypeOf, safeFileName } from "../agent-files.ts";
import { agentFileStoreTestSuite } from "../agent-file-store-test-suite.ts";
import { InMemoryAgentFileStore } from "../in-memory-agent-file-store.ts";

agentFileStoreTestSuite(() => new InMemoryAgentFileStore());

const thread = { namespaceId: "n", threadId: "t" };
const bytes = (text: string) => new TextEncoder().encode(text);
const make = (maxFileBytes?: number) =>
  new AgentFiles({
    store: new InMemoryAgentFileStore(),
    blobs: new InMemoryBlobStore(),
    chunkBytes: 4,
    ...(maxFileBytes && { maxFileBytes }),
  });

async function contentOf(params: { files: AgentFiles; name: string }) {
  const file = (await params.files.get({ thread, name: params.name }))!;
  const parts = await Array.fromAsync(params.files.read({ namespaceId: "n", file }));
  return { sizes: parts.map((part) => part.length), text: Buffer.concat(parts).toString() };
}

describe("AgentFiles", () => {
  it("stores the same pieces however the content arrives", async () => {
    const files = make();
    const whole = await files.save({ thread, name: "a.txt", content: [bytes("0123456789")] });
    const pieces = ["0", "123", "", "45678", "9"].map(bytes);
    const cut = await files.save({ thread, name: "b.txt", content: pieces });
    expect(cut.chunks).toEqual(whole.chunks);
    expect(whole).toMatchObject({ size: 10, mediaType: "text/plain" });
    expect(await contentOf({ files, name: "b.txt" })).toEqual({
      sizes: [4, 4, 2],
      text: "0123456789",
    });
    await files.save({ thread, name: "empty", content: [] });
    expect(await contentOf({ files, name: "empty" })).toEqual({ sizes: [], text: "" });
  });

  it("does not list a file that is too large or was cut off", async () => {
    const files = make(8);
    const large = files.save({ thread, name: "a.txt", content: [bytes("123456789")] });
    await expect(large).rejects.toBeInstanceOf(FileTooLargeError);
    async function* broken() {
      yield bytes("1234");
      throw new Error("connection lost");
    }
    const cut = files.save({ thread, name: "b.txt", content: broken() });
    await expect(cut).rejects.toThrow("connection lost");
    expect(await files.list({ thread })).toEqual([]);
  });

  it("can number a name that is taken", async () => {
    const files = make();
    const names: string[] = [];
    for (const text of ["1", "2", "3"]) {
      const content = [bytes(text)];
      names.push(
        (await files.save({ thread, name: "x/data.csv", content, keepExisting: true })).name,
      );
    }
    expect(names).toEqual(["data.csv", "data-2.csv", "data-3.csv"]);
    expect((await contentOf({ files, name: "data.csv" })).text).toBe("1");
  });

  it("makes names safe", () => {
    expect(safeFileName("../../etc/passwd")).toBe("passwd");
    expect(safeFileName("-rf $(x).mp4")).toBe("rf _(x).mp4");
    expect(safeFileName("Звіт 1.pdf")).toBe("Звіт 1.pdf");
    expect(safeFileName("...")).toBe("file");
    expect(safeFileName(`${"a".repeat(300)}.mp4`)).toHaveLength(120);
    expect(mediaTypeOf("A.MP4")).toBe("video/mp4");
    expect(mediaTypeOf("noending")).toBe("application/octet-stream");
  });
});
