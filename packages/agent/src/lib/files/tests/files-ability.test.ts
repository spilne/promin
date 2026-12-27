import { describe, expect, it } from "bun:test";
import { InMemoryBlobStore } from "@promin/workflow";
import { resolveBlobMedia } from "../../blob-media.ts";
import { executeToolCall } from "../../agent-shared.ts";
import { AgentFiles } from "../agent-files.ts";
import { createFilesAbility } from "../files-ability.ts";
import { readImageInfo } from "../image-info.ts";
import { InMemoryAgentFileStore } from "../in-memory-agent-file-store.ts";

const thread = { namespaceId: "n", threadId: "t" };

function png(width: number, height: number, size = 40): Uint8Array {
  const bytes = Buffer.alloc(size);
  bytes.write("\x89PNG\r\n\x1a\n", 0, "latin1");
  bytes.write("IHDR", 12, "latin1");
  bytes.writeUInt32BE(width, 16);
  bytes.writeUInt32BE(height, 20);
  return bytes;
}

function setup() {
  const blobs = new InMemoryBlobStore();
  const files = new AgentFiles({ store: new InMemoryAgentFileStore(), blobs });
  const tool = createFilesAbility({ files }).tools!.find(({ name }) => name === "view_file")!;
  const view = (name: string) =>
    executeToolCall({ call: { id: "c", name: "view_file", input: { name } }, tool, scope: thread });
  return { blobs, files, view };
}

describe("view_file", () => {
  it("gives the model the picture, by its real type", async () => {
    const { blobs, files, view } = setup();
    await files.save({ thread, name: "cat.jpg", content: [png(640, 360)] });
    const result = await view("cat.jpg");
    expect(result).toMatchObject({ content: "cat.jpg, 640x360 pixels:" });
    expect(result.media![0]!.source).toMatchObject({ type: "blob", mediaType: "image/png" });

    const [shown] = await resolveBlobMedia({ messages: [result], blobs, scope: "n" });
    const data = Buffer.from(png(640, 360)).toString("base64");
    expect(shown).toMatchObject({ media: [{ source: { type: "base64", data } }] });
    const [gone] = await resolveBlobMedia({ messages: [result], blobs, scope: "other" });
    expect(gone).toMatchObject({ media: [] });
    expect(gone!.content).toContain("[image unavailable: cat.jpg]");
  });

  it("refuses what a provider would refuse", async () => {
    const { files, view } = setup();
    await files.save({ thread, name: "wide.png", content: [png(4000, 10)] });
    await files.save({ thread, name: "heavy.png", content: [png(10, 10, 1_000_001)] });
    await files.save({ thread, name: "fake.png", content: [Buffer.from("not a picture")] });
    await files.save({ thread, name: "empty.png", content: [] });
    for (const name of ["wide.png", "heavy.png", "fake.png", "empty.png", "missing.png"]) {
      const result = await view(name);
      expect(result).toMatchObject({ isError: true });
      expect(result.media).toBeUndefined();
    }
  });
});

describe("readImageInfo", () => {
  // Red pictures of 6x4 pixels, written by ImageMagick.
  const samples = [
    {
      mediaType: "image/png",
      data: "iVBORw0KGgoAAAANSUhEUgAAAAYAAAAEAQMAAACXytwAAAAAA1BMVEX/AAAZ4gk3AAAAC0lEQVQI12NggAAAAAgAAS8g3TEAAAAASUVORK5CYII=",
    },
    {
      mediaType: "image/jpeg",
      data: "/9j/4AAQSkZJRgABAQAAAQABAAD/2wBDAAMCAgICAgMCAgIDAwMDBAYEBAQEBAgGBgUGCQgKCgkICQkKDA8MCgsOCwkJDRENDg8QEBEQCgwSExIQEw8QEBD/2wBDAQMDAwQDBAgEBAgQCwkLEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBD/wAARCAAEAAYDAREAAhEBAxEB/8QAFAABAAAAAAAAAAAAAAAAAAAACP/EABQQAQAAAAAAAAAAAAAAAAAAAAD/xAAVAQEBAAAAAAAAAAAAAAAAAAAHCf/EABQRAQAAAAAAAAAAAAAAAAAAAAD/2gAMAwEAAhEDEQA/ADoDFU3/2Q==",
    },
    {
      mediaType: "image/gif",
      data: "R0lGODlhBgAEAPAAAP8AAAAAACH5BAAAAAAALAAAAAAGAAQAAAIEhI+pVwA7",
    },
    {
      mediaType: "image/webp",
      data: "UklGRhwAAABXRUJQVlA4TA8AAAAvBcAAAAcQ/Y/+ByKi/wEA",
    },
    {
      mediaType: "image/webp",
      data: "UklGRjwAAABXRUJQVlA4IDAAAADQAQCdASoGAAQAAgA0JaACdLoB+AADsAD+8MQL/yC5YXXI1/8gP+QH/ID/+PIAAAA=",
    },
  ] as const;
  for (const [i, { mediaType, data }] of samples.entries()) {
    it(`reads ${mediaType} (${i})`, () => {
      const bytes = Buffer.from(data, "base64");
      expect(readImageInfo(bytes)).toEqual({ mediaType, width: 6, height: 4 });
      expect(readImageInfo(bytes.subarray(0, 7))).toBeNull();
    });
  }
});
