// ---------------------------------------------------------------------------
// Message content parts: schema validation, the text views (with
// placeholders), equality and the token estimate.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { MessageContentSchema } from "../content-part.ts";
import {
  contentEquals,
  contentKey,
  contentText,
  describeContent,
  estimateContentTokens,
  FILE_TOKEN_ESTIMATE,
  filePart,
  hasMediaParts,
  IMAGE_TOKEN_ESTIMATE,
  imagePart,
  inlineMediaBytes,
  prependText,
  textPart,
} from "../content-text.ts";
import { estimateMessageTokens } from "../turn-compaction.ts";

const PNG = "iVBORw0KGgo=";

describe("MessageContentSchema", () => {
  it("accepts a string and well-formed parts", () => {
    expect(MessageContentSchema.safeParse("hi").success).toBe(true);
    const parts = [
      textPart("look"),
      imagePart({ data: PNG, mediaType: "image/png", alt: "logo" }),
      imagePart({ url: "https://example.com/a.jpg" }),
      filePart({ data: PNG, mediaType: "application/pdf", filename: "a.pdf" }),
      filePart({ url: "https://example.com/a.pdf" }),
    ];
    expect(MessageContentSchema.parse(parts)).toEqual(parts);
  });

  it("rejects malformed parts", () => {
    const bad: unknown[] = [
      [],
      [{ type: "audio", source: { type: "url", url: "https://example.com/a.wav" } }],
      [{ type: "image", source: { type: "base64", mediaType: "image/png", data: "not base64!" } }],
      [{ type: "image", source: { type: "base64", mediaType: "application/pdf", data: PNG } }],
      [{ type: "image", source: { type: "url", url: "file:///etc/passwd" } }],
      [{ type: "image", source: { type: "base64", data: PNG } }],
      [{ type: "text", text: "x", extra: true }],
    ];
    for (const value of bad) expect(MessageContentSchema.safeParse(value).success).toBe(false);
  });
});

describe("content text views", () => {
  const content = [
    textPart("first"),
    imagePart({ data: PNG, mediaType: "image/png", alt: "invoice" }),
    filePart({ url: "https://example.com/r.pdf", filename: "r.pdf" }),
    imagePart({ url: "https://example.com/x.png" }),
    textPart("second"),
  ];

  it("contentText joins only the text", () => {
    expect(contentText("plain")).toBe("plain");
    expect(contentText(content)).toBe("first\nsecond");
  });

  it("describeContent keeps a placeholder per image and file", () => {
    expect(describeContent(content)).toBe(
      "first\n[image: invoice]\n[file: r.pdf]\n[image]\nsecond",
    );
  });

  it("hasMediaParts and inlineMediaBytes", () => {
    expect(hasMediaParts("x")).toBe(false);
    expect(hasMediaParts([textPart("x")])).toBe(false);
    expect(hasMediaParts(content)).toBe(true);
    expect(inlineMediaBytes(content)).toBe(Math.floor((PNG.length * 3) / 4));
  });

  it("prependText adds a leading text part to parts", () => {
    expect(prependText({ content: "task", prefix: "[Scheduled]" })).toBe("[Scheduled] task");
    expect(prependText({ content: content, prefix: "[Scheduled]" })).toEqual([
      textPart("[Scheduled]"),
      ...content,
    ]);
  });
});

describe("content equality", () => {
  it("ignores key order inside parts and tells strings from parts", () => {
    const a = [
      { type: "image" as const, source: { type: "url" as const, url: "https://e.com/a" } },
    ];
    const b = [
      { source: { url: "https://e.com/a", type: "url" as const }, type: "image" as const },
    ];
    expect(contentEquals(a, b)).toBe(true);
    expect(contentKey(a)).toBe(contentKey(b));
    expect(contentEquals(a, [textPart("x")])).toBe(false);
    expect(contentEquals("x", [textPart("x")])).toBe(false);
    expect(contentKey("x")).not.toBe(contentKey([textPart("x")]));
  });
});

describe("token estimates", () => {
  it("counts text by characters and media by a flat estimate", () => {
    expect(estimateContentTokens(null)).toBe(0);
    expect(estimateContentTokens("abcdefgh")).toBe(2);
    const content = [
      textPart("abcdefgh"),
      imagePart({ data: PNG.repeat(10_000), mediaType: "image/png" }),
      filePart({ url: "https://example.com/r.pdf" }),
    ];
    expect(estimateContentTokens(content)).toBe(2 + IMAGE_TOKEN_ESTIMATE + FILE_TOKEN_ESTIMATE);
  });

  it("estimateMessageTokens does not count inline bytes as text", () => {
    const big = imagePart({ data: PNG.repeat(100_000), mediaType: "image/png" });
    const tokens = estimateMessageTokens([{ role: "user", content: [textPart("hi"), big] }]);
    expect(tokens).toBeGreaterThanOrEqual(IMAGE_TOKEN_ESTIMATE);
    expect(tokens).toBeLessThan(IMAGE_TOKEN_ESTIMATE + 100);
  });
});
