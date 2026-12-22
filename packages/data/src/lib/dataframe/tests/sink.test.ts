import { CsvFile } from "../file-source.ts";
import { describe, it, expect, afterEach } from "bun:test";
import { readFileSync, unlinkSync, existsSync, writeFileSync } from "node:fs";
import { DataFrame } from "../dataframe.ts";
import { CsvSink, JsonlSink } from "../sink.ts";

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

const tempFiles: string[] = [];

function tempPath(ext: string): string {
  const p = `/tmp/promin-sink-test-${Date.now()}-${Math.random().toString(36).slice(2)}.${ext}`;
  tempFiles.push(p);
  return p;
}

afterEach(() => {
  for (const p of tempFiles) {
    if (existsSync(p)) unlinkSync(p);
  }
  tempFiles.length = 0;
});

// ---------------------------------------------------------------------------
// CsvSink
// ---------------------------------------------------------------------------

describe("CsvSink", () => {
  it("writes rows with header", async () => {
    const df = DataFrame.fromArray([
      { name: "Alice", age: 30 },
      { name: "Bob", age: 25 },
    ]);
    const path = tempPath("csv");
    await df.to(CsvSink(path));
    const content = readFileSync(path, "utf-8");
    expect(content).toBe("name,age\nAlice,30\nBob,25\n");
  });

  it("writes without header when disabled", async () => {
    const df = DataFrame.fromArray([{ x: 1, y: 2 }]);
    const path = tempPath("csv");
    await df.to(CsvSink(path, { header: false }));
    const content = readFileSync(path, "utf-8");
    expect(content).toBe("1,2\n");
  });

  it("uses custom delimiter", async () => {
    const df = DataFrame.fromArray([{ a: "foo", b: "bar" }]);
    const path = tempPath("tsv");
    await df.to(CsvSink(path, { delimiter: "\t" }));
    const content = readFileSync(path, "utf-8");
    expect(content).toBe("a\tb\nfoo\tbar\n");
  });

  it("escapes delimiters and quotes", async () => {
    const df = DataFrame.fromArray([{ name: 'O"Brien', city: "New York, NY" }]);
    const path = tempPath("csv");
    await df.to(CsvSink(path));
    const content = readFileSync(path, "utf-8");
    expect(content).toContain('"O""Brien"');
    expect(content).toContain('"New York, NY"');
  });

  it("handles null and undefined values", async () => {
    const df = DataFrame.fromArray([{ a: null, b: undefined, c: 1 }]);
    const path = tempPath("csv");
    await df.to(CsvSink(path));
    const content = readFileSync(path, "utf-8");
    expect(content).toBe("a,b,c\n,,1\n");
  });
});

// ---------------------------------------------------------------------------
// JsonlSink
// ---------------------------------------------------------------------------

describe("JsonlSink", () => {
  it("writes one JSON object per line", async () => {
    const df = DataFrame.fromArray([
      { x: 1, y: "a" },
      { x: 2, y: "b" },
    ]);
    const path = tempPath("jsonl");
    await df.to(JsonlSink(path));
    const lines = readFileSync(path, "utf-8").trim().split("\n");
    expect(lines).toHaveLength(2);
    expect(JSON.parse(lines[0]!)).toEqual({ x: 1, y: "a" });
    expect(JSON.parse(lines[1]!)).toEqual({ x: 2, y: "b" });
  });

  it("handles empty dataframe", async () => {
    const df = DataFrame.fromArray([]);
    const path = tempPath("jsonl");
    await df.to(JsonlSink(path));
    const content = readFileSync(path, "utf-8");
    expect(content).toBe("\n");
  });
});

it("writes values in header order even when keys are reordered", async () => {
  const path = tempPath("csv");
  await DataFrame.fromArray([
    { a: 1, b: 2 },
    { b: 3, a: 4 },
  ]).to(CsvSink(path));
  expect(readFileSync(path, "utf8")).toBe("a,b\n1,2\n4,3\n");
});
for (const streaming of [false, true]) {
  it(`round trips quoted CSV fields and headers (streaming=${streaming})`, async () => {
    const path = tempPath("csv");
    const rows = [
      { "a,b": 'x,"y"\r\nz', n: 1 },
      { "a,b": "plain", n: 2 },
    ];
    await DataFrame.fromArray(rows).to(CsvSink(path));
    const df = DataFrame.fromFile(CsvFile(path));
    expect(streaming ? await df.stream().toArray().run() : await df.collect()).toEqual(rows);
  });
}
it("reads headerless CSV with c0, c1 column names even for one row", async () => {
  const path = tempPath("csv");
  await DataFrame.fromArray([{ a: 1, b: 2 }]).to(CsvSink(path, { header: false }));
  expect(await CsvFile(path, { header: false }).load()).toEqual([{ c0: 1, c1: 2 }]);
});
it("round trips whitespace-only text and single-column null rows", async () => {
  const path = tempPath("csv");
  await DataFrame.fromArray([{ a: "  " }, { a: null }, { a: "\t" }]).to(CsvSink(path));
  expect(await CsvFile(path).load()).toEqual([{ a: "  " }, { a: null }, { a: "\t" }]);
});
it("keeps a stray quote in an unquoted field as text", async () => {
  const path = tempPath("csv");
  writeFileSync(path, 'item,n\n5" pipe,1\n');
  expect(await CsvFile(path).load()).toEqual([{ item: '5" pipe', n: 1 }]);
});
