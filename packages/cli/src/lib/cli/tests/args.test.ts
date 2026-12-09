import { describe, expect, it } from "bun:test";
import { CliUsageError, parseCliArgs } from "../args.ts";
import { formatBanner } from "../banner.ts";
import { conditionArgs } from "../run-cli.ts";

const parse = (...argv: string[]) => parseCliArgs({ argv, cwd: "/work" });

describe("parseCliArgs", () => {
  it("parses dev and start with their options", () => {
    expect(parse("dev")).toEqual({ kind: "dev", dir: "/work", watch: true });
    expect(parse("dev", "--port", "0", "--dir", "app", "--host", "0.0.0.0", "--no-watch")).toEqual({
      kind: "dev",
      dir: "/work/app",
      port: 0,
      hostname: "0.0.0.0",
      watch: false,
    });
    expect(parse("start", "--port", "8080")).toEqual({ kind: "start", dir: "/work", port: 8080 });
  });

  it("answers help and version", () => {
    expect(parse()).toEqual({ kind: "help" });
    expect(parse("help")).toEqual({ kind: "help" });
    expect(parse("dev", "-h")).toEqual({ kind: "help" });
    expect(parse("-v")).toEqual({ kind: "version" });
  });

  it("rejects what it cannot run", () => {
    for (const argv of [
      ["deploy"],
      ["dev", "extra"],
      ["dev", "--port", "x"],
      ["dev", "--port", "70000"],
      ["dev", "--bogus"],
      ["start", "--no-watch"],
    ]) {
      expect(() => parse(...argv)).toThrow(CliUsageError);
    }
  });
});

describe("conditionArgs", () => {
  it("keeps only --conditions flags, in both spellings", () => {
    expect(
      conditionArgs(["--hot", "--conditions=@promin/source", "--conditions", "x", "--smol"]),
    ).toEqual(["--conditions=@promin/source", "--conditions", "x"]);
  });
});

describe("formatBanner", () => {
  it("shows the URL, storage and everything discovered", () => {
    const banner = formatBanner({
      mode: "dev",
      name: "my-app",
      root: "/work/app",
      url: "http://127.0.0.1:4100",
      dashboard: true,
      storage: { kind: "sqlite", location: "/work/app/.promin/dev.db" },
      summary: {
        agents: ["assistant"],
        tools: ["lookupWeather"],
        skills: [],
        workflows: ["welcome"],
        evalSuites: ["assistant-weather"],
        models: ["scripted/weather-v1"],
      },
      generation: 2,
    });
    expect(banner).toContain("promin dev · my-app (reloaded #2)");
    expect(banner).toMatch(/Local:\s+http:\/\/127\.0\.0\.1:4100/);
    expect(banner).toMatch(/Dashboard:\s+http:\/\/127\.0\.0\.1:4100\//);
    expect(banner).toContain("sqlite (.promin/dev.db)");
    expect(banner).toMatch(/Agents:\s+assistant/);
    expect(banner).toMatch(/Skills:\s+\(none\)/);
    expect(banner).toMatch(/Eval suites:\s+assistant-weather/);
  });

  it("names where attachments live when they are not in the database", () => {
    const base = {
      mode: "start" as const,
      name: "my-app",
      root: "/work/app",
      url: "http://127.0.0.1:4100",
      dashboard: false,
      storage: { kind: "postgres" as const, location: "db:5432/app" },
      summary: { agents: [], tools: [], skills: [], workflows: [], evalSuites: [], models: [] },
    };
    expect(formatBanner({ ...base, blobs: base.storage })).not.toContain("Attachments");
    expect(
      formatBanner({ ...base, blobs: { kind: "s3", location: "s3://uploads/attachments/" } }),
    ).toMatch(/Attachments:\s+s3 \(s3:\/\/uploads\/attachments\/\)/);
  });
});
