import { afterEach, describe, expect, it } from "bun:test";
import { existsSync } from "node:fs";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { detectPackageManager, runCreatePromin, type PackageManager } from "../create-cli.ts";

describe("runCreatePromin", () => {
  let cwd: string | undefined;
  afterEach(async () => {
    if (cwd) await rm(cwd, { recursive: true, force: true });
    cwd = undefined;
  });

  async function run(params: {
    readonly argv: string[];
    readonly answers?: string[];
    readonly userAgent?: string;
  }) {
    cwd ??= await mkdtemp(path.join(tmpdir(), "create-promin-"));
    const logs: string[] = [];
    const installs: Array<{ dir: string; pm: PackageManager }> = [];
    const questions: string[] = [];
    const answers = [...(params.answers ?? [])];
    const code = await runCreatePromin({
      argv: params.argv,
      cwd,
      env: { npm_config_user_agent: params.userAgent },
      log: (m) => logs.push(m),
      install: async (p) => {
        installs.push(p);
        return 0;
      },
      ...(params.answers !== undefined && {
        prompt: async (q: string) => {
          questions.push(q);
          return answers.shift() ?? "";
        },
      }),
    });
    return { code, logs: logs.join("\n"), installs, questions, cwd };
  }

  it("scaffolds non-interactively from flags without installing", async () => {
    const r = await run({ argv: ["app", "--name", "Demo App"] });
    expect(r.code).toBe(0);
    const manifest = JSON.parse(await readFile(path.join(r.cwd, "app", "package.json"), "utf8"));
    expect(manifest.name).toBe("demo-app");
    expect(existsSync(path.join(r.cwd, "app", ".gitignore"))).toBe(true);
    expect(r.installs).toEqual([]);
    expect(r.logs).toContain("cd app");
    expect(r.logs).toContain("bun install");
  });

  it("asks for the directory and installation when it can prompt", async () => {
    const r = await run({ argv: [], answers: ["", "y"], userAgent: "npm/10.0.0 node/v22" });
    expect(r.code).toBe(0);
    expect(r.questions).toHaveLength(2);
    expect(existsSync(path.join(r.cwd, "my-promin-app", "promin.config.ts"))).toBe(true);
    expect(r.installs).toEqual([{ dir: path.join(r.cwd, "my-promin-app"), pm: "npm" }]);
    expect(r.logs).toContain("npm run dev");
  });

  it("never prompts with --yes", async () => {
    const r = await run({ argv: ["app", "-y"], answers: ["ignored"] });
    expect(r.code).toBe(0);
    expect(r.questions).toEqual([]);
  });

  it("refuses a directory with content unless --force", async () => {
    cwd = await mkdtemp(path.join(tmpdir(), "create-promin-"));
    await mkdir(path.join(cwd, "app"));
    await writeFile(path.join(cwd, "app", "keep.txt"), "mine");
    const refused = await run({ argv: ["app", "--install"] });
    expect(refused.code).toBe(1);
    expect(refused.logs).toContain("not empty");
    expect(refused.installs).toEqual([]);
    const forced = await run({ argv: ["app", "--force", "--no-install"] });
    expect(forced.code).toBe(0);
    expect(await readFile(path.join(cwd, "app", "keep.txt"), "utf8")).toBe("mine");
  });

  it("rejects bad arguments with usage", async () => {
    expect((await run({ argv: ["a", "b"] })).code).toBe(2);
    expect((await run({ argv: ["--bogus"] })).code).toBe(2);
    expect((await run({ argv: ["a", "--install", "--no-install"] })).code).toBe(2);
  });
});

describe("detectPackageManager", () => {
  it("reads the launching package manager, defaulting to bun", () => {
    expect(detectPackageManager("pnpm/9.0.0 npm/? node/v22")).toBe("pnpm");
    expect(detectPackageManager("bun/1.3.0")).toBe("bun");
    expect(detectPackageManager(undefined)).toBe("bun");
  });
});
