// ---------------------------------------------------------------------------
// runCreatePromin — the `create-promin` binary (`bun create promin my-app`,
// `npm create promin@latest my-app`). Runs on Node and Bun.
//
// Non-interactive with flags; with a TTY and no `--yes`, it asks for what
// the flags left out (the directory, whether to install).
// ---------------------------------------------------------------------------

import { spawn } from "node:child_process";
import path from "node:path";
import { createInterface } from "node:readline/promises";
import { parseArgs } from "node:util";
import { ScaffoldError, scaffoldProject } from "./scaffold.ts";
import { packageVersion } from "./template.ts";

export const CREATE_USAGE = `Usage: create-promin [directory] [options]

  bun create promin my-app
  npm create promin@latest my-app

Options:
  --name <name>    Project name (default: the directory name)
  --force          Write into a directory that is not empty
  --install        Install dependencies after scaffolding
  --no-install     Do not install dependencies
  -y, --yes        Accept defaults; never prompt
  -h, --help       Show this help
  -v, --version    Show the version
`;

const DEFAULT_DIR = "my-promin-app";

export type PackageManager = "bun" | "npm" | "pnpm" | "yarn";

/** Asks one question; resolves with the answer (empty for the default). */
export type Prompter = (question: string) => Promise<string>;

/** The package manager that launched this process (`npm_config_user_agent`), default `bun`. */
export function detectPackageManager(userAgent: string | undefined): PackageManager {
  const name = userAgent?.split("/")[0];
  return name === "npm" || name === "pnpm" || name === "yarn" ? name : "bun";
}

function runCommand(params: {
  readonly cmd: string;
  readonly args: string[];
  readonly cwd: string;
}): Promise<number> {
  return new Promise((resolve) => {
    const child = spawn(params.cmd, params.args, { cwd: params.cwd, stdio: "inherit" });
    child.on("error", () => resolve(1));
    child.on("exit", (code) => resolve(code ?? 1));
  });
}

function ttyPrompter(): { prompt: Prompter; close(): void } {
  const rl = createInterface({ input: process.stdin, output: process.stdout });
  return { prompt: (q) => rl.question(q), close: () => rl.close() };
}

function isYes(answer: string, fallback: boolean): boolean {
  const a = answer.trim().toLowerCase();
  if (a === "") return fallback;
  return a === "y" || a === "yes";
}

/** Run the binary. Resolves with the exit code. */
export async function runCreatePromin(params: {
  readonly argv: ReadonlyArray<string>;
  readonly cwd: string;
  readonly env: Readonly<Record<string, string | undefined>>;
  /** Asks questions when present (a TTY). Default: none, so defaults apply. */
  readonly prompt?: Prompter;
  /** Installs dependencies. Default: runs the package manager. */
  readonly install?: (params: {
    readonly dir: string;
    readonly pm: PackageManager;
  }) => Promise<number>;
  readonly log?: (message: string) => void;
}): Promise<number> {
  const log = params.log ?? ((m: string) => console.log(m));
  let parsed;
  try {
    parsed = parseArgs({
      args: [...params.argv],
      allowPositionals: true,
      strict: true,
      options: {
        name: { type: "string" },
        force: { type: "boolean" },
        install: { type: "boolean" },
        "no-install": { type: "boolean" },
        yes: { type: "boolean", short: "y" },
        help: { type: "boolean", short: "h" },
        version: { type: "boolean", short: "v" },
      },
    });
  } catch (err) {
    log(`create-promin: ${err instanceof Error ? err.message : String(err)}\n\n${CREATE_USAGE}`);
    return 2;
  }
  const { values, positionals } = parsed;
  if (values.help) {
    log(CREATE_USAGE);
    return 0;
  }
  if (values.version) {
    log(packageVersion());
    return 0;
  }
  if (positionals.length > 1) {
    log(`create-promin: unexpected argument: ${positionals[1]}\n\n${CREATE_USAGE}`);
    return 2;
  }
  if (values.install && values["no-install"]) {
    log("create-promin: --install and --no-install cannot both be set");
    return 2;
  }
  const prompt = values.yes ? undefined : params.prompt;
  const pm = detectPackageManager(params.env["npm_config_user_agent"]);

  let dir = positionals[0];
  if (dir === undefined && prompt) {
    dir = (await prompt(`Project directory (${DEFAULT_DIR}): `)).trim() || DEFAULT_DIR;
  }
  dir ??= DEFAULT_DIR;

  let install: boolean;
  if (values.install) install = true;
  else if (values["no-install"]) install = false;
  else if (prompt) install = isYes(await prompt(`Install dependencies with ${pm}? (Y/n): `), true);
  else install = false;

  let result;
  try {
    result = await scaffoldProject({
      targetDir: path.resolve(params.cwd, dir),
      ...(values.name !== undefined && { projectName: values.name }),
      ...(values.force !== undefined && { force: values.force }),
    });
  } catch (err) {
    if (err instanceof ScaffoldError) {
      log(`create-promin: ${err.message}`);
      return 1;
    }
    throw err;
  }
  const shown = path.relative(params.cwd, result.targetDir) || ".";
  log(`Created ${result.projectName} in ${result.targetDir} (${result.files.length} files)`);

  if (install) {
    const installer =
      params.install ?? ((p) => runCommand({ cmd: p.pm, args: ["install"], cwd: p.dir }));
    const code = await installer({ dir: result.targetDir, pm });
    if (code !== 0) {
      log(`create-promin: ${pm} install failed (exit ${code}); run it yourself in ${shown}`);
      return 1;
    }
  }

  const run = pm === "npm" ? "npm run" : `${pm} run`;
  log(
    [
      "",
      "Next steps:",
      ...(shown === "." ? [] : [`  cd ${shown}`]),
      ...(install ? [] : [`  ${pm} install`]),
      `  ${run} dev        # dashboard + hot reload on http://127.0.0.1:4100`,
      "",
      "promin dev runs on Bun (https://bun.sh). No API key needed: the assistant",
      "uses an offline scripted model until ANTHROPIC_API_KEY or OPENAI_API_KEY is set.",
    ].join("\n"),
  );
  return 0;
}

/** Entry point of the binary: prompts only when stdin and stdout are terminals. */
export async function main(): Promise<number> {
  const tty = process.stdin.isTTY && process.stdout.isTTY ? ttyPrompter() : undefined;
  try {
    return await runCreatePromin({
      argv: process.argv.slice(2),
      cwd: process.cwd(),
      env: process.env,
      ...(tty !== undefined && { prompt: tty.prompt }),
    });
  } finally {
    tty?.close();
  }
}
