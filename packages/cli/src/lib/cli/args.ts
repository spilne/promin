// ---------------------------------------------------------------------------
// Command-line parsing for the `promin` binary.
// ---------------------------------------------------------------------------

import path from "node:path";
import { parseArgs } from "node:util";

export type CliCommand =
  | {
      readonly kind: "dev";
      readonly dir: string;
      readonly port?: number;
      readonly hostname?: string;
      /** Restart on file changes (`--no-watch` turns it off). */
      readonly watch: boolean;
    }
  | {
      readonly kind: "start";
      readonly dir: string;
      readonly port?: number;
      readonly hostname?: string;
    }
  | { readonly kind: "help" }
  | { readonly kind: "version" };

/** Command line the binary cannot run. */
export class CliUsageError extends Error {
  readonly _tag = "CliUsageError";
  constructor(message: string) {
    super(message);
    this.name = "CliUsageError";
  }
}

export const USAGE = `Usage: promin <command> [options]

Commands:
  dev      Run the project with the dashboard on SQLite and restart on file changes
  start    Run the project in production (Postgres when DATABASE_URL is set, else SQLite)

Options:
  --dir <path>    Project directory (default: current directory)
  --port <n>      HTTP port (default: config \`port\`, 4100; 0 picks a free port)
  --host <name>   Interface to bind (default: 127.0.0.1 for dev, 0.0.0.0 for start)
  --no-watch      dev only: run once, without restarting on changes
  -h, --help      Show this help
  -v, --version   Show the version
`;

function parsePort(value: string): number {
  const port = Number(value);
  if (!/^\d+$/.test(value) || !Number.isInteger(port) || port > 65_535) {
    throw new CliUsageError(`--port must be an integer from 0 to 65535, got "${value}"`);
  }
  return port;
}

/** Parse `argv` (without the runtime and script paths). Throws `CliUsageError`. */
export function parseCliArgs(params: {
  readonly argv: ReadonlyArray<string>;
  readonly cwd: string;
}): CliCommand {
  let parsed;
  try {
    parsed = parseArgs({
      args: [...params.argv],
      allowPositionals: true,
      strict: true,
      options: {
        dir: { type: "string" },
        port: { type: "string" },
        host: { type: "string" },
        "no-watch": { type: "boolean" },
        help: { type: "boolean", short: "h" },
        version: { type: "boolean", short: "v" },
      },
    });
  } catch (err) {
    throw new CliUsageError(err instanceof Error ? err.message : String(err));
  }
  const { values, positionals } = parsed;
  if (values.version) return { kind: "version" };
  const [command, ...rest] = positionals;
  if (values.help || command === undefined || command === "help") return { kind: "help" };
  if (rest.length > 0) throw new CliUsageError(`unexpected argument: ${rest[0]}`);
  if (command !== "dev" && command !== "start") {
    throw new CliUsageError(`unknown command: ${command}`);
  }
  if (command === "start" && values["no-watch"]) {
    throw new CliUsageError("--no-watch only applies to dev");
  }
  const common = {
    dir: path.resolve(params.cwd, values.dir ?? "."),
    ...(values.port !== undefined && { port: parsePort(values.port) }),
    ...(values.host !== undefined && { hostname: values.host }),
  };
  return command === "dev"
    ? { kind: "dev", ...common, watch: !values["no-watch"] }
    : { kind: "start", ...common };
}
