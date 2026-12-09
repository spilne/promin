#!/usr/bin/env bun
// The `promin` binary. Needs Bun: the host serves with Bun.serve and keeps
// development data in bun:sqlite.

import { runCli } from "../lib/cli/run-cli.ts";

process.exit(await runCli({ argv: process.argv.slice(2), cwd: process.cwd(), env: process.env }));
