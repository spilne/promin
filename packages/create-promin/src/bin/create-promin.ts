#!/usr/bin/env node
// The `create-promin` binary: `bun create promin my-app` / `npm create promin@latest my-app`.

import { main } from "../lib/create-cli.ts";

process.exitCode = await main();
