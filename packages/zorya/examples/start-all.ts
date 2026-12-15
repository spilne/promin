import { runDemo } from "../scripts/demo-supervisor.ts";

process.exit(await runDemo({ withWorker: true }));
