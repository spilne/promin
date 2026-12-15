import { runDemo } from "./demo-supervisor.ts";

process.exit(await runDemo({ withWorker: false }));
