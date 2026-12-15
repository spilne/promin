# create-promin

Scaffold a promin project:

```bash
bun create promin my-app
# or
npm create promin@latest my-app
```

The project has an agent with a tool, a durable workflow, an eval suite, a
`promin.config.ts`, a README, a `.gitignore`, and a `Dockerfile` plus
`compose.yaml` that run `promin start` against Postgres. Its `package.json`
depends on the `@promin/*` packages at the version of this scaffolder. Run it
with [`@promin/cli`](../cli/):

```bash
cd my-app && bun install
bun run dev      # promin dev: dashboard + reload on save
```

No API key is needed: the agent runs on an offline scripted model until
`ANTHROPIC_API_KEY` or `OPENAI_API_KEY` is set (or `PROMIN_MODEL_PROVIDER`
picks a provider).

The first agent lives in `src/agents/assistant.ts` and the `welcome` workflow in
`src/workflows/welcome.ts`. `promin dev` registers both. Ask the agent through
the dashboard or its API, and start the workflow from the dashboard or with
`POST /api/workflows/welcome/runs` (see the generated README for a curl
example). For application code that runs workflows directly, use `runSafe`
to inspect a failure without catching an exception. This example names the
invalid field and tells the caller how to fix it.

```ts
import { createWorkflowRunner, InMemoryWorkflowStorage, workflow } from "@promin/workflow";

const risky = workflow<{ value: string }>({ name: "risky", version: "1" })
  .step("validate", ({ input }) => {
    if (!input.value) throw new Error("input.value is empty. Provide a value and retry.");
    return input.value;
  })
  .build();
const runner = createWorkflowRunner({ storage: new InMemoryWorkflowStorage() });
const { data, error, failure } = await runner.runSafe({
  workflow: risky,
  workflowId: "risky-1",
  input: { value: "" },
});
if (error) {
  console.error(failure.message); // identifies the input and tells you what to do next
} else {
  console.log(data);
}
```

The CLI host periodically recovers orphaned runs for registered workflows.
If you manage your own runner, use persistent storage and register each
workflow version before calling `runner.recover(...)` at startup. The
in-memory store above lasts only for the current process.

## Options

```text
create-promin [directory] [options]

  --name <name>    Project name (default: the directory name)
  --force          Write into a directory that is not empty
  --install        Install dependencies after scaffolding
  --no-install     Do not install dependencies
  -y, --yes        Accept defaults; never prompt
```

With a terminal and no `--yes`, it asks for the directory (default
`my-promin-app`) and whether to install dependencies; otherwise flags and
defaults decide. The scaffolder runs on Node and Bun; the project itself
runs on Bun.

`scaffoldProject({ targetDir, projectName })` does the same from code.
