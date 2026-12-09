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
