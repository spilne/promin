# @promin/cli

The `promin` command: run a project's agents, tools, skills, workflows and
eval suites on Zorya, with the dashboard, from the project's folders. Needs
[Bun](https://bun.sh).

Start a new project with [`create-promin`](../create-promin/):

```bash
bun create promin my-app
cd my-app && bun install
bun run dev
```

Or add it to an existing one: `bun add @promin/cli @promin/agent @promin/workflow zod`.

## Commands

| Command        | What it does                                                                 |
| -------------- | ---------------------------------------------------------------------------- |
| `promin dev`   | Serves the project on SQLite (`.promin/dev.db`) and restarts on file changes |
| `promin start` | Production host: Postgres when `DATABASE_URL` is set, SQLite otherwise       |

Options: `--dir <path>` (project directory, default `.`), `--port <n>` (`0`
picks a free port), `--host <name>`, and for `dev`, `--no-watch`.

### `promin dev`

Binds to `127.0.0.1` without authentication, prints the URL and what it
discovered, and serves the dashboard:

```text
promin dev · my-app
  Local:       http://127.0.0.1:4100
  Dashboard:   http://127.0.0.1:4100/
  Storage:     sqlite (.promin/dev.db)
  Agents:      assistant
  Tools:       lookupWeather
  Skills:      (none)
  Workflows:   welcome
  Eval suites: assistant-weather
  Models:      scripted/weather-v1
```

Any save under the project (module, JSON or Markdown files outside dot
directories, `node_modules` and `dist`) restarts the host process after a
150 ms quiet period. Restarting, rather than re-importing changed modules in
place, picks up edits to files that other files import, and treats new and
edited agents, tools, skills, workflows, eval suites and config alike. Data
persists across restarts: an edited agent recipe becomes a new version, a
deleted one is removed. A host that fails to boot stays down until the next
save. Ctrl+C (or SIGTERM) drains requests, stops background services and
closes the database.

The generated `assistant` agent is available on the dashboard's Agents page
and through `POST /api/agents/assistant/invoke`. Start the generated `welcome`
workflow on the Workflows page or run this command.

```bash
curl -s localhost:4100/api/workflows/welcome/runs \
  -H 'content-type: application/json' \
  -d '{"input":{"name":"Ada"}}'
```

Workflow runs persist in the host's database. The host periodically recovers
orphaned runs, so work interrupted by a process restart resumes from its last
completed step. For code that runs workflows directly, use `runSafe` and
inspect `failure` when `error` is set. In validation errors, name the invalid
field and explain how to correct it. Keep sensitive values out of messages.

### `promin start`

One production process from the same layout. Stores live on Postgres when
the variable named by `storage.postgresUrlEnv` (default `DATABASE_URL`) is
set — the schema is migrated at boot — and in `storage.sqlitePath` (default
`.promin/promin.db`) otherwise. It binds to `0.0.0.0` and refuses to start
without an operator key in `ZORYA_API_KEY` (comma-separated for several);
clients send it as `Authorization: Bearer <key>`. `ZORYA_WORKER_API_KEY`
opens the remote-worker plane, `PROMIN_SECRETS_PASSPHRASE` the secrets
vault. Projects scaffolded by `create-promin` include a `Dockerfile` and a
`compose.yaml` that run it next to Postgres.

Chat attachments (`/api/blobs`, and the inline images and files agents move
out of a turn) are stored in the same database: a table in the SQLite file,
or in Postgres. To keep them in an S3-compatible bucket instead, set
`PROMIN_BLOB_S3_BUCKET` (the variable `storage.blobs.s3BucketEnv` names);
the endpoint, region and credentials come from Bun's standard variables,
`S3_ENDPOINT`, `S3_REGION`, `S3_ACCESS_KEY_ID`, `S3_SECRET_ACCESS_KEY` and
`S3_SESSION_TOKEN` (or their `AWS_` forms), and `storage.blobs.s3Prefix`
sets a key prefix. `promin dev` always keeps attachments in its SQLite file.

## Project layout

| Path             | Discovered                                               |
| ---------------- | -------------------------------------------------------- |
| `src/agents/`    | `RegisterAgentInput` exports (agent recipes)             |
| `src/tools/`     | One tool per file, as the default export (`tool({...})`) |
| `src/skills/`    | Skill manifests: `*.skill.ts` modules or `SKILL.md`      |
| `src/workflows/` | `Workflow` exports (`workflow(...).build()`)             |
| `src/evals/`     | `EvalSuiteSeed` exports, registered with the Evals page  |

Files named `*.test.*`, dot entries and `node_modules` are skipped.

## `promin.config.ts`

Optional. Default-export a config built with `defineConfig`; it is validated
with Zod at boot and every problem is listed.

```ts
import { defineConfig } from "@promin/cli";
import { scriptedWeatherLlm } from "./src/llms/scripted-weather.ts";

export default defineConfig({
  port: Number(process.env.PORT ?? 4100),
  dirs: { agents: "src/agents" },
  models: [{ provider: "scripted", id: "weather-v1", llm: scriptedWeatherLlm() }],
});
```

| Field       | Default                                                    | Meaning                                                                                                                             |
| ----------- | ---------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------- |
| `name`      | `package.json` name                                        | Shown in the banner                                                                                                                 |
| `port`      | `4100`                                                     | HTTP port                                                                                                                           |
| `hostname`  | `127.0.0.1` (dev), `0.0.0.0` (start)                       | Interface to bind                                                                                                                   |
| `dataDir`   | `.promin`                                                  | SQLite files                                                                                                                        |
| `dirs`      | `src/agents`, `src/tools`, `src/skills`, …                 | Where each kind of definition lives                                                                                                 |
| `storage`   | `{ postgresUrlEnv: "DATABASE_URL" }`                       | Postgres URL variable; `sqlitePath` for `start`; `blobs: { s3BucketEnv: "PROMIN_BLOB_S3_BUCKET", s3Prefix? }` for attachments in S3 |
| `providers` | Anthropic, OpenAI, Ollama                                  | Each enabled by its variable; `models` lists ids                                                                                    |
| `models`    | `[]`                                                       | Project-supplied `LLMProvider`s, e.g. offline stubs                                                                                 |
| `auth`      | `ZORYA_API_KEY`, `ZORYA_WORKER_API_KEY`, `insecure: false` | Key variables for `start`                                                                                                           |
| `secrets`   | `{ passphraseEnv: "PROMIN_SECRETS_PASSPHRASE" }`           | Secrets vault passphrase variable                                                                                                   |

Built-in providers: `ANTHROPIC_API_KEY` enables `anthropic` models,
`OPENAI_API_KEY` `openai` ones, `OLLAMA_URL` `ollama` ones. A recipe naming a
model the host cannot serve still runs and answers with what to configure.

## Embedding

`@promin/cli/host` exports `loadProminConfig`, `startProjectHost` and
`startDevSupervisor` for scripts and tests that host a project themselves.
