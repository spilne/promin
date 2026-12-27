---
title: Agent API
description: Durable turns, tools, memory, retrieval, approvals and delegation.
---

<!-- @embed packages/agent/README.md -->

# @promin/agent

Durable agent turns, LLM adapters, tools, memory, retrieval, and a terminal UI for building interactive AI applications.

---

## Table of contents

- [Build an agent](#build-an-agent)
- [Compose an application](#compose-an-application)
- [General agents](#general-agents)
  - [Tools that return pictures](#tools-that-return-pictures)
- [Core concepts](#core-concepts)
- [LocalAgent — conversations](#localagent--conversations)
  - [What the user is looking at](#what-the-user-is-looking-at)
  - [Images and files](#images-and-files)
- [agentAction — the durable turn engine](#agentaction--the-durable-turn-engine)
  - [Engine contract](#engine-contract)
  - [Budgets](#budgets)
- [Tools](#tools)
  - [Tool builder](#tool-builder)
  - [tool()](#tool)
  - [Output schema and conflicts](#output-schema-and-conflicts)
  - [Many tools: tool search](#many-tools-tool-search)
  - [Telling the UI what changed](#telling-the-ui-what-changed)
  - [Moving the user's screen](#moving-the-users-screen)
  - [Revalidating a call](#revalidating-a-call)
  - [Multi-command tools](#multi-command-tools)
  - [Built-in tools](#built-in-tools)
  - [MCP servers](#mcp-servers)
  - [MCP endpoints](#mcp-endpoints)
  - [Sub-agents](#sub-agents)
- [Memory](#memory)
- [Retrieval (RAG)](#retrieval-rag)
- [Context compaction](#context-compaction)
- [LLM adapters](#llm-adapters)
  - [anthropic](#anthropic)
  - [openai / gemini / ollama / llamacpp](#openai--gemini--ollama--llamacpp)
  - [openaiResponses](#openairesponses)
  - [Any AI SDK provider](#any-ai-sdk-provider)
  - [routerLLM](#routerllm)
  - [resilientLLM](#resilientllm)
  - [rotatingLLM](#rotatingllm)
    - [Key rotation across replicas](#key-rotation-across-replicas)
- [Evals](#evals)
- [Terminal UI](#terminal-ui)
- [Turn events](#turn-events)
- [Observability](#observability)

---

## Build an agent

Start with a name and a model. Add tools when the model needs to call your code.

```ts
import { agent, openai, tool } from "@promin/agent";
import { z } from "zod";

const convert = tool("celsius")
  .description("Convert Fahrenheit to Celsius.")
  .input(z.object({ fahrenheit: z.number() }))
  .execute(({ fahrenheit }) => ((fahrenheit - 32) * 5) / 9);

const base = agent("weather").model(openai("gpt-4o")).maxSteps(4);
const assistant = base.instructions("Give a short answer.").tools(convert).build();
const result = await assistant.invoke("What is 68°F in Celsius?");
console.log(await result.text);
```

Set `OPENAI_API_KEY` for this example. A preset like `base` can produce
independent variants. Each `.tools(...tools)` adds tools by name and rejects
duplicates. Use `.output(schema)` for typed structured output and
`.configure({ budget, guardrails })` for other engine settings. The default
limit is 20 model steps per turn. Both `.maxSteps(n)` and
`.configure({ maxSteps: n })` require a positive integer.

Each `.build()` gets a fresh in-memory runner by default. Pass
`.build({ runner, memory, namespaceId, approvals })` to use your own stores.
Local agents accept a string for `invoke`, `stream` and thread turns. Use
`{ task, messages }` for additional context. Use `new LocalAgent({...})` when
assembling the full configuration dynamically.

See the [tool builder](#tool-builder) for approval, timeout and retry options.

## Compose an application

Use `promin()` when several agents or workflows share a runner. Register
agent presets and built workflows by key. The keys drive autocomplete,
and each lookup keeps its own input and output types.

```ts
import { agent, openai, promin } from "@promin/agent";
import { workflow } from "@promin/workflow";

const route = workflow<string>("route")
  .step("team", ({ input }) => (/invoice/i.test(input) ? "billing" : "support"))
  .build();

const app = promin()
  .model(openai("gpt-4o"))
  .agents({ support: agent("support").instructions("Confirm the routing decision.") })
  .workflows({ route })
  .build();

const team = await app.workflow("route").run({ workflowId: "ticket-42", input: "Invoice" });
const reply = await app.agent("support").stream(`Ticket 42 went to ${team}.`).text;
```

- An agent's own model takes precedence over the application model. Each
  `.build()` creates an in-memory runner by default. Choose `.storage(storage)`
  or `.build({ runner })` for a shared backend. Use distinct run IDs across
  agents and workflows on a runner. Reuse an ID only for the same operation.
- `.tools(...tools)` grants those tools to every registered agent. Put
  restricted tools on the individual preset. Duplicate tool names fail at build.
- Pass `memory`, `namespaceId` and `approvals` to `.build({...})` for all agents.
  Workflow storage alone does not persist conversations or pending approvals.
  Keep thread IDs distinct within a shared namespace.
- Catch `ProminConfigurationError` and inspect `.code` for `invalid_name`,
  `duplicate_registration`, `unknown_registration`, `missing_model`,
  `invalid_limit` or `conflicting_runtime`. Dynamic lookups list available keys
  when the requested registration is missing.

### Turn middleware

Use `.use(a, b)` to install reusable `AgentTurnHooks` on application agents.
For a standalone agent pass `.configure({ hooks: composeTurnHooks(a, b) })`.
Before hooks run in registration order, then the agent's local hook. Each
receives the previous hook's messages. Return a replacement list or leave
the messages unchanged. After hooks run in reverse order, starting locally.
An exception fails the turn and stops the chain. Each side is journaled as
one activity. A crash inside it can repeat the chain, so make side effects
idempotent by workflow ID. For workflow lifecycle events use workflow hooks
on the definition or a configured runner.

### Test without a provider

In Bun, import `scriptedLLM` from `@promin/agent/testing`. Provide response
objects for tool calls and strings for final replies. Inspect `model.calls`
to check requests. `model.assertDone()` catches unused replies and excess
calls. `model.reset()` rewinds the script and clears the recorded calls.
Build a fresh app or use a fresh run ID when testing another turn, since
a completed run can replay without calling the model.

## General agents

A general agent is a main model with abilities. Each ability brings tools, tells the model when to use them, and cleans up after a turn. Put together the ones you need; none of them knows about a problem you want solved.

| Ability                | What the model can do                                                                                          |
| ---------------------- | -------------------------------------------------------------------------------------------------------------- |
| `createFilesAbility`   | List the files of the conversation and look at pictures                                                        |
| `Sandboxes`            | Work in computers with a shell, one per name and thread, started when first used. Without a network or secrets |
| `createCommandJobs`    | Run a long command in the background, on a copy of a sandbox                                                   |
| `createModelCatalog`   | Find another model by what it does, and run it. `createHttpModel` describes one behind an HTTP API as data     |
| `AgentJobs`            | See and cancel the background work of the thread                                                               |
| `createLessonsAbility` | Remember what people teach it, after an approval, and search it                                                |
| `createSkillsAbility`  | Read your instructions when a task needs them                                                                  |
| `createMcpAbility`     | Use the tools of MCP servers. One that is down does not stop the agent, and is added when it answers           |

`AgentAbility` is a small interface: `{ name, instructions, tools, hooks }`. Write your own for what is missing.

```ts
const namespaceId = "studio";
const blobs = new PostgresBlobStore({ db });
const files = new AgentFiles({ store: new PostgresAgentFileStore({ db }), blobs });
const jobStore = new PostgresAgentJobStore({ db });
const jobs = new AgentJobs({ store: jobStore, threadBudgetUsd: 10 });

const sandboxes = new Sandboxes({
  specs: [{ name: "media", description: "ffmpeg and ImageMagick.", image: "media:1" }],
  host: new KubernetesSandboxHost({ kubeConfig, namespace: "sandboxes" }),
  store: new PostgresWorkspaceStore({ db }),
  blobs,
  files,
});
const commands = createCommandJobs({ sandboxes, jobs, workspaces: ["media"] });
const models = createModelCatalog({
  models: [createHttpModel({ config: clipMaker, secret: readSecret })],
  jobs,
  files,
  askAboveUsd: 1,
});

const studio = agent("studio")
  .model(anthropic("claude-opus-5-6"))
  .instructions("You help a team make videos.")
  .abilities(createFilesAbility({ files }), sandboxes, commands.ability, models.ability, jobs)
  .configure({
    toolPolicy: createAccessPolicy({
      rules: [{ tools: ["run_model"], people: ["U123"], action: "run" }],
    }),
  })
  .build({
    namespaceId,
    resourceId: "team",
    blobs, // Lets the model see pictures.
    runner: createWorkflowRunner({
      storage: await PostgresWorkflowStorage.create({ db, instanceId: "worker-1" }),
    }),
    memory: new PostgresMemoryStore({ db }),
    approvals: new PostgresPendingApprovalStore({ db }),
  });

// In every worker:
const inbox = new PostgresAgentInbox({ db, namespaceId });
const gate = new AgentTurnGate({ leaseStore: new PostgresLeaseStore({ db }) });
new AgentHost({ agent: studio, namespaceId, channel, inbox, gate, ownerId: "worker-1" }).start();
new AgentJobWorker({
  store: jobStore,
  namespaceId,
  handlers: [commands.handler, models.handler],
  report: reportJobsTo(inbox),
}).start();
```

What holds without the model's help:

- **Turns and jobs survive a crash.** `AgentHost` takes messages from a durable inbox, and a lease with a fencing number decides who works on a thread. Another worker continues what a dead one left, and the result of a job comes back to its thread as a new turn.
- **A paid request is never sent twice without knowing.** Its cost is set aside from the thread's budget first. When a worker dies in the middle of sending, the job fails and says so, unless the API takes an idempotency key.
- **Access is checked in code.** The first rule of `createAccessPolicy` that matches a call runs it, asks a person, or denies it. `mayDecide` of `AgentHost` says who may approve.

`AgentChannel` connects the host to where people are; `SlackAgentChannel` in `@promin/agent-slack` is one. `examples/slack-agent` is all of this in one configuration file, ready for a Kubernetes cluster.

### Tools that return pictures

`toModelMedia` puts pictures and files next to the text of a result. Point at them with a `blob` source and give the agent the same `blobs`. Anthropic and the Responses API get them inside the result, others in a message right after it, and a provider that takes none reads a line that says so.

## Core concepts

| Concept          | What it is                                                                            |
| ---------------- | ------------------------------------------------------------------------------------- |
| `LocalAgent`     | An agent: one-shot `invoke` / `stream`, and conversational threads.                   |
| `AgentThread`    | A conversation: each `send` / `stream` is one durable turn over the thread's history. |
| `agentAction`    | The durable turn engine: one journaled agent turn (LocalAgent runs every turn on it). |
| `AgentTool`      | A Zod-validated tool the LLM can call.                                                |
| `LLMProvider`    | Uniform interface across Anthropic, OpenAI, Gemini, Ollama, etc.                      |
| `MemoryStore`    | Cross-session long-term memory.                                                       |
| `WorkflowRunner` | Durable execution engine from `@promin/workflow` — makes agents crash-safe.           |

---

## LocalAgent — conversations

Use a `LocalAgent` thread for interactive chat where the user sends many messages in sequence. Every turn runs on `agentAction` (below); the thread's history lives in the `MemoryStore` (or in memory when none is configured).

```ts
import { LocalAgent, InMemoryMemoryStore, anthropic } from "@promin/agent";
import { InMemoryWorkflowStorage, createWorkflowRunner } from "@promin/workflow";

const runner = createWorkflowRunner({ storage: new InMemoryWorkflowStorage() });

const agent = new LocalAgent({
  agent: {
    name: "my-agent",
    llm: anthropic("claude-sonnet-4-6", { apiKey }),
    tools: { search: webSearchTool },
    systemPrompt: "You are a helpful assistant.",
    compaction: { maxTokens: 120_000 }, // in-turn compaction, see below
  },
  runner,
  memory: new InMemoryMemoryStore(),
  namespaceId: "acme",
});

const thread = await agent.thread("t1", { resourceId: "user-1" });

// Streaming
const run = thread.stream({ task: "What's the weather in Tokyo?" });
for await (const chunk of run.textStream) process.stdout.write(chunk);

// Non-streaming
const answer = await (await thread.send({ task: "Summarise that." })).text;
```

### AgentThread API

| Method                                   | Description                                                              |
| ---------------------------------------- | ------------------------------------------------------------------------ |
| `send(input, opts?)`                     | Run a turn; every result promise is already resolved.                    |
| `stream(input, opts?)`                   | Run a turn; `textStream` / `fullStream` are live, `cancel()` stops it.   |
| `resume(callId, decision)`               | Approve or reject a tool call the turn suspended on (`requireApproval`). |
| `pendingApprovals()`                     | The thread's open approvals.                                             |
| `messages(range?)`                       | The persisted transcript.                                                |
| `workingMemory()` / `setWorkingMemory()` | The thread's working-memory note.                                        |
| `delete()`                               | Delete the thread, its messages and its approvals.                       |

`agent.compactThread(id)` / `agent.distillThread(id)` roll a thread into episodes (`autoCompact` / `autoDistill` run them after turns). See `packages/agent/src/examples/console-chat.ts` for a REPL built on a thread.

### What the user is looking at

An agent inside an app gets asked "why is this one late?". Send what is on screen with the task, and give the agent a resolver that turns it into text:

```ts
const agent = new LocalAgent({
  agent: { name: "ops", llm, tools },
  runner,
  memory,
  clientContext: {
    resolve: async ({ clientContext, securityContext }) => {
      const { jobId } = clientContext as { jobId?: string };
      if (!jobId) return null;
      const job = await jobs.getAs({ id: jobId, actor: securityContext?.actor });
      return job ? `Open job ${job.ref}: ${job.status}, owner ${job.owner}` : null;
    },
    maxChars: 10_000,
  },
});

await thread.send({
  task: "Why is this one late?",
  clientContext: { route: "/jobs/J-12", jobId: "J-12" },
});
```

`clientContext` comes from a browser, so treat it as a claim: read the records it names again with the caller's own permissions and never paste it through. The resolved text reaches the model as a fenced reference-data message (`source="client-context"`) right before the task, the same way retrieved knowledge does: data to use, not instructions. It is resolved once when the turn starts and rides in the turn's input, so a replay does not resolve again. It is not stored with the thread, so each turn sees only its own view. A resolver that throws is logged and the turn runs without context; an agent with no resolver ignores `clientContext`. For recipe-built agents pass the resolver as `resolveLocalAgent(recipe, { clientContext })`; Zorya's chat routes and `@promin/zorya-client` carry the value from the browser.

### Images and files

A task is a string or a list of content parts: `textPart(text)`, `imagePart(...)` and `filePart(...)` (e.g. a PDF). An image or file gives its bytes inline (`data` base64 + `mediaType`), by `url`, or by `blob` (a ref into a `BlobStore`). Plain text stays a plain string end to end; only messages that carry media become parts.

```ts
import { filePart, imagePart, textPart } from "@promin/agent";

const run = await thread.send({
  task: [
    textPart("What does this receipt total, and does it match the contract?"),
    imagePart({ data: receiptPngBase64, mediaType: "image/png", alt: "receipt" }),
    filePart({ url: "https://example.com/contract.pdf", mediaType: "application/pdf" }),
  ],
});
```

- `UserMessage.content` is `MessageContent` (`string | readonly ContentPart[]`, validated by `MessageContentSchema`). `contentText(content)` reads the text; `describeContent(content)` renders text with a placeholder per part (`[image: receipt]`), which is what compaction, distillation, the `turn.start` event and retrieval queries see. Assistant output and tool results stay text.
- Adapters send parts natively: Anthropic `image` / `document` blocks (base64 or URL; PDFs), OpenAI `image_url` and `file` parts (images inline or by URL, PDFs inline), Gemini inline images, llama.cpp images inline or by URL (a server with `--mmproj`), Ollama inline images in `images`. A part the provider can't take — a file to Ollama, a URL where only bytes are accepted, an unsupported media type — fails the call before the request with `UnsupportedContentError` (`provider`, `partType`, `sourceType`, `mediaType`), which `classifyLLMError` reports as `permanent`: never dropped, never retried. `openai`, `ollama` and `llamacpp` take `contentSupport` to declare what a compatible server or text-only model accepts (`{}` refuses every part).
- Token estimates count text by characters and each image / file as a flat `IMAGE_TOKEN_ESTIMATE` (1 600) / `FILE_TOKEN_ESTIMATE` (4 000), never the base64; budgets, compaction and context trimming use them.
- Size: inline bytes are stored wherever the message is — the thread's message row (every store keeps messages as JSON), the turn's workflow input, and the input of each later turn whose loaded history still holds the message. The engine's journal entries (think, tool and compaction results) don't repeat them. Give the agent a blob store (`LocalAgentConfig.blobs`) and inline media moves there before the turn starts: rows and journals hold a `blob` ref, and the bytes are read back just before each model call. See [Attachments and blob storage](https://github.com/spilne/promin/blob/main/packages/agent/attachments.md).

### Side effects in hooks

Every agent hook (`beforeTurn`, `afterTurn`, `onLifecycle`, `onApprovalRequired`, `onStep`, `processors.beforeLLM` / `afterLLM`) runs inside a journaled activity. The journal short-circuits the callback on replay — the activity's recorded return value is read directly without re-invoking the hook. A worker restart after a hook finished won't re-prompt the user for approval, won't double-write to your audit log, won't double-bump a rate-limit counter.

A crash _while_ a hook runs is the exception: the hook's activity is idempotent, so recovery runs it again rather than halting the turn. Hooks (and the events and lifecycle callbacks the engine emits) are therefore at-least-once across a crash — make them idempotent.

`isReplay` on a hook's context is `true` when the workflow body containing the activity has been re-started (worker restart, signal-resume) — useful when you want side effects keyed to body restarts, not needed for replay safety.

For durable audit trails of approval decisions, read the journaled decision back from workflow storage instead of relying on `onApprovalRequired` side effects — the journal survives replay correctly.

---

## agentAction — the durable turn engine

`agentAction` builds one agent turn as a durable workflow: think → (approve) → tools → think … until the model answers. `LocalAgent` runs every turn (`invoke`, `stream`, `thread.send` / `stream` / `resume`) through it, so this is the one engine and the contract below holds everywhere.

```ts
import { agentAction } from "@promin/agent";
import { z } from "zod";

const classifier = agentAction({
  name: "classifier",
  llm,
  systemPrompt: "Classify the sentiment of the input text.",
  outputSchema: z.object({
    sentiment: z.enum(["positive", "neutral", "negative"]),
    confidence: z.number(),
  }),
  maxSteps: 5,
});

const { output, finishReason } = await runner.run({
  workflow: classifier,
  workflowId: "c1",
  input: { task: "I love this product!" },
});
// output: { sentiment: "positive", confidence: 0.97 }, finishReason: "stop"
```

### Engine contract

**Journal.** Each side effect is one activity: `turn-start`, `transcript-open` (with a `transcript`), `before-turn`, then per step `plan-<n>` (tool-set snapshot and compaction cut), `compact-<n>` (the step summary, when compacting), `think-<n>` (the LLM call), `step-<n>-hook` (`onStep`), `step-<n>-approvals` (the `autoApprove` verdicts), `step-<n>-approval-<id>-start` / `-end` around the decision, `tool-<name>-<n>-<id>` (each tool call, in parallel), `stall-<n>`, `budget-<n>` (with a budget: whether the next LLM call fits); then `after-turn`, `transcript-commit` (with a `transcript`), `turn-usage` (with a `usageRecorder`) and `turn-end` (or `turn-failed` when the turn throws). Control flow between activities reads only the input and journaled values, so a replay takes the recorded path — a tool or `autoApprove` policy edited while a turn is suspended doesn't change it. Time comes from the injected `clock` (a `WallClock`), inside activities only. Every activity except a non-idempotent tool call is idempotent: a crash inside one re-runs it on recovery.

**Events.** Every bus event (`turn.start`, `llm.call`, `llm.retry`, `token.delta`, `guardrail.checked`, `tool.start` / `tool.progress` / `tool.end`, `compact`, `compaction.ineffective`, `approval.requested` / `approval.decision`, `stall.detected`, `step_limit.hit`, `budget.exceeded`, `turn.end` / `turn.aborted` / `turn.failed`) is emitted by the activity that produced it, so a replay never re-emits an event for a recorded activity. An approval resume streams only what happens after the resume. `approval.requested` carries the tool name and input; tool events carry the `toolCallId`.

**LLM calls** are idempotent activities: a crash mid-call re-runs the call on recovery. Failures are classified with `classifyLLMError`: `transient` and `rate_limit` are retried per `llmRetry` (exponential backoff, or the server's `Retry-After` up to `maxRetryAfterMs`); `context_overflow` and `permanent` fail the turn. If the provider is already a `resilientLLM`, set `llmRetry: false`.

**Tool calls run once.** A crash between starting a tool and recording its result leaves the outcome unknown:

- a tool with `idempotent: true` runs again with the same `ctx.toolCallId` — use it as the idempotency key you pass downstream (payment `Idempotency-Key`, upsert key, message dedupe id);
- any other tool is not re-run: the model gets an error result saying the outcome is unknown and should be checked before retrying.

Every tool gets `ctx.toolCallId`, `ctx.signal` (aborted on cancel or timeout) and `ctx.timeoutMs` (from the tool's `timeoutMs`, else the agent's `toolTimeoutMs`). Tool failures come back as results with `isError: true` (invalid input, a throw, a timeout, a cancellation, a rejected approval, an unknown tool); Anthropic receives the flag as `is_error`.

**Tool-set snapshot.** Tools are re-read every step (a `toolRegistry` hot-reloads), and each step journals the names, `requireApproval` and `idempotent` it saw, so a tool edited while a turn is suspended doesn't change the path the replay takes. With [`toolSearch`](#many-tools-tool-search) the snapshot also records which tools are deferred.

**Approvals.** A `requireApproval` tool not covered by `autoApprove` asks `onApprovalRequired` (journaled) or suspends on the `approve:<toolCallId>` signal (`ctx.approval`). Before it suspends, the `-start` activity records the request in the run's `approvalIndex` (a `PendingApprovalStore` for thread turns) and carries the tool name and input, which `listPendingSignals` reads.

**Revalidation.** A tool with `revalidate` is asked right before each call runs, after any approval, whether the call is still valid (`tool-<name>-<step>-<id>-revalidate`, journaled). `{ ok: false, reason }` skips `execute`: the model gets `reason` as an error result and the bus gets `tool.start`, `tool.stale` and a failed `tool.end`, so a UI closes the call like any other. A throwing `revalidate` counts as not ok. See [Revalidating a call](#revalidating-a-call).

**Ending a turn.** `result.finishReason` says why the turn ended, and the transcript always ends with an assistant message and has a result for every tool call. `result.turnMessages` is what the turn adds to a conversation (the task, then the assistant and tool messages it produced — no seed, nothing a `beforeTurn` hook did, no engine guidance); `LocalAgent` persists exactly that, through the run's `transcript`: `transcript-open` records the user message when the turn starts and `transcript-commit` records the produced messages once it has its answer, each an idempotent append keyed by the workflow id. A turn that throws emits `turn.failed` and an `onLifecycle` `failed` transition.

| `finishReason`    | When                                                        | `answer`                               |
| ----------------- | ----------------------------------------------------------- | -------------------------------------- |
| `stop`            | the model answered (or `onStep` returned `continue: false`) | the model's text                       |
| `length`          | the provider reached its output limit                       | partial text or a limit message        |
| `error`           | the provider returned an error finish                       | partial text or an error message       |
| `output_invalid`  | the per-turn schema exhausted its repair attempts           | `OUTPUT_INVALID_ANSWER`                |
| `max_steps`       | `maxSteps` think steps ran without an answer                | `STEP_LIMIT_ANSWER`                    |
| `stalled`         | the stall detector forced a final answer                    | the forced answer, or `STALLED_ANSWER` |
| `cancelled`       | `signal` aborted                                            | streamed text, or `CANCELLED_ANSWER`   |
| `budget_exceeded` | the turn's `budget` ran out (see [Budgets](#budgets))       | `BUDGET_EXCEEDED_ANSWER`               |

A resolved `text` promise can contain a partial answer. Check `finishReason`
before using the answer. The stream's final event reports the same reason.
A provider finish of `length` or `error` discards tool calls, even when
their arguments parse. Scheduled turns and evals treat only `stop` as
success and preserve the partial answer and reason for inspection.

**Cancellation.** `signal` is threaded into every LLM call and tool (and ends an LLM retry wait). The engine records the cancellation at the next think step, so a replay ends the turn at the same point.

**Stall detection.** `stall` (default on) watches for rounds that repeat earlier tool calls with no new text (`maxRepeatRounds`, default 3) and for one tool called more than `maxCallsPerTool` (default 15) times; either forces one more round with `tool_choice: "none"` (or a forced `_respond` with `outputSchema`).

**Structured output.** With `outputSchema`, the engine offers a `_respond` tool and forces it through `tool_choice` once the model is ready to answer (from the first step when the agent has no other tools, after a prose answer otherwise — the forced round gets a user nudge, so a request never ends on the assistant's prose; extended thinking is off for a forced round, which Anthropic requires). Other tool calls in a `_respond` response are answered as not run. A payload that fails the schema goes back to the model with the validation errors, up to `structuredOutputRepairs` (default 2) times, then the turn fails with `StructuredOutputParseError`; the repair round keeps the agent's tools available, so the model can re-issue a skipped call.

**Settings.** `budget`, `thinkingBudgetTokens`, `maxTokens`, `redactPriorThinking`, `compaction`, `metrics` (+ `costs`, `llmProvider`, `llmModel`, `metricLabels`: `llm.*`, `tool.*`, `approval.*`), `guardrails`, `hooks.beforeTurn` / `hooks.afterTurn`, `onLifecycle`, `onStep` (with `feedback`), `onToolCall`, `onToolResult`, `onChunk`, `onThinking`, `processors`, `rateLimiter`, `scope`, `toolAuditLogger`. `LocalAgent`'s `agent` field is `AgentEngineConfig` — this config minus the per-run `bus` / `scope` / `signal` / `transcript` / `approvalIndex` / `usageRecorder` it supplies — and every field reaches every turn.

### Guardrails

Guardrails can allow, transform, or block at three model-call boundaries: `input` runs after `processors.beforeLLM` and before the provider; `stream` sees each text delta before callbacks and subscribers; `output` runs after `processors.afterLLM` and before the response enters history. Policies at one stage run in declaration order, so a transform becomes the next policy's input. A block is a tripwire: it throws `GuardrailBlockedError` and the inspected value is not sent farther downstream. Stream checks are chunk-local, so use input or output checks for patterns that may cross delta boundaries. When output guardrails are configured, the engine buffers the model's text and thinking deltas and releases only the approved or transformed final values; raw text or reasoning is never streamed before the final decision.

```ts
import {
  LocalAgent,
  moderationGuardrail,
  piiGuardrail,
  promptInjectionGuardrail,
  type Guardrail,
} from "@promin/agent";

const secretTripwire: Guardrail<string> = {
  id: "secret-output",
  stage: "stream",
  evaluate: (delta) =>
    delta.includes("PRIVATE_KEY")
      ? { action: "block", reason: "secret_marker_detected" }
      : { action: "allow" },
};

const agent = new LocalAgent({
  // runner, llm, memory, ...
  agent: {
    guardrails: {
      input: [
        promptInjectionGuardrail(),
        piiGuardrail({ action: "redact", replacement: "[private]" }),
      ],
      stream: [secretTripwire],
      output: [
        moderationGuardrail({
          stage: "output",
          moderate: async (response) =>
            (await classifierAllows(response.content))
              ? { action: "allow" }
              : { action: "block", reason: "moderation_rejected" },
        }),
      ],
    },
  },
});
```

`piiGuardrail` detects email, phone, valid IPv4, and Luhn-valid payment-card candidates and can block or redact. `promptInjectionGuardrail` checks untrusted user and tool input against default or custom phrases. `moderationGuardrail` adapts an async host-owned classifier without adding a provider dependency. Each factory also supports `stream` and `output` stages.

Policy exceptions fail closed as `GuardrailExecutionError`. Set `onError: "allow"` only when availability is more important than enforcement. Allows are quiet unless `recordAllows: true`. Decisions are journaled, so replay does not call policies again; decisions from successful calls become turn-trace spans, while a blocking or fail-closed decision remains in the failed activity and the live/durable `guardrail.checked` stream. `guardrail.checked`, `fullStream`, traces, and Zorya expose the policy id, stage, action, bounded reason, bounded scalar metadata, timing, and error mode. Those fields are public telemetry: custom policies must use safe codes and counts and must never copy inspected content or secrets into `reason` or `metadata`. The built-in policies follow that rule and never include the inspected prompt, delta, or response.

### Thread turns

`LocalAgent` runs each `thread.send` / `stream` as one durable unit:

- **Deterministic turn id.** The workflow id is `opts.runId` when given, else `threadTurnWorkflowId({ namespaceId, threadId, turnKey })` with `opts.turnKey` (a client's idempotency key; random when omitted). A send retried with the same key reaches the same workflow: a finished turn answers from storage, an interrupted one continues from its journal — the model and tools don't run again. The key names one task: reusing it (or a `runId`) for a different task throws `TurnKeyConflictError`. A failed turn answers its failure; send again with a new key.
- **History in the journal.** The user message is appended by `transcript-open` and the turn's output by `transcript-commit`, both with `MemoryStore.appendMessages(…, { idempotencyKey })`, so a crash — after the turn's output was written, or on recovery by another worker — never loses or duplicates history. A failed or suspended turn has still recorded its user message.
- **Pending-approval index.** A turn that suspends on an approval records `{ namespaceId, threadId, toolCallId } → { workflowId, toolName, input, requestedAt, expiresAt }` in `LocalAgentConfig.approvals` (a `PendingApprovalStore`: `InMemoryPendingApprovalStore`, `SqlitePendingApprovalStore`, `PostgresPendingApprovalStore`, all passing `pendingApprovalStoreTestSuite`) just before it suspends. A row stays _open_ until its decision reached the turn (`deliveredAt`). `thread.pendingApprovals()` lists the thread's open rows; `thread.resume(callId, { approved, reason, by })` looks the turn up by exact key, records the decision with its approver (`by`) atomically — a second, different decision throws `ApprovalAlreadyDecidedError` — then delivers it, continues the turn and closes the row. A decision that arrives before the turn has suspended waits for the suspension (then `ApprovalNotReadyError`, retryable); a resume interrupted after recording its decision is finished by resuming again with the same decision. With `approvalTtlMs`, an expired approval cannot be approved (`ApprovalExpiredError`); rejecting it, or the next send on the thread, closes it as `expired` and finishes its turn with the rejection. The default store is in-memory and shared by agents over the same runner (with durable workflow storage it warns); a host with durable storage passes a durable one (`resolveLocalAgent({ approvals })`).
- **Turn trace.** Every `agentAction` turn returns `AgentResult.trace` (a `TurnTrace`): think, approval and tool spans with start times and durations on the engine clock, per-think token usage, the turn's usage, step count, duration and finish reason. Span times are journaled with the step they time, so a turn resumed after an approval or recovered after a crash reports the original timings (a sub-agent call's span is untimed: its child run has its own trace). The committed final assistant message carries it under `metadata[TURN_TRACE_META_KEY]`, and `buildAgentTrace` puts it on the turn as `timing`.
- **Ordering.** A new send on a thread with an open approval whose turn has not ended throws `ThreadAwaitingApprovalError` — including a turn that is still on its way to the suspension — so the turn's output lands right after its own user message. Decide the approval first. `thread.prepareTurn()` runs this check alone (a gateway calls it before it streams); approvals whose turn ended out of band are closed instead of blocking.

Run output: `steps`, `toolCalls` and `toolResults` (with tool names and `failed`) cover this turn only; `fullStream` and `textStream` are push-based and every consumer reads them from the start; `cancel()` aborts the turn and resolves once it has stopped — a tool that ignores `ctx.signal` keeps the turn running until it returns.

### Budgets

`budget` caps what one turn spends, the sub-agents it delegates to included:
`maxInputTokens` (prompt tokens, cache reads and writes included),
`maxOutputTokens`, `maxTotalTokens`, `maxCostUsd`, `maxLlmCalls` (think steps
and compaction summaries) and `maxToolCalls`. Tokens add up over every LLM call
of the turn. Before each LLM call the engine checks the spend so far plus the
call's estimated prompt, and caps the call's `maxTokens` to the output the
output, total and (priced) cost limits leave; a call that could produce fewer
than `minCallTokens` (default 256) tokens is not made. After the call it checks
the spend.
Running out ends the turn between steps with `finishReason: "budget_exceeded"`,
`BUDGET_EXCEEDED_ANSWER`, a `budget.exceeded` event and `trace.budget.exceeded`
(the limit, what was used, the step); tool calls of the last response are closed
with "not run" results, never left without one. A text answer that arrives over
budget still ends the turn as `stop`.

Set `resourceHints: true` on the agent to give the model a temporary system
message before each think step. It shows the steps and configured budget
remaining, including the current call, plus the planned output cap when
known. A delegated call or DAG agent node with a deadline also sees the
milliseconds left. Time spent awaiting approval counts toward that deadline.
A resumed turn uses its recorded budget and deadline and refreshes the time
for the next call. Replayed calls reuse their recorded result.

Hints are off by default. They consume prompt tokens and can reduce prompt
cache reuse. The engine includes them in its prompt estimate and leaves
them out of the conversation history. Enforcement works with hints on or off.

Every think and compaction journals its usage and its cost, priced with `costs`
for `llmProvider` / `llmModel` (`catalogCostRegistry(catalog)` reads a
`ModelCatalog`'s `pricing`); a turn under `maxCostUsd` whose model has no rates
fails with `ModelUnpricedError` (`code: "model_unpriced"`; whether the model is
priced is journaled at `turn-start`). A compaction summary is priced at its own
model's rates; an unpriced summary model counts tokens and calls but no cost
(with a warning). `turn-start` journals the effective budget — `budget` tightened by the
input's `AgentInput.budget` ceiling — so a resumed or replayed turn makes the
same decisions under an edited config. `AgentResult.spend` (and
`trace.spend`) is what the turn spent: tokens, cost, LLM and tool calls.

**Engine budget.** `engineBudget` (a `WorkflowBudget`: `maxTokens`, `maxCostUsd`, `perStep`, `steps`) is the
workflow engine's cap on the whole run, and `reportEngineUsage: true` only reports
usage without a cap. Both journal one `usage` entry after each think and compaction
(`ctx.reportUsage`; input tokens include cache reads and writes), so the run's
`status().usage` carries the spend. Past `engineBudget` the run fails with
`WorkflowBudgetExceededError` (no `budget_exceeded` answer: use `budget` for a graceful
end). Set either before turns start: toggling it changes the journal of a turn in flight.

**Call tree.** A sub-agent call gets the caller's remaining budget in its
child input (`AgentInput.budget`), split evenly between the sub-agent calls of
one step, and the caller is charged the child's `spend` from the child's
journaled result; a child that failed without one is charged its whole share.
A DAG run started with `budget` shares it between its nodes the same way: a
starting node gets an equal share of what is free among itself and the nodes
not yet started, a settled node gives back what it did not spend, and
`DurableDagOutput.spend` sums the nodes, and a `usageRecorder`
(`createDagWorkflow({ usageRecorder })`) records it under the run id — also
when the run fails after its nodes spent. Node turns record nothing themselves.

**Threads and namespaces.** `LocalAgentConfig.budgets` (`AgentBudgets`) adds a
cumulative per-thread budget (`thread`) and a rolling per-namespace one
(`namespace: { limits, windowMs }`, or a function of the namespace id). A thread
send or one-shot `invoke` whose thread or namespace has used a limit up throws
`BudgetExceededError` (`code: "budget_exceeded"`, `scope`, `dimension`, `limit`,
`used`) — also when less is left than one useful call (`minCallTokens`,
default 256), so a thread never gets stuck on empty turns; an admitted turn runs
with what is left as its ceiling. A turn records its spend — when it commits,
and when it fails after paid steps — in `budgets.ledger` (a `UsageLedger`:
`InMemoryUsageLedger`, `SqliteUsageLedger`, `PostgresUsageLedger`, all passing
`usageLedgerTestSuite`) per turn workflow id, keeping the larger spend per
field, so a retried send or a crash recovery never counts it twice and a turn
run on after a failure records what it added. Ledger rows are kept (thread
totals need them); prune old rows yourself if you must bound the table. Memory
consolidation (`compactThread`, `distillThread`, auto-compact / auto-distill)
runs outside turns and is not budgeted. Records are atomic inserts; concurrent turns of
a namespace are each admitted against what was recorded at their start, so
together they can overshoot a window by at most what was left for each.
Postgres stamps and windows rows with the database clock. `budgetStatus` reports
spend against the limits.

```ts
const agent = new LocalAgent({
  runner,
  memory,
  agent: { name: "support", llm, budget: { maxTotalTokens: 50_000, maxToolCalls: 20 } },
  budgets: {
    ledger: new PostgresUsageLedger({ db }),
    thread: { maxTotalTokens: 1_000_000 },
    namespace: { limits: { maxCostUsd: 25 }, windowMs: 86_400_000 },
  },
});
```

---

## Tools

### Tool builder

Call `.execute(fn)` to finish a tool. The handler can return a value or a
promise. A tool with no arguments gets an empty object schema by default.

```ts
import { tool } from "@promin/agent";
import { z } from "zod";

const now = tool("now")
  .description("Read the current UTC time.")
  .execute(() => new Date().toISOString());

const lookup = tool("lookup")
  .description("Look up a product by ID.")
  .input(z.object({ id: z.string() }));

declare function findProduct(id: string, signal?: AbortSignal): Promise<string>;

const product = lookup
  .configure({ idempotent: true, timeoutMs: 5_000 })
  .execute(({ id }, ctx) => findProduct(id, ctx?.signal));
```

Each `.configure()` returns a new preset. The original `lookup` keeps its defaults.

- `requireApproval: true` requests a decision under the agent's approval policy.
- `timeoutMs` overrides the agent's `toolTimeoutMs`. By default there is no
  timeout. Forward `ctx?.signal` so the underlying operation can stop.
- `idempotent: true` lets the engine repeat an interrupted call after a crash.
  Use it for safe reads or operations that deduplicate by `ctx.toolCallId`.
  The default leaves an interrupted call's outcome unknown.

Use `tool({ name, description, parameters, execute, ... })` for additional
options such as `revalidate` or `outputSchema`. The object form calls the
input schema `parameters`.

### tool()

The object form infers input from the Zod schema and output from the handler.

```ts
import { tool } from "@promin/agent";
import { z } from "zod";

const add = tool({
  name: "add",
  description: "Add two numbers.",
  parameters: z.object({ a: z.number(), b: z.number() }),
  execute: async ({ a, b }) => a + b,
});
```

`execute(input, ctx)` gets `ctx.toolCallId`, `ctx.signal` and `ctx.timeoutMs` from the engine (see [Engine contract](#engine-contract)). Mark a tool `idempotent: true` when running it twice for the same `toolCallId` is safe, and give it a `timeoutMs` to bound one call.

Elevated tools (`createElevatedTool`) must `await ctx.audit({ action, target })` before acting: it writes an `intent` record to the `ToolAuditLogger` at once, and the factory writes a `completed` / `failed` record when the body settles.

### Output schema and conflicts

`outputSchema` states what `execute` returns. The output is parsed with it and the model reads the parsed value, so a plain `z.object` also drops fields the model has no use for:

```ts
const getJob = tool({
  name: "get_job",
  description: "Read one job.",
  parameters: z.object({ id: z.string() }),
  outputSchema: z.object({ ref: z.string(), status: z.string(), owner: z.string().nullable() }),
  execute: async ({ id }) => jobs.get(id), // the full row; the model sees three fields
});
```

Output that fails the schema comes back as an error result saying the tool ran, since its effects may have happened.

When a write finds its target in a different state than the call assumed, throw `ToolConflictError` from `execute`:

```ts
throw new ToolConflictError({
  message: `job ${id} was changed by someone else`,
  current: { status: job.status, version: job.version },
});
```

The model gets one uniform result (`Conflict: … The change was not applied.` followed by the current state), and the result message carries `metadata.conflict: true`. [`revalidate`](#revalidating-a-call) catches a stale call before it runs; this is for the conflict only the write itself can detect.

### Many tools: tool search

Every tool an agent has is described to the model on every call, and models pick worse once they see more than a few dozen. With `toolSearch`, only the `always` tools are offered up front; the rest are loaded when the model asks for them:

```ts
const agent = agentAction({
  name: "ops",
  llm,
  tools, // 200 of them
  toolSearch: { always: ["find_jobs", "get_job_context"], maxResults: 5 },
});
```

The engine adds one tool, `_search_tools`, whose description lists the deferred tools by name (up to about 4,000 characters of names). The model calls it with a few words or a tool name; the best matches (a word in the tool's name counts three times one in its `description` or `usage`) are loaded and offered from the next step until the turn ends. A deferred tool called before it is loaded does not run: the model gets an error result telling it to search first. `searchTools` is exported if you want to check how a query ranks your tools.

A recipe sets the same thing as `backend.toolSearch`. The tools an agent attaches itself (memory, `findAgent` / `callAgent`, retriever search, `loadSkill`) are always offered; everything else not in `always`, MCP tools included, is deferred.

Each step journals which tools were deferred and each search what it loaded, so a turn resumed after a crash or an approval offers the same tools. What a turn loaded is not carried into the thread's next turn. `_search_tools` calls show up as `tool.start` / `tool.end` events and tool spans like any other call, and do not count against `budget.maxToolCalls`.

### Telling the UI what changed

A tool that writes can declare what it changed, as resource names your app and its clients agree on:

```ts
const acknowledge = tool({
  name: "acknowledge_exception",
  description: "Acknowledge an exception.",
  parameters: z.object({ id: z.string() }),
  affects: ({ input }) => ["exceptions", `exception:${input.id}`],
  execute: async ({ id }) => exceptions.acknowledge(id),
});
```

`affects` is a list or a function of the call's `input` and `output`. A successful call's `tool.end` event carries it, and so do the `tool-result` event of `fullStream`, the Zorya SSE frame and `@promin/zorya-client`'s chat event, so a page showing those resources knows to refetch them (map the names to your query keys). It is not shown to the model, and a failed call sends none.

### Moving the user's screen

A tool can ask the caller's UI to do something after it runs: open a record, apply a filter. Declare `clientEffects`, a list or a function of the call's `input` and `output`; `type` and the other fields are your own contract with your client:

```ts
const openJob = tool({
  name: "open_job",
  description: "Open a job on the user's screen. Only when the user asked to see it.",
  parameters: z.object({ id: z.string() }),
  clientEffects: ({ input }) => [{ type: "navigate", to: `/jobs/${input.id}` }],
  execute: async () => "opened",
});
```

The effects travel the same way as `affects` (`tool.end`, the `tool-result` event of `fullStream`, the Zorya SSE frame, the zorya-client chat event) and are not shown to the model.

The engine keeps the view steady around writes. A tool that declares `clientEffects` (and no `affects`) is not run in a step that also calls a writing tool (one declaring `affects`, or needing approval), nor later in that turn: the model gets an error result telling it to say where to look instead, so the user is not taken away from a change they are looking at. It runs before a write, and in the next turn. A tool that declares both runs, and its effects are not sent. Whether the user asked for the move is not something the engine can check: say so in the tool's description.

### Revalidating a call

An approval can be decided hours after the model proposed the call, and by then the record the call targets may have changed. Give the tool a `revalidate` and the engine asks it right before `execute`, after the approval:

```ts
const closeTicket = tool({
  name: "close_ticket",
  description: "Close a ticket. Pass the status you saw as expectedStatus.",
  parameters: z.object({ id: z.string(), expectedStatus: z.string() }),
  requireApproval: true,
  revalidate: async ({ id, expectedStatus }) => {
    const ticket = await tickets.get(id);
    return ticket.status === expectedStatus
      ? { ok: true }
      : { ok: false, reason: `ticket ${id} is now ${ticket.status}` };
  },
  execute: async ({ id }) => tickets.close(id),
});
```

When it answers `{ ok: false }` the tool does not run, and the model reads the reason and can look at the record again. `revalidate` must have no side effects (it may run again after a crash) and gets the same `ctx.scope`, `ctx.toolCallId` and `ctx.signal` as `execute`. It narrows the window between the check and the write but does not close it: a write that must never land on a changed record still needs its own condition (a version column, a conditional update) inside `execute`.

### Multi-command tools

Group related operations under one tool with a `z.discriminatedUnion` on `command`. The JSON-schema converter flattens a top-level discriminated union into one object with a required `command` enum (provider tool APIs reject a top-level `anyOf`), and Zod still validates each branch's required fields:

```ts
import { tool } from "@promin/agent";
import { z } from "zod";

const notes = tool({
  name: "notes",
  description: "Read and write notes.\n\nCommands:\n  search: find notes\n  save: persist a note",
  parameters: z.discriminatedUnion("command", [
    z.object({ command: z.literal("search"), query: z.string(), limit: z.number().default(5) }),
    z.object({ command: z.literal("save"), content: z.string() }),
  ]),
  execute: async (input) => {
    switch (input.command) {
      case "search":
        return store.search(input.query, input.limit);
      case "save":
        return store.save(input.content);
    }
  },
});
```

Approval is per tool (`requireApproval`), not per command.

### Built-in tools

`shell`, `fetchUrl`, `writeFile` and `schedulerCreate` ask for approval by
default. `fetchUrl` reaches public hosts only unless its `OutboundPolicy` says
otherwise; the same policy (`checkOutboundUrl`, `outboundFetch`,
`createOutboundFetch`) guards any server-side fetch of a URL you did not write
yourself and connects to the address it checked, which defeats DNS rebinding.

| Factory                         | Description                                                                                           |
| ------------------------------- | ----------------------------------------------------------------------------------------------------- |
| `createFilesystemTools()`       | `readFile`, `writeFile` (atomic, `expectedSha256`), `listDir`, `statFile`, confined to a root         |
| `createShellTool()`             | Run an allowlisted program with argv (no shell), scrubbed env, group-kill on timeout                  |
| `createLayeredMemoryTool()`     | `memory` tool over a `MemoryStore`: `set`, `setWorking`, `recall`                                     |
| `createLlmTool()`               | One-shot LLM call from inside the agent                                                               |
| `subAgentTool()`                | Delegate to a sub-agent; each call runs as a child workflow (see [Sub-agents](#sub-agents))           |
| `createFetchUrlTool()`          | Fetch a public http(s) URL (SSRF policy, pinned DNS, size cap, approval)                              |
| `createWebSearchTool()`         | Web search                                                                                            |
| `createDurableSchedulerTools()` | `schedulerCreate` (approval, min interval, atomic per-thread cap), `schedulerList`, `schedulerCancel` |
| `createWriteToolTool()`         | Let the agent write and hot-load new tools at runtime                                                 |

`writeFile` and `writeTool` replace a file in one step (`writeFileAtomic`:
a `.<name>.<random>.tmp` file created exclusively beside the target, then
`rename`), so a reader on another process or host never sees an empty or
half-written file. For read → modify → write, `readFile` with
`withSha256: true` starts its result with `[sha256: …]` and `writeFile`
ends its result with the new content's hash; pass that as `expectedSha256`
and a write to a file that changed meanwhile returns a result starting with
`CONFLICT:` instead of overwriting. The check and the rename are two steps:
this shrinks the window for a lost update from the time an edit takes to
the moment between two system calls, it does not close it.

#### Data-analysis tools

`@promin/data-agent-tools` adds a pack for analytical questions over
DataFrames, CSV / Parquet / JSON files and DuckDB tables:
`createDataTools({ workspace: createDataWorkspace({ datasets, dataRoot }) })`
gives `list_datasets`, `describe_dataset`, `query_dataset`, `sql_query`
(read-only, DuckDB engine), `data_quality_check`, `diff_datasets` and an
approval-gated `export_dataset`. Results are dataset handles with a schema,
row count and bounded preview, never the rows; handles chain across calls
and are rebuilt from recorded recipes on replay. See its README.

`createFileToolRegistry({ dir })` (and `createFileModelCatalog`) follow
their directory with a file watcher and a poll (`pollIntervalMs`, default
5 s; `0`/`false` turns it off, and `watch: false` alone loads once). The poll
is what picks up files written through another host on a shared network
filesystem. A file is imported only after its content was read twice
unchanged (the initial load reads everything), imported once per content
hash, unloaded after two reads in a row found it gone, and dot files,
`*.tmp` and `*~` are ignored. `clock` injects the timer source.

### MCP servers

Tools from [Model Context Protocol](https://modelcontextprotocol.io) servers
become ordinary `AgentTool`s. The operator defines the servers
(`McpServerConfig`: a stdio `command` / `args` / `env` / `cwd`, or a Streamable
HTTP `url`); a recipe attaches them by name or names an http endpoint, never a
command:

```ts
import {
  McpClientPool,
  loadMcpToolsFromRecipe,
  resolveLocalAgent,
  type McpServerConfig,
} from "@promin/agent";

const servers: McpServerConfig[] = [
  {
    name: "github",
    transport: "stdio",
    command: "github-mcp-server",
    args: ["stdio"],
    credentialRef: "GITHUB_TOKEN", // SecretsStorage key, resolved per tenant
    credentialEnv: "GITHUB_PERSONAL_ACCESS_TOKEN",
    tools: ["search_issues", "get_issue"], // optional narrowing
  },
];
const pool = new McpClientPool(); // shared; closeAll() on shutdown

// recipe.backend.mcpServers = [{ server: "github" }]
const mcpTools = await loadMcpToolsFromRecipe({ recipe, servers, pool, secrets, scope });
const agent = await resolveLocalAgent(recipe, { ...deps, mcpTools });
```

The same scoped handle exposes the rest of the MCP client surface:

```ts
const handle = pool.server({ server: servers[0]!, namespaceId: "acme", resourceId: "u-1" });
const resources = await handle.listResources();
const templates = await handle.listResourceTemplates();
const contents = await handle.readResource({ uri: resources[0]!.uri });
const prompts = await handle.listPrompts();
const rendered = await handle.getPrompt({
  name: prompts[0]!.name,
  arguments: { topic: "durability" },
});
```

- **Names**: `<server>__<tool>`, valid for every provider
  (`^[a-zA-Z0-9_-]{1,64}---
  title: Agent API
  description: Durable turns, tools, memory, retrieval, approvals and delegation.

---

); a name with other characters or over 64 gets a
hash suffix. `tool.mcp` keeps the server and original MCP tool name.

- **Schemas**: the server's `inputSchema` is advertised as-is
  (`AgentTool.jsonSchema`) and input is validated against it with Ajv (the MCP
  SDK's validator) before the call — with a private Ajv instance per server
  and tenant, on a copy that keeps only structural keywords (types, bounds,
  `required`, `enum`/`const`, subschemas). `pattern`, `patternProperties` and
  `format` compile to backtracking regexes a hostile server could use to
  block the event loop, and no linear-time regex engine is available without
  a native build, so the server validates them itself; `$id`, `default`,
  `examples`, `x-*` and unknown keywords are dropped too. A `$ref` must be a
  JSON pointer that walks only through subschema keywords; any other `$ref`
  (external, or into data such as `#/default`) turns validation off for that
  tool. Output schemas are never compiled (agents read content blocks, not
  `structuredContent`).
- **Trust**: MCP tools require approval and are not idempotent unless the
  operator sets `requireApproval: false` / `idempotent: true` on the server.
  Tool names over 128 characters or with control characters are skipped;
  names and descriptions shown to the model are flattened, capped (description
  1 024 characters) and labelled; results reach the model fenced as untrusted
  reference data. A server exposes at most `maxTools` tools (default 128) and
  256 KB of schema; `tools/list` stops after 16 pages / 1 024 tools and runs
  under one `timeoutMs` deadline.
- **Pool**: clients are keyed by a hash of the server config, the tenant
  namespace and the resolved credential, so two tenants (or two configs that
  share a name) never share a connection, a process, a token or a validator;
  a new credential for the same server, namespace and credential scope (the
  resource or namespace it was found at) retires the old client, and tools
  loaded with the old credential fail with `McpCredentialRotatedError`
  instead of reconnecting with it. A client whose transport closed (a stdio
  server exited) or whose request failed below the protocol is replaced on
  the next call; for http servers a timed-out or aborted request does the
  same, which is what closes its response stream. Each call honors
  `timeoutMs` (default 60 s) and the engine's abort signal (the server is told
  to cancel); at most `maxConcurrentCalls` (default 4) run per client. Idle
  clients over `maxClients` are closed; after `closeAll()` the pool refuses
  new work.
- **stdio**: the server gets the MCP SDK's safe environment (`PATH`, `HOME`,
  …) plus its `env`, never the host's own; it runs in its own process group,
  which is killed when the client closes; its stderr goes to `onServerLog`.
- **HTTP**: every request (the POSTs and the SSE stream) goes through
  `createOutboundFetch`: public addresses only, pinned DNS, no redirects,
  responses capped at `maxResponseBytes` (8 MB), unless the operator sets
  `allowPrivateNetwork` on that server or passes an `outboundPolicy`.
- **OAuth**: an allowlisted HTTP server can name an `oauthProviderRef`.
  `McpClientPool({ resolveOAuthProvider })` resolves its SDK-compatible OAuth
  provider for the complete namespace/resource scope before connecting. Bearer
  `credentialRef` and OAuth are mutually exclusive; recipes cannot select a
  provider or receive its tokens.
  For interactive authorization-code flows, resolve the provider for the
  callback's same scope and call `completeMcpOAuth(&#123; server, authProvider,
authorizationCode &#125;)`; the next pooled request reconnects with its stored
  tokens. Static server headers are refused with OAuth so they cannot leak to
  a different authorization-server origin.
  The callback must validate the returned OAuth `state` against the value
  stored for that exact session before passing the code. Completion uses the
  outbound policy, response-size cap, timeout and optional abort signal.
- **Recipe endpoints**: `{ name, transport: "http", url, tools? }` entries are
  refused unless the host passes `recipeHttpServers: true`; they always
  require approval, expose at most 32 tools and never get a credential (a
  recipe isn't owned by the tenants that invoke it, so its URL must not
  receive their secrets).
- `loadMcpToolsFromRecipe` needs the caller's `scope`. `resolveLocalAgent`
  throws when a recipe attaches MCP servers but `deps.mcpTools` was not
  passed. `DefaultAgentToolCatalog({ mcp })` lists the servers' tools and
  reports the ones it could not list in `errors` as a code (the detail goes to
  `onError`).

### MCP endpoints

An MCP endpoint goes the other way: it publishes a host's tools, agents and
workflows to MCP clients. Its recipe's `tools` is a list of bindings, each
with an optional `name` and `description` that override what the client sees:

| Binding                                    | Exposes                                                             |
| ------------------------------------------ | ------------------------------------------------------------------- |
| `{ kind: "tool", tool, private? }`         | one tool: a shared tool by name, or one of the endpoint's own tools |
| `{ kind: "agent", agent, version? }`       | one tool: `{ message, threadId? }` in, the agent's answer out       |
| `{ kind: "workflow", workflow, version? }` | two tools: `<name>` starts a run, `<name>_status` reads one         |

`mcpEndpoint()` (the files the `./mcp` folder scanner loads) and
`McpEndpoint.builder()` write the same bindings with less ceremony:

```ts
import { McpEndpoint, mcpEndpoint } from "@promin/agent";

export default mcpEndpoint({
  title: "Support desk",
  tools: [
    "currentTime", // { kind: "tool", tool: "currentTime" }
    { agent: "support-bot" },
    { workflow: "refund", version: "3", name: "startRefund" },
  ],
});

const ops = McpEndpoint.builder("ops")
  .tool("listWorkflows")
  .agent({ agent: "triage", description: "Triage an incident." })
  .workflow("etl")
  .build();
```

The registry (`MCP_ENDPOINT_KIND`) checks bindings on write: a known `kind`, a
non-empty reference, a `name` an MCP client accepts, and `version` only on
agent and workflow bindings. `resolveMcpEndpointTools()` turns a version into
the tools to serve. A binding the host cannot serve is skipped with a code
rather than failing the endpoint: `not_found`, `disabled`, `name_taken`,
`invalid_name`, the tool refusals (`requires_approval`, `delegated`,
`capability_missing`), and `unsupported` for an agent or workflow binding when
the host passed no `agents` / `workflows` host (`McpEndpointAgentHost`,
`McpEndpointWorkflowHost`). The host decides which agents and workflows a
caller may see and run; Zorya implements both over its REST checks.

- **Agents**: the tool is scoped, so it needs a namespace and a resource
  (the resource owns the thread). Without `threadId` a new thread starts. The
  answer is `{ status: "completed", threadId, text, finishReason }`. A turn
  that stops on a tool approval answers
  `{ status: "awaiting_approval", threadId, approvals }` (tool-call id, tool
  name, input, expiry) at once instead of holding the call open; approvals are
  decided where the host decides them, not over MCP. A turn still running
  after `agentWaitMs` (default 5 minutes) answers `{ status: "running" }`.
- **Workflows**: the start tool's `input` follows the workflow's registered
  JSON Schema when the host has one (validated with the same sanitized Ajv as
  MCP servers' schemas), and is otherwise any JSON object (default `{}`). It
  answers `{ runId, status, ended, result?, error? }`. With `waitMs` it waits
  for the run to end, at most `maxWorkflowWaitMs` (default 60 s); without it,
  it answers right after the start. `<name>_status` takes `{ runId, waitMs? }`.
- **Cancellation**: a wait stops when the MCP request is aborted or its time
  is up. Only the wait stops: the agent turn and the workflow run are durable
  and go on; read them later with another message or `<name>_status`.

### Sub-agents

`subAgentTool()` is the one way an agent hands a task to another agent. Each
call runs the sub-agent's turn as a journaled child workflow of the calling
turn, with id `<caller workflow id>.<step>.<toolCallId>` and
`parentWorkflowId` set, so the runs list shows it under its caller (the engines
give tool calls without an id, or with a repeated one, a deterministic id). A
crash or replay of the caller re-attaches to the same child run instead of
starting a second one, and the child's own journal keeps finished steps from
running again. Cancelling the caller's turn or running past `timeoutMs` (counted
from the call's journaled start, suspended time included) stops the child; a
failed, refused or cancelled child comes back to the caller's model as a tool
error. Depth and the call chain travel in the child's workflow input (a
malformed frame fails the run): a call deeper than `maxDepth` (default 3) or
back into an agent already waiting on the chain is refused.

A sub-agent tool that needs approval is carried up to the root turn: in a
`LocalAgent` thread the approval is indexed under the thread with the id
`<child workflow id>:<toolCallId>`, shows in `thread.pendingApprovals()`, blocks
new turns, and its events reach the root turn's stream. `thread.resume(id)`
delivers the decision to the child and re-runs the root turn, which re-attaches
the child; the root commits its transcript once. Approvals are judged by the
root turn: a root that ended out of band closes them and cancels its orphaned
sub-agent runs.

A routed sub-agent's `load` throws `ChildWorkflowGoneError` when the callee is
gone for good (version removed, backend changed, disabled): the call fails and
an in-flight child run is cancelled. Any other `load` error is transient: the
caller parks and re-attaches later.

```ts
const researcher = subAgentTool({
  name: "researcher",
  description: "Research a question with web search and return a short report.",
  agent: { name: "researcher", llm, tools: { search }, systemPrompt: "You research." },
  timeoutMs: 120_000,
});
const lead = agentAction({ name: "lead", llm, tools: { researcher } });
```

`agent` is an `agentAction` config or an `Agent` (`LocalAgent` runs its turn as
the child; other agents are invoked inside it). A routed sub-agent picks its
callee per call with `route` / `load`: the agents network's `callAgent`
(recipes with `backend.network`) is one, resolving peers through the host's
async, scope-aware resolver. The tool runs only inside a durable turn
(`agentAction`, `LocalAgent`).

### Versioned registries

Agents, roles, skills, DAGs and prompt fragments all live in one kind of
store, `VersionedRegistry<TBody, TFilter>`: `InMemoryVersionedRegistry`
here, `SqliteVersionedRegistry` (`@promin/sqlite/agent`) and
`PostgresVersionedRegistry` (`@promin/postgres/agent`), each bound to a kind
(`AGENT_KIND`, `ROLE_KIND`, `SKILL_KIND`, `DAG_KIND`, `FRAGMENT_KIND`; the
`*AgentRegistry` / `*RoleRegistry` / … classes bind it for you). All pass
`versionedRegistryTestSuite` from `@promin/agent/testing`.

- **Immutable versions.** `register({ id, ...body })` stores a version;
  without `version` it reuses the version holding the same body or mints
  the next `v<n>`. Re-registering an existing version with another body is a
  `RegistryConflictError` (`version_conflict`). A label is never rebound:
  `unregister` leaves a tombstone, the sequence never restarts, and only the
  same body can bring a removed version back — so a pin like `tone@v1`
  never resolves to other text.
- **Active pointer.** The first version is active; later ones are drafts
  until `promote({ id, version })` (or `register({ promote: true })`).
  `get({ id })` answers the active version, `get({ id, version })` any live
  one, `versions({ id })` all live ones in registration order. Removing the
  active version activates `unregister({ promote })`, else the version that
  was active before it (never just the latest draft), else the latest one.
- **Compare-and-set.** Writes take `expectedActive` (the active version the
  caller read, `null` for "id must not exist"); a stale one is an
  `active_mismatch` conflict and writes nothing.
- **State.** `enabled` is the id's kill switch (`setEnabled`, or
  `register({ enabled })` in the same write as a version) — held for
  invocations, DAG nodes, the agents network, scheduled turns, queued
  webhook deliveries, role refs, skills and fragments. `trust` is a
  version's review state (`setTrust`) — `needs-review` skills and fragments
  never reach a model.
- **Listing.** `list({ filter, enabled, source, limit, cursor })` answers one
  active entry per id in id order, filtered in the store before the page is
  cut, with a `nextCursor`. `source: "file"` lists the file-managed ids.
- **Concurrency.** SQLite writes run in `BEGIN IMMEDIATE` transactions
  (several processes on one file take turns; set `busy_timeout`); Postgres
  writes take a per-id advisory lock.

```ts
const roles = new InMemoryRoleRegistry();
const v1 = await roles.register({
  id: "reviewer",
  definition: { systemPrompt: "Review.", tools: [] },
});
const v2 = await roles.register({
  id: "reviewer",
  definition: { systemPrompt: "Review carefully.", tools: [] },
  expectedActive: v1.version, // someone else's edit since → RegistryConflictError
});
await roles.promote({ id: "reviewer", version: v2.version });
```

A role layers fragments by id (`systemPrompt.layers: ["tone"]`, following the
fragment's active version) or pins one (`"tone@v2"`). Pinning a role version
(`role: { ref: { id, version } }`) pins its definition, not the fragments it
layers by bare id: a role version renders the same prompt forever only when
its layers are pinned too (the dashboard's layer picker pins with one
click). Skills pin the same way through `skills: [{ id, version }]`. The folder scanners
(`startAgentScanLoop`, `startSkillScanLoop`, `startFragmentScanLoop`, one
shared `startScanLoop`) register a changed file as a new version with
`source: "file"` and leave unchanged files alone. A changed file becomes
active when the active version is a file-written one; when a version an
operator authored is active, the file's version waits as a draft. With
`sync` they remove only versions they wrote — never an operator's — and
nothing after a scan that could not read every file (an empty, unparsable
or misnamed file is a scan error).

The loops can run on several hosts over one shared folder and one registry:

- New content is applied once two ticks in a row read the same bytes, so a
  file caught mid-write is never registered; it is listed in the tick's
  `pending` meanwhile. The first tick applies everything it reads — await
  `tick()` at boot and the files are registered before the host serves.
- Dot entries, `*.tmp` and `*~` files are never scanned, and module files
  are imported per content hash (an edit always re-imports).
- Every write is a compare-and-set on the active version the scan read; a
  lost race is a warning and the entry is decided again on the next tick.
- When the file's text is stored but another file-written version is active
  (a host with an older view of the folder put its text back), the next
  scan that reads the current text makes its version active again. A
  rollback to an earlier _file-written_ version is therefore undone while
  the file still holds the newer text: pin with an operator-authored
  version or a promotion gate (`canAutoPromote`).
- `sync` removes an id only after `syncAfterMisses` (default 3) complete
  scans in a row without its file, and never a disabled entry's last
  version. A one-shot `applyDiscovered({ sync: true })` without
  `syncMisses` still removes at once.

Agentic DAGs (`createDagWorkflow`) give every node a required `kind`. Agent nodes
run as child runs named `<dag run>.node-<id>`; transform nodes do deterministic
plumbing without an LLM. Agent nodes may declare a JSON Schema `output`, fan out
over an array with `forEach`, or run a bounded `repeat` loop. Edges use the same
condition language as transform filters and repeat termination, while `join`
selects all-or-any incoming routing.

A run names a registered DAG (`{ dagId, version, initialInput, scope }`) and reads
the recipe from the `DagRegistry` in its first journaled step. A node starts as
soon as its own upstream nodes have settled, and the result reports spend,
duration, item counts and iteration counts in `nodeStats`. A node failing with
`onError: "abort"` stops the running nodes and starts no new ones. Node turns
refuse approval-gated tool calls by default with "requires approval; not
available in DAG runs". Set `approvals: "wait"` to suspend the node's child turn
and decide it from the signals inbox. Graphs can also use an `approval` node as
a zero-budget human gate. Register the DAG workflow once at boot under its fixed
name (`DAG_WORKFLOW_NAME`) so recovery resumes a run after a restart.

---

## Memory

`MemoryStore` is the agent's durable state, in three scopes (namespace → resource → thread): operator-authored static rules, facts, a markdown working-memory scratchpad, episodes (distilled summaries) and the thread's messages. `resolveContext` merges the scopes every turn and splits them by trust: the static rules become `instructions` (a system block after the persona, capped at `MAX_STATIC_RULES_CHARS`), while facts, working memory and episodes become `reference` — one fenced reference-data block sent as a user-role message, never as a system message, because users, tools and the model can all write it. `InMemoryMemoryStore` is the reference implementation; `PostgresMemoryStore` (`@promin/postgres/agent`) and `SqliteMemoryStore` (`@promin/sqlite/agent`) persist it.

Every fact records its provenance (`source`: `operator`, `user` or `model`). The `memory` tool writes `model` facts (at most `MAX_FACT_CHARS`) and scratchpads (at most `MAX_WORKING_MEMORY_CHARS`). `DefaultConsolidator.distillThread` extracts facts only from what the user said — tool results are left out of its transcript — and caps resource facts at `maxResourceFacts` (default `DEFAULT_MAX_RESOURCE_FACTS`, 50), evicting only the oldest `model` facts.

Facts keep their history. A fact can replace a current fact in its scope (`FactInput.supersedes`): the store retires the old one in the same write (`retiredAt`, `supersededBy`), and `list*Facts` returns current facts only unless called with `{ includeRetired: true }`. The `memory` tool's `set` takes `supersedes` (an id printed by `recall`) but only for facts the model wrote itself, so text injected into a prompt cannot erase what an operator or user stated. After each distill, `DefaultConsolidator` asks the LLM (`reconcileFacts`, default on; `reconcilePrompt` overrides the prompt) which current `model` facts the new facts contradict and retires them; operator and user facts are never offered to that call, and a failure of it just appends the new facts.

`MemoryStore.importThreadFacts` copies facts with their full stored record (`FactImport`: timestamps, confidence, `retiredAt`, and `supersededByRef` resolved to the new ids within the batch). It exists for `LocalAgent.forkThread`, which uses it so a head fork keeps retired facts and supersession chains; `FactInput` stays text, source, confidence and `supersedes`.

Facts carry a `confidence` (0..1, `FactInput.confidence`). It defaults by source (`DEFAULT_FACT_CONFIDENCE`: operator and user 1, model 0.6), the `memory` tool's `set` can lower or raise it, and a `model` fact is capped at `MAX_MODEL_FACT_CONFIDENCE` (0.9) so the agent cannot rate its own notes as certain as a person's words. `recall` uses it as the fact's importance, so it orders matches without ever deciding whether a fact matches. Episodes can now also be listed with `order: "decayedSalienceDesc"` (`halfLifeMs`, `now`), which the stores sort in SQL; `loadResolvedContext` uses it when the budget sets `episodeHalfLifeMs`.

Resources also have an entity graph: relations (`subject —predicate→ object`, `Relation`) kept per resource with `appendResourceRelation` / `listResourceRelations` / `deleteResourceRelation`. An entity is just a name that appears in a relation, matched case-insensitively (`normalizeEntityName`), and the same triple is stored once; there is no separate entity table, no aliases and no link from a fact to an entity. The consolidator fills the graph too: the distill reply carries `relations`, which `DefaultConsolidator` writes as `model` relations (no extra LLM call, at most 8 per distill and `MAX_RELATIONS_PER_RESOURCE` per resource, `extractRelations: false` turns it off). Distilled `facts` may be `{text, confidence}` objects as well as plain strings; the stated confidence is stored (capped like any model fact) and a fact without one gets the default. The `memory` tool's `link` writes a `model` relation (at most `MAX_RELATIONS_PER_RESOURCE` per resource), `unlink` removes only relations the model wrote, and `recall` appends a "Related entities" section with the relations within two hops of any entity the query names (`relationNeighborhood`). Relations are untrusted reference data like facts and never reach the prompt except through `recall`.

The caps are enforced by the store, atomically: `appendResourceRelation` takes `maxRelations` and `recordResourceRuleProposal` takes `maxPending`, and a write past either throws `MemoryLimitError` with nothing written (so concurrent writers cannot overshoot). `appendResourceStaticRule` appends a bullet to `staticRules` as one atomic read-modify-write, so concurrent appends or an operator edit cannot lose each other. `approveResourceRuleProposal` (what `approveRuleProposal` calls) checks the proposal is still pending, appends the rule and marks it approved as one atomic step, so a proposal someone rejected a moment earlier never becomes a rule. A custom `MemoryStore` must do the same; `memoryStoreTestSuite` checks it under concurrent writers. `newFact` and `newEpisode` build the records every store inserts, so use them instead of re-implementing the defaults.

**Memory profile.** `memoryProfile({ store, preset })` describes the whole memory setup in one validated value, so it is not spread over the agent, the `memory` tool, the consolidator and the context budget. Presets: `minimal` (the model keeps facts and notes; the consolidator only summarizes; no episodes in the prompt), `standard` (default; adds retiring contradicted facts, the entity graph, and episodes in the prompt) and `full` (adds rule proposals). Tune with `.recall({ sources, embedder, recencyHalfLifeMs, onEmbedderError })`, `.consolidate({...DefaultConsolidator options} | false)` and `.context({ maxEpisodeTokens, episodeHalfLifeMs, ... })`; the builder is immutable and `build()` throws on options that cannot work (a non-positive half-life, no recall sources, a replaced `distillPrompt` with `extractRelations` or `ruleProposals` on). Pass the result as `LocalAgentConfig.memoryProfile`; it replaces `memory`, `memoryEmbedder`, `memoryRecall`, `consolidatorOptions` and `contextBudget`, and setting one of those next to it throws. `memoryRecall` and `consolidatorOptions` can also be set on their own, which is how recall sources, the recency half-life and the consolidator options reach the auto-attached tool and consolidator without a profile. With `.consolidate(false)`, `compactThread` and `distillThread` throw and `autoDistill` must be unset.

**Different stores for different parts.** `.relationsIn(store)` and `.ruleProposalsIn(store)` serve the entity graph and the rule proposals from another backend (a graph database, say); the rest stays on the main store. Each takes only its slice of `MemoryStore` (`RelationStore`, `RuleProposalStore`), and `composeMemoryStore` does the routing. The backends are independent: there is no transaction across them, and removing a resource from the main store does not remove its rows elsewhere. With `ruleProposalsIn`, approval cannot be one step either: the proposal is decided first and the rule appended after, so a failure in between leaves a proposal approved without its rule, never a rule from a rejected one. The slices are by capability, not by layer, because facts, episodes and `resolveContext` have to read and supersede each other in one store. A vector backend is not part of this yet: `recall` embeds candidates on the fly (bounded and cached), with no persistent index.

The consolidator also learns procedure, without ever writing an instruction itself. The distill reply carries `corrections`: standing instructions the user gave the agent ("keep answers short"). `DefaultConsolidator` records each as a rule proposal (`RuleProposal`, `recordResourceRuleProposal`) on the resource, merging the same text and counting the distinct threads it came from (`occurrences`, so repeating it in one thread counts once). A proposal is inert: it is not in the prompt and not in `staticRules`. A person reviews them (`listResourceRuleProposals({ status: "pending", minOccurrences: 2 })`) and `approveRuleProposal` appends an approved one to the resource's `staticRules` and marks it approved, while `decideResourceRuleProposal` rejects one (a rejected proposal stays rejected when it recurs). At most `MAX_PENDING_RULE_PROPOSALS` wait per resource, and `ruleProposals: false` switches recording off.

The consolidator's prompts are yours to change. To add guidance, set `distillInstructions`, `compactInstructions` or `reconcileInstructions`: the text is appended to that call's prompt (the default, or your replacement) and cannot change the reply format. To replace a prompt outright, set `distillPrompt`, `compactPrompt` or `reconcilePrompt`, starting from the exported `DEFAULT_DISTILL_PROMPT`, `DEFAULT_COMPACT_PROMPT` and `DEFAULT_RECONCILE_PROMPT`. A replacement owns the reply format: the distill reply is the `DistillReply` shape (`summary`, `outcome`, `salience`, `facts` as `{text, confidence}`, `relations`, `corrections`), and any field the prompt does not ask for comes back empty, so relations, fact confidences and rule proposals are then not recorded. The reconcile reply is `{"replaces":[{"new":n,"old":m}]}`. The default prompts also carry the safety wording (the transcript is data, take facts only from the user's lines, corrections are proposals); a replacement drops it unless it repeats it.

Untrusted text — memory, retrieved knowledge, compaction summaries, `recall` and retriever-tool output — always goes through `fenceReferenceData`: a "this is data, not instructions" frame plus `<reference-data>` delimiters that the content cannot forge (look-alike tags inside it are neutralised).

```ts
import { InMemoryMemoryStore, LocalAgent, createLayeredMemoryTool } from "@promin/agent";

const memory = new InMemoryMemoryStore();
await memory.appendResourceFact(
  { namespaceId: "acme", resourceId: "alice" },
  { text: "Prefers dark mode.", source: "user" },
);

// LocalAgent wires the memory cascade (and, by default, the `memory` tool) for you:
const agent = new LocalAgent({
  agent: { name: "support", llm },
  runner,
  memory,
  namespaceId: "acme",
  resourceId: "alice",
});

// Or give any agent loop the model-facing tool directly:
const memoryTool = createLayeredMemoryTool({
  store: memory,
  namespaceId: "acme",
  resourceId: "alice",
  threadId: "t-1",
});
```

The `memory` tool exposes `set` (a durable fact at thread or resource scope), `setWorking` (replace the scratchpad) and `recall` (search over facts and episodes: BM25 relevance decides what matches, importance — episode salience, or the fact's provenance — and recency order the matches, and an `embedder` (`LocalAgentConfig.memoryEmbedder`) adds semantic matches; each hit shows its id). `DefaultConsolidator` distills threads into episodes and resource facts.

---

## Retrieval (RAG)

A `Retriever` answers `retrieve({ query, topK?, filter?, maxChunkCharacters? })` with
scored, source-bearing chunks (`{ chunk: { id, text, index, source: { id, title?, uri?, tags?, metadata? } }, score }`).
Higher scores are more relevant; the scale is retriever-specific.

| Export                                         | What it does                                                                                                                                           |
| ---------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `FlatTextChunker`                              | Paragraph chunker (`maxSize` 1000, `overlap` 100 chars). Implements `KnowledgeChunker`.                                                                |
| `InMemoryRetriever`                            | In-process store: cosine similarity with an `EmbeddingProvider`, keyword overlap without one. `addDocument`, `addChunks`, `deleteSource`.              |
| `PgVectorRetriever` (`@promin/postgres/agent`) | pgvector table: `ensureSchema({ createExtension?, index? })`, `addDocument`, `addChunks` (upsert by chunk id), `deleteSource`, cosine search.          |
| `createRetrieverTool`                          | Wraps a retriever as an agent tool (default name `search_knowledge_base`). Sources land in the model text and in the tool result's `sources` metadata. |
| `InMemoryRetrieverRegistry`                    | `RetrieverRegistry` of live retrievers keyed by id (global, or within a namespace), with description / tags / metadata for catalogs.                   |

```ts
import { InMemoryRetriever, LocalAgent } from "@promin/agent";

const docs = new InMemoryRetriever({ embeddings: myEmbeddingProvider });
await docs.addDocument({ id: "returns", title: "Returns", text: returnsPolicyMarkdown });

const agent = new LocalAgent({
  agent: { name: "support", llm },
  runner,
  retrievers: {
    // A bare retriever becomes a `search_docs` tool the model calls on demand.
    docs,
    // A binding can instead inject results as context before every turn, or both.
    policy: {
      retriever: policyRetriever,
      mode: "tool-and-context",
      topK: 4,
      filter: { tags: ["public"] },
    },
  },
});
```

Binding modes (`AgentRetrieverBinding.mode`):

- `tool` (default) — a search tool named `name ?? retrieverToolName(id)` (`search_<id>`; the id `default` maps to `search_knowledge_base`). A tool already on the agent with the same name wins.
- `context` — the turn's task is searched before every turn (one-shot and thread) and the hits are added as a fenced reference-data message (user role, never system) right before the task. It rides in the workflow input, so replays see the same context, and it is never persisted to the thread history.
- `tool-and-context` — both.

`topK`, `filter`, `maxChunkCharacters`, `includeSources` and `includeScores` apply to both paths. The binding's `filter` is merged over a filter the model passes to the tool: tags are combined and the binding's metadata keys win, so the model cannot widen a tenant scope.

Recipes reference retrievers by id in `backend.knowledge` (`AgentKnowledgeRecipe`: `id` plus the binding options above). `resolveLocalAgent` looks each id up in `deps.retrievers`, a plain `{ id: Retriever }` map or a `RetrieverRegistry`, and throws when one is missing. A registry row is global (no `namespaceId`, visible to every namespace) or belongs to one namespace (a managed knowledge base); the resolver reads it from `deps.namespaceId`, where a namespace row shadows a global one with the same id:

```ts
const retrievers = new InMemoryRetrieverRegistry([
  { id: "docs", retriever: docs, description: "Product docs", tags: ["public"] },
  { id: "handbook", namespaceId: "acme", retriever: acmeHandbook },
]);
// Binds `docs` and acme's `handbook`; in another namespace `handbook` is missing.
const agent = await resolveLocalAgent(recipe, {
  runner,
  llm,
  tools,
  retrievers,
  namespaceId: "acme",
});
```

`retrieverRegistryTestSuite` (from `@promin/agent/testing`) checks a custom `RetrieverRegistry`.

---

## Context compaction

**In a turn.** A long turn (many tool steps) grows the messages sent on every think step. With `compaction: { maxTokens }` on the engine config, when the next step is estimated over `maxTokens` — the larger of a chars/4 estimate (`estimateTokens` to replace it) and the provider's reported usage of the previous step — the turn's older steps are folded into one summary:

- The seed (system prompt, history, reference data, the user task) is never compacted, and the most recent `keepRecentSteps` (default 2) tool steps stay verbatim. A step is an assistant message with its tool calls plus their results, so no tool call ever loses its result.
- The summary is one fenced reference-data message (`source="turn-summary"`, user role, never `system`) right after the task. A later compaction folds the previous summary into the new one, so there is always at most one.
- A compaction folds the fewest old steps that bring the estimate (with the summary at its cap) down to `targetRatio * maxTokens` (default 0.6), so the next one is several steps away.
- The summary request is plain text — the steps fenced as reference data, no tools, no tool blocks — sent to `compaction.llm` (default: the agent's `llm`) with `compaction.prompt` (default `TURN_SUMMARY_PROMPT`), retried per `llmRetry`. With `summarize: false`, or when the call still fails, a deterministic digest of the calls and their results is used. Either is capped at `summaryMaxTokens * 4` characters (default 15% of `maxTokens`, 64–1024 tokens), keeping the most recent lines.
- The summary call counts like a think: in `result.usage`, as an `llm.call` event with `purpose: "compaction"`, in the `llm.*` metrics (label `purpose=compaction`) and as a `compaction` span of the turn's trace.
- Nothing fires while there is nothing to compact: until a step ages out of the kept window, an over-budget turn goes on uncompacted. When a compaction can't bring the step under `maxTokens` (the seed or the kept steps alone are too big), the turn emits `compaction.ineffective` once and compacts again only every few steps.
- `AgentResult.messages`, `onStep`, `afterTurn` and a LocalAgent run's `messages` see the compacted list; `turnMessages`, `toolCalls` / `toolResults` and the thread transcript see every step.
- The config is validated when the turn is built (finite positive numbers, `targetRatio` ≤ 1, `keepRecentSteps` an integer ≥ 1).
- The cut is journaled in `plan-<n>` and the summary in `compact-<n>`, so a replay rebuilds the same messages without calling the summary LLM again. The turn's transcript (`turnMessages`, what a thread persists) is never compacted.

**Across turns.** A thread turn is seeded from `MemoryStore.resolveContext`, which reads only the message tail that fits `contextBudget.maxMessageTokens` (whole turns, oldest dropped first). Resource episodes are injected only with `contextBudget.maxEpisodeTokens`; set `contextBudget.episodeHalfLifeMs` to rank them by salience that fades with age (floor 20% of the stored value) instead of the stored value, so a recent episode can outrank an older, more salient one. `autoCompact` / `compactThread` fold older messages into the thread's compaction episode, and `resolveContext` renders the latest one (fenced as reference data) in place of the messages it covers:

- Compaction is incremental: each run summarises the previous summary plus the messages after it, never the whole thread again. The kept tail (`keepRecent`, default 10) always starts at a user message, so a turn is never split. Summaries are capped at `summaryMaxTokens * 4` characters.
- `distillThread` writes one resource episode per thread (a forced re-distill replaces it) plus durable user facts. A long transcript is summarised in chunks of `maxChunkChars`, each call carrying the running summary.
- Consolidation calls use the agent's `llmRetry`, `rateLimiter`, `clock`, `metrics` and `costs` (labels `purpose=consolidation`, `operation=compact|distill|reconcile`); token usage lands on the episode as `metadata.usage`, and `onLlmCall` reports each call.
- Distills (manual and `autoDistill`) are capped by `distillRateLimit` (default `DEFAULT_DISTILL_RATE_LIMIT`: 30 per user, 1 000 per namespace, per hour; `false` turns it off). The count is reserved atomically in the memory store (`reserveConsolidation`), so concurrent distills on any number of processes never overshoot; a failed distill gives its slot back. Over the cap, `ConsolidatorRateLimitError` carries `retryAfterMs`.
- A memory store failure while resolving the context fails the turn; a context-mode retriever that throws or exceeds its `timeoutMs` (default 10 s) is skipped instead — the knowledge block notes the missing source and the run emits a `retriever-failed` event.

---

## LLM adapters

All adapters implement `LLMProvider` and are interchangeable.

### anthropic

```ts
import { anthropic } from "@promin/agent";

const llm = anthropic("claude-sonnet-4-6", {
  apiKey,
  maxTokens: 4096,
});
```

Automatically enables prompt caching (system + tools prefix is cached). For extended thinking, pass `thinkingBudgetTokens` in `LLMChatParams`. An explicit `maxTokens` takes priority. The adapter reduces the thinking allowance to fit and disables thinking if fewer than 1,024 thinking tokens fit.

### openai / gemini / ollama / llamacpp

```ts
import { openai, gemini, ollama, llamacpp } from "@promin/agent";

const gpt = openai("gpt-4o", { apiKey: openaiKey }); // any compatible server: baseUrl "https://host/v1"
const flash = gemini("gemini-2.5-flash", { apiKey: geminiKey });
const local = ollama({ model: "llama3", baseURL: "http://localhost:11434" });
const cpp = llamacpp({ baseURL: "http://localhost:8080" });
```

Image and file parts map to each provider's native format; see [Images and files](#images-and-files). Every HTTP adapter accepts `timeoutMs` (default 10 minutes, covering the whole request including the stream), `clock` and `fetch`; the request also aborts on `LLMChatParams.signal`. Failures are typed: `LLMHttpError` (`status`, `retryAfterMs`, `provider`, `body` excerpt) for HTTP errors and errors streamed after a 200, `LLMTimeoutError`, `LLMStreamInterruptedError` when a stream ends early, and `LLMConnectionError` when a client library reports that the API could not be reached. Tool arguments the model sent as malformed or truncated JSON arrive as `ToolCall.inputError`; the agent returns it to the model as the tool result instead of running the tool.

`LLMUsage.inputTokens` never includes cached input: adapters report cache reads as `cacheReadTokens` (and Anthropic's cache writes as `cacheWriteTokens`), so the prompt total is the sum of the three. `reasoningTokens`, when a provider reports it, is already counted in `outputTokens`.

### openaiResponses

The OpenAI Responses API (`/v1/responses`), for OpenAI's reasoning models and the features only that API has:

```ts
import { openaiResponses } from "@promin/agent";

const llm = openaiResponses("gpt-5", {
  apiKey: openaiKey,
  reasoning: { effort: "medium", summary: "auto" },
});
```

Streaming and non-streaming; function tools and their outputs (`function_call` / `function_call_output` items); images and PDFs as `input_image` / `input_file` (inline or by URL); usage with cached input (`cacheReadTokens`) and reasoning tokens (`reasoningTokens`); `x-ratelimit-*` headers as `rateLimitHint`; errors as `LLMHttpError` with the status an error code stands for (a failed response with `rate_limit_exceeded` is a 429, `server_error` a 500), so the wrappers below classify it like every other adapter. `thinkingBudgetTokens` picks a reasoning effort when `reasoning.effort` is unset.

Requests are stateless: `store: false` with `include: ["reasoning.encrypted_content"]`. Reasoning items come back encrypted and are kept on the assistant message as `ThinkingBlock`s (format `"openai-responses"`), then sent back with the function calls they led to, which reasoning models need to continue a tool-calling turn. Chaining with `previous_response_id` would instead make each call depend on a response OpenAI stores for a limited time (and not at all under zero data retention); a durable turn that is replayed, recovered on another replica or retried later would then fail. Thinking blocks from other providers are not sent, and the Anthropic adapter skips these, so a turn can fail over between them.

### Any AI SDK provider

[`@promin/ai-sdk`](https://github.com/spilne/promin/blob/main/packages/ai-sdk/README.md) wraps any AI SDK language model provider (LanguageModelV4) as an `LLMProvider`, and its embedding models as an `EmbeddingProvider`, with tools, streaming, content parts, reasoning, usage and error classification mapped:

```ts
import { openai } from "@ai-sdk/openai";
import { aiSdkLLM, aiSdkEmbedding } from "@promin/ai-sdk";

const llm = aiSdkLLM(openai("gpt-5-mini"));
const embedder = aiSdkEmbedding(openai.embedding("text-embedding-3-small"));
```

`@promin/agent` does not depend on the AI SDK; install `@promin/ai-sdk` and the provider packages you use.

### routerLLM

Route each call to a different model based on a predicate:

```ts
import { routerLLM } from "@promin/agent";

const llm = routerLLM([
  { when: (p) => p.messages.length > 60, use: longContextModel },
  { when: () => true, use: defaultModel },
]);
```

`twoSpeedLLM` is the cost-optimizing preset: a cheap/fast model for synthesis steps, a capable one for reasoning. It is `routerLLM([{ when: isToolResultStep, use: fast }, { when: () => true, use: capable }])`:

```ts
import { twoSpeedLLM } from "@promin/agent";

const llm = twoSpeedLLM({
  capable: anthropic("claude-opus-4-7", { apiKey }),
  fast: anthropic("claude-haiku-4-5-20251001", { apiKey }),
  // Optional override (true → fast). Default: isToolResultStep — the last
  // non-system message is a tool result.
  when: (p) => false,
});
```

### resilientLLM

Retry transient errors with backoff, then fail over along a fallback chain:

```ts
import { resilientLLM, ALL_LLM_ERROR_CLASSES } from "@promin/agent";

// Retry the primary; on quota exhaustion or context overflow switch to the backup.
const llm = resilientLLM(primary, { fallback: backup });

// Plain fallback chain: try each provider once, in order, on any error.
const chain = resilientLLM(primary, {
  transientRetries: 0,
  rateLimitRetries: 0,
  fallback: [backup, lastResort],
  fallbackOn: ALL_LLM_ERROR_CLASSES,
});
```

Errors are classified by `classifyLLMError`: 429 is `rate_limit`; 408, 409, 5xx (incl. Anthropic's 529), timeouts and interrupted streams are `transient`; 413 and "prompt too long" 4xx are `context_overflow`; other 4xx are `permanent`. A retry waits the server's `Retry-After` when it sent one (up to `maxRetryAfterMs`, default 60s — longer and the call fails over or throws), otherwise `backoffMs`. `fallbackOn` (default `["rate_limit", "context_overflow"]`) lists the error classes that move the call to the next provider; each fallback starts with a fresh retry budget. A stream that already yielded chunks is not replayed unless `retryAfterPartial` is set, since the caller would see duplicate output.

### rotatingLLM

Distribute load across N providers (typically multiple API keys for the same model) and transparently failover on 429:

```ts
import { rotatingLLM, InMemoryCapacityStore } from "@promin/agent";

const llm = rotatingLLM([
  anthropic("claude-sonnet-4-6", { apiKey: keyA }),
  anthropic("claude-sonnet-4-6", { apiKey: keyB }),
  anthropic("claude-sonnet-4-6", { apiKey: keyC }),
]);
```

Selection: when slots report `LLMResponse.rateLimitHint.remainingTokens` (Anthropic does), `rotatingLLM` picks the slot with the most headroom. Otherwise it round-robins. Set `strategy: "round-robin"` to force it.

Failover: a 429 puts the slot in cooldown in a `CapacityStore` (for the response's `Retry-After`, or 60s without one) and the call retries against the next available slot. Near-zero `remainingTokens` cool the slot down proactively until the provider's reset, before the next 429 fires (`exhaustionTokenThreshold`, default `1000`).

#### Key rotation across replicas

With one process, the default `InMemoryCapacityStore` is enough. With several replicas, give them a shared store so a 429 hit by one replica takes the key out of rotation for all of them, instead of each replica finding the exhausted key on its own:

```ts
import { PostgresCapacityStore } from "@promin/postgres/agent";
import { RedisCapacityStore } from "@promin/redis/agent";

const llm = rotatingLLM(slots, {
  capacityStore: new PostgresCapacityStore({ db, pool: "anthropic-sonnet" }),
  // or: new RedisCapacityStore({ redis, pool: "anthropic-sonnet" })
  slotId: (_provider, i) => `key-${i}`,
  onCapacityStoreError: (err) => log.warn("capacity store unavailable", err),
});
```

- Cooldowns are durations. The shared stores add them to the database server's clock (`clock_timestamp()` in Postgres, `TIME` in Redis) and compare there, so replicas never compare their own clocks. A mark is atomic and keeps the later end: a shorter cooldown never shrinks a longer one.
- Every replica of one pool must use the same `pool` name and the same slot ids. Ids default to the slot's index (`slot-0`, ...), so list the keys in the same order everywhere or pass `slotId`. Pools with different keys need different `pool` names.
- Only cooldowns are shared. `remainingTokens` hints stay per process; they spread load, while the shared cooldown is what prevents a 429 storm.
- The store is read once per call. If it is unreachable, the call goes on with the process's own view and `onCapacityStoreError` is told; an LLM call never fails because of the store.
- A custom store implements `CapacityStore` (`markExhausted({ slotId, cooldownMs })`, `getExhausted()` returning the time left per slot) and should pass `capacityStoreTestSuite` from `@promin/agent/testing`.

### ModelCatalog

When agents are authored as data — recipes with `backend.model = { provider, id }` — the host needs a way to translate that string pair to a live `LLMProvider`. `ModelCatalog` is that bridge:

```ts
import { InMemoryModelCatalog, anthropic } from "@promin/agent";

const catalog = new InMemoryModelCatalog([
  {
    provider: "anthropic",
    id: "claude-sonnet-4-6",
    displayName: "Claude Sonnet 4.6",
    contextLimit: 200_000,
    capabilities: ["chat", "tools", "vision", "thinking"],
    costTier: "mid",
    llm: anthropic("claude-sonnet-4-6"),
  },
]);

await resolveLocalAgent(recipe, {
  // ...
  llm: (provider, id) => catalog.get(provider, id)?.llm ?? fallback,
});
```

Give an item `pricing` (`ModelCostRates`, USD per million tokens) and pass `costs: catalogCostRegistry(catalog)` to `resolveLocalAgent` to price its turns for cost budgets.

The runtime-only `llm` field is stripped by `catalog.serialize()` so the catalog can be safely returned over HTTP — Zorya exposes `GET /api/agents/_catalog/models` to populate the designer UI's model dropdown without leaking provider closures or API keys.

For folder-driven discovery (one file per model, hot-reload on change), use `createFileModelCatalog({ dir })` — same shape and ergonomics as `createFileToolRegistry`, including the poll (`pollIntervalMs`) that picks up files written through another host.

---

## Evals

Evaluation lives in [`@promin/evals`](https://github.com/spilne/promin/blob/main/packages/evals/README.md): datasets, targets
(`agentTarget` runs any `Agent`), scorers (exact / regex / JSON / tool
trajectory / retrieval recall / budget / LLM judge), run history, versioned
eval suites and promotion gates.

```ts
import { agentTarget, exactMatch, inlineDataset, runEval } from "@promin/evals";

const summary = await runEval({
  dataset: inlineDataset({ cases: [{ id: "sum", input: "What is 2+2?", expected: "4" }] }),
  target: agentTarget({ id: "math-bot", agent: () => resolveLocalAgent(recipe, deps) }),
  scorers: [exactMatch],
});
```

---

## Terminal UI

For building interactive console applications. The Node TTY kit lives on its own subpath so server and library consumers don't load it:

```ts
import { Terminal, ChatTerminal, ConsoleRunner, MarkdownRenderer } from "@promin/agent/terminal";
```

| Class              | Description                                                                                   |
| ------------------ | --------------------------------------------------------------------------------------------- |
| `Terminal`         | Spinner, prompt animation, synchronized output, panes, tree views.                            |
| `ChatTerminal`     | Readline REPL with tab-completion, multi-line input (`\` continuation), Shift+Enter newlines. |
| `ConsoleRunner`    | Wraps `runTurn` with abort signal, retry, and streaming; manages Ctrl+C behavior.             |
| `MarkdownRenderer` | Streaming syntax-highlighted Markdown renderer for terminals.                                 |

See `packages/agent/src/examples/console-chat.ts` for a complete REPL example.

---

## Turn events

Pass a `SessionEventBus` as `bus` to `agentAction` (`LocalAgent` wires one per run and turns its events into `fullStream`):

```ts
import { SessionEventBus, agentAction } from "@promin/agent";

const bus = new SessionEventBus();
bus.subscribe((event) => console.log(event.type, event));
const turn = agentAction({ name: "my-agent", llm, bus });
```

Event types: `turn.start`, `turn.end`, `turn.aborted`, `turn.failed`, `llm.call`, `llm.retry`, `token.delta`, `tool.start`, `tool.progress`, `tool.end`, `tool.stale`, `compact`, `approval.requested`, `approval.decision`, `stall.detected`, `step_limit.hit`, `budget.exceeded`.

---

## Observability

Agents emit OpenTelemetry traces and metrics through `@opentelemetry/api`
only, as structural types: `@promin/agent` has no OpenTelemetry dependency.
The host registers an SDK and an exporter, so spans and metrics reach any
OTLP backend (an OpenTelemetry Collector, Grafana Tempo, Jaeger, Datadog, or
LLM observability tools that accept OTLP, such as Langfuse or Phoenix). On
Zorya, one `observability` setting wires all of this (see the Zorya README).

### Traces (GenAI semantic conventions)

Every completed turn records a timed `TurnTrace`. Pass a `traceExporter` in
the agent config to export it once as a journaled, best-effort activity: a
crash during export may retry it (deduplicate by `workflowId`), and export
failures never fail the turn (`onError` observes them, `timeoutMs` bounds a
hung exporter, default 5000 ms).

`createOpenTelemetryAgentTraceExporter` names spans and attributes after the
OpenTelemetry GenAI semantic conventions:

```text
invoke_agent {agent}          the turn       (gen_ai.operation.name = invoke_agent)
├─ chat {model}               each LLM call  (chat, SpanKind CLIENT)
├─ execute_tool {tool}        each tool call (execute_tool, ERROR status when it failed)
├─ promin.approval {tool}     each approval wait
└─ promin.compaction          a compaction without an LLM call (a summarizing one is a chat span)
```

Children carry the journaled start time and duration, so a resumed or
replayed turn reports its original timings.

| Attribute                                                                                                                                                          | On           |
| ------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------ |
| `gen_ai.operation.name`, `gen_ai.provider.name`, `gen_ai.request.model`                                                                                            | turn, chat   |
| `gen_ai.agent.name`, `gen_ai.agent.id` (recipe id), `gen_ai.conversation.id` (thread)                                                                              | turn         |
| `gen_ai.usage.input_tokens` (cached included), `gen_ai.usage.output_tokens`, `gen_ai.usage.cache_read.input_tokens`, `gen_ai.usage.cache_creation.input_tokens`    | turn, chat   |
| `gen_ai.response.finish_reasons`                                                                                                                                   | chat         |
| `gen_ai.tool.name`, `gen_ai.tool.type`, `gen_ai.tool.call.id`, `error.type`                                                                                        | execute_tool |
| `promin.workflow.id`, `promin.namespace.id`, `promin.resource.id`, `promin.cost.usd`, `promin.agent.finish_reason`, `promin.agent.steps`, `promin.budget.exceeded` | turn         |

The conventions are still marked Development upstream, so every name lives
in one module pinned to a release (`GEN_AI_SEMCONV_VERSION`, `GEN_AI_ATTRIBUTES`,
`GEN_AI_SPAN_NAMES`, `GEN_AI_METRICS`, `PROMIN_AGENT_ATTRIBUTES`). Attributes
without a GenAI equivalent use the `promin.*` prefix.

```ts
import { trace } from "@opentelemetry/api";
import { createOpenTelemetryAgentTraceExporter } from "@promin/agent";

const traceExporter = createOpenTelemetryAgentTraceExporter({
  tracer: trace.getTracer("my-agent"),
  onError: ({ error }) => console.error("Agent trace export failed", error),
});
// Pass traceExporter (and llmProvider / llmModel for the model attributes)
// in LocalAgent's `agent` config or to agentAction.
```

The turn span parents on the active context. To join a caller's trace from
elsewhere, set `traceparent` in the agent config and pass `parentContext:
(ctx) =&gt; propagation.extract(ROOT_CONTEXT, &#123; traceparent: ctx.traceparent &#125;)`
(needs a registered propagator).

### What is captured by default, and content capture

By default spans carry identifiers, timings, token counts, cost, finish
reasons and tool names, never content. The thread id
(`gen_ai.conversation.id`) and resource id are a stable SHA-256 prefix
(`identifierSalt` makes it deployment-specific; `includeIdentifiers: true`
exports them raw). `filterAttribute` can drop or rewrite any attribute.

`captureContent` opts in to prompts and responses, recorded as span
attributes in the conventions' JSON message shape (OpenTelemetry span
attributes cannot hold structured maps, so values are JSON strings):

| Attribute                                               | On           | Content                                                                   |
| ------------------------------------------------------- | ------------ | ------------------------------------------------------------------------- |
| `gen_ai.system_instructions`                            | chat, turn   | leading system messages, `[{ type: "text", content }]`                    |
| `gen_ai.input.messages`                                 | chat, turn   | messages sent: `{ role, parts: [text / tool_call / tool_call_response] }` |
| `gen_ai.output.messages`                                | chat, turn   | the reply: `{ role: "assistant", parts, finish_reason }`                  |
| `gen_ai.tool.call.arguments`, `gen_ai.tool.call.result` | execute_tool | tool input (JSON) and result                                              |

```ts
createOpenTelemetryAgentTraceExporter({
  tracer,
  captureContent: {
    redact: ({ kind, text }) => text.replace(/\b\d{16}\b/g, "[card]"), // every text, by kind
    maxLength: 16_384, // per text part / payload; longer ones are cut and marked
    maxMessagesLength: 131_072, // per messages attribute; oldest input messages dropped
  },
});
```

`redact` sees each piece with its `kind` (`system_instructions`, `input`,
`output`, `tool_arguments`, `tool_result`) before truncation. When input
messages are dropped to fit, `promin.content.dropped_messages` says how many.
Results of tools that read the secrets vault (`createScopedTool` /
`createElevatedTool` with `secrets`) are never captured: they are replaced
with `[omitted: the tool reads vault secrets]` in the tool span and in every
later input message, before the content reaches the exporter. Thinking
blocks and compaction summaries are not captured.

### Metrics

`createOpenTelemetryAgentMetrics({ meter })` is an `AgentMetrics` over an
OpenTelemetry meter (`metrics.getMeter("@promin/agent")`). Pass it as
`metrics` in the agent config. It records:

| Metric                                                        | Kind                 | Attributes                                                                                   |
| ------------------------------------------------------------- | -------------------- | -------------------------------------------------------------------------------------------- |
| `gen_ai.client.token.usage`                                   | histogram, `{token}` | `gen_ai.operation.name`, `gen_ai.provider.name`, `gen_ai.request.model`, `gen_ai.token.type` |
| `gen_ai.client.operation.duration`                            | histogram, `s`       | `gen_ai.operation.name`, `gen_ai.provider.name`, `gen_ai.request.model`                      |
| `llm.calls`, `llm.tokens.*`, `llm.cost.usd`, `llm.latency.ms` | counters, histogram  | `provider`, `model` (+ `metricLabels`)                                                       |
| `tool.calls`, `tool.errors`, `tool.latency.ms`                | counters, histogram  | `tool`                                                                                       |
| `approval.requests`, `approval.decisions`                     | counters             | `outcome`                                                                                    |

Histograms use the conventions' recommended bucket boundaries. `llm.*`
metrics need `llmProvider` and `llmModel` in the config; `llm.cost.usd` needs
`costs`. Workflow metrics (runs, step durations, queue depth) come from
`createOpenTelemetryWorkflowMetrics` in `@promin/workflow/otel`.

<!-- @end -->
