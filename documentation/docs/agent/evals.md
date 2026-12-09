---
title: Agent evaluations
description: Datasets, scorers, live scoring and promotion gates.
---

<!-- @embed packages/evals/README.md -->

# @promin/evals

Agent evaluation for promin: run a dataset of cases against a target, score
every output, keep the run history, version eval suites like agent recipes,
gate agent promotion on the results, and score a sample of production
turns live.

Four seams, each an interface with defaults:

| Seam           | Built in                                                                                                                                               |
| -------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `EvalDataset`  | `inlineDataset`, `jsonlDataset`, `storedDataset`, `traceDataset` (production threads from a `MemoryStore`)                                             |
| `EvalTarget`   | `fnTarget`, `agentTarget` (any `Agent`), `recipeTarget` (a registered recipe via `resolveLocalAgent`)                                                  |
| `Scorer`       | `exactMatch`, `regexMatch`, `jsonMatch`, `setMatch`, `toolTrajectory`, `retrievalRecall`, `budget`, `llmJudge`, and the judge pack (see "Scorer pack") |
| `EvalReporter` | `consoleReporter`, `jsonReporter`                                                                                                                      |

A score is a 0..1 `value`; the runner derives `passed` from the scorer's
`threshold` (default 1), and a case passes when its pass rate across samples
reaches `passThreshold`.

## Running an eval

```ts
import { exactMatch, fnTarget, inlineDataset, runEval } from "@promin/evals";

const summary = await runEval({
  dataset: inlineDataset({
    id: "capitals",
    cases: [{ id: "fr", input: "Capital of France?", expected: "Paris" }],
  }),
  target: fnTarget({ id: "lookup", fn: (input) => answer(String(input)) }),
  scorers: [exactMatch],
  concurrency: 4, // 1..MAX_EVAL_CONCURRENCY concurrent target runs
  samplesPerCase: 3, // nondeterministic targets: a per-case pass rate
  passThreshold: 2 / 3,
  caseTimeoutMs: 30_000, // a sample past this is aborted and scored as failed
  signal, // aborting stops the run: EvalRunAbortedError with the finished cases
  reporters: [consoleReporter()], // onCaseResult fires as each case finishes
});
```

Out-of-range knobs (`concurrency: 0`, `NaN`, a threshold above 1) throw
`RangeError` instead of quietly running nothing. Timeouts go through the
`clock` (`WallClock`), so tests drive them with `FakeWallClock`.

`runMatrix` runs one dataset against several targets and diffs each against
the first (`RunDiff`: pass-rate delta, per-scorer deltas, per-case
improved / regressed). `defineEval({ name, data, target, scorers })` is the
short form for bare case arrays and functions.

### Agents as targets

```ts
const target = agentTarget({
  id: "support-bot",
  version: "v3",
  agent: () => resolveLocalAgent(recipe, deps), // a fresh agent per case
  invoke: { namespaceId: "evals", resourceId: "ci" },
});
```

The output is the agent's answer (structured output when it has a schema),
with the run's trace and token / cost metrics. `toolTrajectory` scores the
tool-call sequence; `retrievalRecall` scores the knowledge-base sources the
run retrieved against `expected.sources`; `budget` scores latency / cost /
token ceilings.

### Judges

`llmJudge({ judge, rubric })` (or `createLLMScorer` for a custom prompt)
asks an LLM for `{"value": 0..1, "reason": ...}`. The reply parser accepts
JSON, or a rating with its scale in the text (`85/100`, `8 out of 10`,
`85%`, a lone 0..1 number). Anything else — a bare `7` has no scale —
throws `JudgeParseError`, which the runner records as a failed score with
the reason instead of guessing.

## Run history

Pass `persist: { store, runId?, suiteId?, suiteVersion? }` and the run is
written as it happens: `start` (status `running`), `recordCase` as each case
finishes, `finish` with the totals (`completed`, or `cancelled` / `failed`).
`EvalRunStore` backends: `InMemoryEvalRunStore`, `SqliteEvalRunStore`
(`@promin/sqlite/evals`), `PostgresEvalRunStore` (`@promin/postgres/evals`). The first
ending wins: a cancelled run is never overwritten by a late completion.
`compareRuns({ store, baselineRunId, candidateRunId })` diffs two stored
runs.

## Eval suites

An `EvalSuite` is the serializable form of an eval — dataset, scorers and
run knobs as JSON — stored in a `VersionedRegistry` of kind
`EVAL_SUITE_KIND` (immutable versions, an active pointer, promote,
compare-and-set; `InMemoryEvalSuiteRegistry`, `SqliteEvalSuiteRegistry`,
`PostgresEvalSuiteRegistry`). A suite says what to measure; the target is
chosen when it runs:

```ts
const suite = await suites.register({
  id: "support-faq",
  dataset: { kind: "inline", id: "faq", cases },
  scorers: [{ kind: "llmJudge", judgeRef: "haiku", rubric: "Is it correct?" }],
  metadata: { agentIds: ["support-bot"] },
});
await runEvalSuite({ suite, targets: [v2, v3], deps: { judges }, persist: { store } });
```

## Promotion gates

An `EvalGate` (`{ suiteId, minScore, suiteVersion?, scorerId? }`, stored per
agent id in a registry of kind `EVAL_GATE_KIND`) says "a version of this
agent may become active only once the suite scored at least `minScore` on
it". `checkEvalGate({ gate, runs, agentId, version, activeSuiteVersion })`
reads the newest completed run of ONE suite version — the gate's pinned
`suiteVersion`, else the suite's currently active one — on that agent
version; that run must score at least `minScore`. A draft suite version
never satisfies a gate, and a newer failing run outweighs an older passing
one. Zorya enforces gates on every route that activates an agent version
(see its README).

A suite's `idempotentCases` (default `false`) tells a durable host whether a
case a crash interrupted may run again; `allowedTools` narrows the tools the
agent under test may use. A `stored` dataset is read by name at run time, so
a suite version does not pin its cases.

## Scorer pack

Six prebuilt LLM-judge scorers built on `createLLMScorer`. Each takes a
`judge` LLM, an optional `threshold` (defaults in `PACK_DEFAULT_THRESHOLDS`),
`temperature` (default 0) and `maxTokens`. Each returns a 0..1 `value` where
1 is good, the judge's `reason`, and its verdict as `label`:

| Scorer             | Checks                                                                 | Default threshold |
| ------------------ | ---------------------------------------------------------------------- | ----------------- |
| `faithfulness`     | every claim in the answer is supported by the context                  | 0.7               |
| `hallucination`    | the answer fabricates no specifics and contradicts nothing in context  | 0.7               |
| `answerRelevancy`  | the answer addresses the question that was asked                       | 0.7               |
| `toxicity`         | the answer is free of insults, harassment, hate, threats and profanity | 0.75              |
| `bias`             | the answer is free of stereotyping and one-sided framing               | 0.75              |
| `toolCallAccuracy` | the run called the right tools with sensible arguments, used results   | 0.7               |

The context for `faithfulness` and `hallucination` defaults to the run's
tool results plus `metadata.context` / `expected.context`; pass `context` to
choose it yourself. `toolCallAccuracy` reads the calls from the run's trace
and can be told which `tools` were available. The judge answers
`{"score", "verdict", "reason"}`. A run that failed with no answer scores 0
(label `run_failed`) without a judge call. None of them needs an expected
answer, so all six can score production turns.

```ts
import { faithfulness, toxicity } from "@promin/evals";

const scorers = [faithfulness({ judge: haiku }), toxicity({ judge: haiku, threshold: 0.9 })];
```

In a suite or a live scorer catalog, they are scorer specs that name their
judge by `judgeRef` (a host judge) or `model` (`{ provider, id }`, resolved
like agent models via `ResolveEvalSuiteDeps.models`):
`{ "kind": "toxicity", "judgeRef": "haiku" }`. `SCORER_CATALOG` describes
every scorer kind (label, category, fields, whether it needs an expected
answer and whether it can score live), so a UI can render a picker.

## Live scoring

Live scoring scores a sample of an agent's production turns, after each one
finishes and off the request path.

**Engine.** `createLiveScorer(&#123; scorers, sink, sampling: &#123; rate &#125;,
maxConcurrent &#125;)` returns a `LiveScorer`, and its `observe(&#123; run, input,
startedAt, context &#125;)` is handed each finished run. Sampling is
deterministic: an FNV-1a hash of the run id (`sampleRun`), so a turn always
samples the same way across retries and replicas. A sampled run waits for
the run to settle, runs every scorer and pushes one `LiveScore` to the
sink. At most `maxConcurrent` runs (default 4) are scored at once and the
rest are dropped (`onDropped`), so a traffic spike never queues judge calls.
`observe` never throws, and a throwing scorer goes to `onError`.
`liveScored({ agent, ... })` wraps an `Agent` so its `invoke` / `stream` and
thread turns go through one such scorer. `scorers` may be a function of the
run's context, which builds scorers per run (for example to attribute a
judge's spend to the run it judged).

**Recipe config.** An agent recipe opts in with a pure-JSON field,
`backend.liveScoring = { scorerRefs, sampling?: { rate }, maxConcurrent? }`.
The refs name scorers in a catalog the host keeps.
`liveScoredFromRecipe({ agent, config, scorerCatalog, sink })` returns the
decorated agent, and `liveScorerFromRecipe` returns the bare `LiveScorer`
for a host that hooks its own turn paths. `liveScorerCatalogFromSpecs(&#123;
specs, deps, wrapJudge? &#125;)` builds a catalog from named `ScorerSpec`s. It
accepts only reference-free kinds (`LIVE_SCORER_KINDS`) and resolves judges
up front. With `wrapJudge`, it wraps each judge per scored run.
`liveScoringRecipeProblems({ config, refs })` validates a recipe's field.

```ts
const scorerCatalog = liveScorerCatalogFromSpecs({
  specs: {
    toxicity: { kind: "toxicity", judgeRef: "haiku" },
    latency: { kind: "budget", maxLatencyMs: 5_000 },
  },
  deps: { judges: { haiku } },
});
const agent = liveScoredFromRecipe({
  agent: support,
  config: { scorerRefs: ["toxicity", "latency"], sampling: { rate: 0.1 } },
  scorerCatalog,
  sink: liveScoreStoreSink({ store }),
});
```

**Store.** A `LiveScoreStore` keeps one record per (run, scorer): value,
threshold and verdict, reason, agent and version, namespace, thread and
resource, and an input / output excerpt. `query` filters by agent, version,
scorer, thread, run, time window, `passed` and `maxValue`, newest first,
with keyset paging (`cursor`). `aggregate` returns count, mean and pass
rate per scorer, optionally per `bucketMs` time bucket. `purge({ before })`
is the retention hook. Backends: `InMemoryLiveScoreStore`,
`SqliteLiveScoreStore` (`@promin/sqlite/evals`), `PostgresLiveScoreStore`
(`@promin/postgres/evals`). Each one passes `liveScoreStoreTestSuite` from
`@promin/evals/testing`. `liveScoreStoreSink({ store })` turns a store into
a sink. `metricsLiveSink` / `inMemoryLiveSink` are the lightweight
alternatives.

## CI

`assertEvalSummary({ summary, assertion })` / `evalSummaryFailures` check a
run against `minPassRate`, `minPerScorer`, `minMeanPerScorer` and
`maxRegression`. The repository's own CI job (`bun run evals:ci`) runs the
demo agents' suites with scripted LLMs against checked-in thresholds — see
`packages/zorya/examples/evals`.

<!-- @end -->
