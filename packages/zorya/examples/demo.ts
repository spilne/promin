// ---------------------------------------------------------------------------
// Demo server — runs real workflows on an in-memory engine and serves the
// dashboard. Run from the repo root with:
//   bun run demo:server
// (= bun --conditions=@promin/source run packages/zorya/examples/demo.ts;
// the condition resolves workspace packages to their sources)

// Prepend HH:MM:SS timestamps to every console line for easier debugging.
// Guard against double-patching on hot-reload (Bun re-executes top-level code).
if (!(console.log as unknown as { __ts?: boolean }).__ts) {
  for (const level of ["log", "warn", "error"] as const) {
    const orig = console[level].bind(console);
    const patched = (...args: unknown[]) => {
      const t = new Date().toTimeString().slice(0, 8);
      orig(`[${t}]`, ...args);
    };
    (patched as unknown as { __ts: boolean }).__ts = true;
    console[level] = patched;
  }
}
//
// What's happening:
// - DefaultWorkflowRunner drives two real workflow definitions
//   (`order`, `payment`) with random-delay async steps and occasional
//   failures.
// - POST /api/workflows/:name/runs via ZoryaServer spawns a run.
// - A background loop triggers random runs every few seconds so the Runs
//   list and stats bar animate on their own.
// - A lightweight poll loop fires due schedules (every second) and calls
//   the same runner — so the Schedules page ticks increment live.
// ---------------------------------------------------------------------------

import {
  RecoveryStrategy,
  completeSignal,
  hasCapability,
  type BlobStore,
  type Workflow,
} from "@promin/workflow";
import {
  LocalWorkflows,
  QueuedWorkflows,
  ZoryaScheduler,
  ZoryaAgents,
  ZoryaSkills,
  ZoryaMcpEndpoints,
  ZoryaFragments,
  ZoryaDags,
  ZoryaEvals,
  ZoryaKnowledgeBases,
  ZoryaMcpServers,
  createUrlKnowledgeSourceAdapter,
  parseMcpServersConfig,
} from "../src/index.ts";
import { researchSynthesisRecipe } from "./dags/research-synthesis.ts";
import { draftReviewRecipe, draftReviewRoundRecipe } from "./dags/draft-review.ts";
import { ticketTriageRecipe } from "./dags/ticket-triage.ts";
import { scriptedDagLlms, scriptedTicketDecisionLlm } from "./dags/scripted-dag-llms.ts";
import { MapActivityCatalog } from "@promin/workflow";
import { ZoryaWorkflowBuilder } from "../src/index.ts";
import { demoActivities } from "./workflow-steps/index.ts";
import { createPostgresDb } from "@spilne/perfect-postgres";
import { PostgresBlobStore, migrate as migratePostgres } from "@promin/postgres";
import {
  PostgresAgentRegistry,
  PostgresSkillRegistry,
  PostgresFragmentRegistry,
  PostgresKnowledgeBaseStore,
  PostgresMemoryStore,
  PostgresLeaseStore,
  PostgresPendingApprovalStore,
  PostgresUsageLedger,
  PostgresCapacityStore,
} from "@promin/postgres/agent";
import {
  anthropic,
  ollama,
  openaiResponses,
  rotatingLLM,
  InMemoryCapacityStore,
  type CapacityStore,
  applyDiscoveredAgents,
  createDurableSchedulerTools,
  createFileToolRegistry,
  inProcessSchedulerClient,
  InMemoryModelCatalog,
  InMemoryDecisionModelCatalog,
  createLlmDecisionProvider,
  createSystemOneDecisionProvider,
  catalogCostRegistry,
  DefaultAgentToolCatalog,
  type FragmentRegistry,
  type KnowledgeBaseStore,
  resolveCredentialRef,
  resolveLocalAgent,
  resolveSkillCatalog,
  resolveRoleBinding,
  InMemoryRoleRegistry,
  resolveRemoteAgent,
  tool,
  McpEndpoint,
  type AgentTool,
  type LLMChatParams,
  type LLMProvider,
  type LLMResponse,
  type LLMStreamChunk,
  type Agent,
  type AgentRegistry,
  type MemoryStore,
  type UsageLedger,
  type ModelCatalogItem,
  type DecisionModelCatalogItem,
  type PendingApprovalStore,
  AgentTurnGate,
  type RegisteredAgent,
  type SkillRegistry,
  AgentScanner,
} from "@promin/agent";
import { WorkflowScanner } from "@promin/workflow/discovery";
import { DataFrame } from "@promin/data";
import { createDataTools, createDataWorkspace } from "@promin/data-agent-tools";
import { echoLLM } from "@promin/agent/testing";
import { z } from "zod";
import { ZoryaServer } from "../src/index.ts";
import { createSqliteZoryaStack } from "../src/sqlite.ts";
// KB content lives at ./kb/org-knowledge-base.ts and seeds the managed
// "org-handbook" knowledge base below; knowledge-bot binds it through
// `backend.knowledge`.
import { ORG_KNOWLEDGE_BASE } from "./kb/org-knowledge-base.ts";
import { weatherBotLLM } from "./llms/scripted-llms.ts";
import { DEMO_EVAL_SUITES } from "./evals/suites.ts";
import path from "node:path";
import { acquireDemoLease } from "./demo-lease.ts";

// ---------------------------------------------------------------------------
// Storage + runner
//
// Defaults to a persistent file under ./target so runs, schedules, and
// advertised workflows survive server restarts (and the dev hot-reload
// loop, which restarts the subprocess on .ts changes). Override with:
//   ZORYA_DB=:memory:        bun run zorya     # fresh on every boot
//   ZORYA_DB=./somewhere.db  bun run zorya     # custom path
//
// Set ZORYA_PG_URL to a Postgres connection string to run the agent
// registry + memory store on Postgres instead — boots the demo against
// a shared store so the multi-replica agent path can be exercised
// locally. Workflow storage / scheduler stay on the SQLite db above.
//   ZORYA_PG_URL=postgres://localhost/zorya  bun run zorya

// Auth. The server refuses to start without keys:
//   ZORYA_API_KEY         operator key: dashboard + /api (Authorization: Bearer …)
//   ZORYA_WORKER_API_KEY  worker key: /ws/worker, /rpc/*, advertisements and
//                         worker-protocol routes (examples/worker.ts and
//                         examples/user-app.ts read the same variable)
//   ZORYA_INSECURE=1      local development only: run without keys
const ZORYA_INSECURE = process.env.ZORYA_INSECURE === "1";
const ZORYA_API_KEY = process.env.ZORYA_API_KEY || undefined;
const ZORYA_WORKER_API_KEY = process.env.ZORYA_WORKER_API_KEY || undefined;
if (!ZORYA_INSECURE && (!ZORYA_API_KEY || !ZORYA_WORKER_API_KEY)) {
  console.error(
    "[zorya] refusing to start: set ZORYA_API_KEY and ZORYA_WORKER_API_KEY, " +
      "or ZORYA_INSECURE=1 to run without auth (local development only).",
  );
  process.exit(1);
}

const dbPath = process.env.ZORYA_DB ?? "./target/zorya.db";
const lease = acquireDemoLease(dbPath);
console.log(
  `[zorya] demo pid=${process.pid} database=${dbPath === ":memory:" ? dbPath : path.resolve(dbPath)}`,
);
// One SQLite db for everything: workflow runs, schedules (`lastFiredAt`,
// `tickCount`, `nextRun` and leader locks, so a restart resumes schedules
// where they left off), the worker start queue and advertisements, agent
// state and the secrets vault (AES-256-GCM at rest). The vault's passphrase
// comes from PROMIN_SECRETS_PASSPHRASE; the dev default below is fine for
// local hacking, production deployments must set it.
const stack = createSqliteZoryaStack({
  path: dbPath,
  secretsPassphrase: process.env.PROMIN_SECRETS_PASSPHRASE ?? "demo-only-passphrase-change-in-prod",
});
const { storage, schedulerStorage, runner } = stack;

// Agent registry + memory store — SQLite (shares the db above) by
// default, or Postgres when ZORYA_PG_URL is set. Postgres mode boots
// the demo against a shared store so the multi-replica agent path can
// be exercised locally; `migrate()` brings the PG schema up first.
const pgUrl = process.env.ZORYA_PG_URL;
let agentRegistry: AgentRegistry;
let skillRegistry: SkillRegistry;
let fragmentRegistry: FragmentRegistry;
let knowledgeBaseStore: KnowledgeBaseStore;
let memoryStore: MemoryStore;
// Pending-approval index: thread turns record the tool approvals they
// suspend on here, and the approve route finds them here — on the same
// backend as the memory store, so approvals survive restarts.
let approvalStore: PendingApprovalStore;
// What each committed agent turn spent: the thread and namespace budgets
// below are measured against it.
let usageLedger: UsageLedger;
// Chat attachments: the dashboard uploads them to /api/blobs and agents
// move a turn's inline images here, so threads keep refs, not bytes. The
// server and every agent share this one store.
let blobStore: BlobStore;
// Thread turn gate: ZoryaAgents' default (in-process) gate serializes turns
// in one process; replicas sharing Postgres share the gate's leases too.
let turnGate: AgentTurnGate | undefined;
// API-key cooldowns for rotating LLM keys (below): shared through Postgres
// so a 429 one replica hits takes the key out of rotation for every
// replica, or per process without Postgres. One pool per model, one store
// per pool in this process.
let createCapacityStore: (pool: string) => CapacityStore = () => new InMemoryCapacityStore();
const capacityStores = new Map<string, CapacityStore>();
function capacityStoreFor(pool: string): CapacityStore {
  let store = capacityStores.get(pool);
  if (!store) {
    store = createCapacityStore(pool);
    capacityStores.set(pool, store);
  }
  return store;
}
if (pgUrl) {
  const pgDb = createPostgresDb(pgUrl);
  await migratePostgres(pgDb);
  createCapacityStore = (pool) => new PostgresCapacityStore({ db: pgDb, pool });
  agentRegistry = new PostgresAgentRegistry({ db: pgDb });
  skillRegistry = new PostgresSkillRegistry({ db: pgDb });
  fragmentRegistry = new PostgresFragmentRegistry({ db: pgDb });
  knowledgeBaseStore = new PostgresKnowledgeBaseStore({ db: pgDb });
  memoryStore = new PostgresMemoryStore({ db: pgDb });
  approvalStore = new PostgresPendingApprovalStore({ db: pgDb });
  usageLedger = new PostgresUsageLedger({ db: pgDb });
  blobStore = new PostgresBlobStore({ db: pgDb });
  turnGate = new AgentTurnGate({ leaseStore: new PostgresLeaseStore({ db: pgDb }) });
  console.log(
    "[zorya] agent, skill and fragment registries + knowledge-base and memory stores → Postgres (ZORYA_PG_URL)",
  );
} else {
  agentRegistry = stack.agentRegistry;
  skillRegistry = stack.skillRegistry;
  fragmentRegistry = stack.fragmentRegistry;
  knowledgeBaseStore = stack.knowledgeBaseStore;
  memoryStore = stack.memoryStore;
  approvalStore = stack.pendingApprovalStore;
  usageLedger = stack.usageLedger;
  blobStore = stack.blobStore;
}

// Managed knowledge bases — the dashboard's Knowledge page. Bases live in a
// namespace and persist with their sources in the store above; the default
// in-memory index is rebuilt from it at boot, and sources are indexed in the
// background. "org-handbook" is seeded once from ./kb into each demo
// namespace and is what knowledge-bot binds in `backend.knowledge` (an agent
// binds the bases of the namespace it runs in). The `url` adapter lets the
// page import public web pages (private and internal hosts are refused).
const knowledgeBases = new ZoryaKnowledgeBases({
  store: knowledgeBaseStore,
  sourceAdapters: [createUrlKnowledgeSourceAdapter()],
  seed: ["default", "acme", "tenant-a", "tenant-b"].map((namespaceId) => ({
    namespaceId,
    id: "org-handbook",
    description: "Engineering, on-call, security, and platform reference material.",
    tags: ["demo", "internal"],
    documents: [...ORG_KNOWLEDGE_BASE.entries()].map(([id, doc]) => ({
      id,
      title: doc.title,
      tags: doc.tags,
      mimeType: "text/markdown",
      text: doc.body,
    })),
  })),
});
// Prompt-fragment registry (above) — small curated markdown layers roles
// compose into their system prompt. The ZoryaFragments service below scans
// examples/fragments/*.md into it on boot + on a tick, and the manager UI
// edits the same durable registry via /api/fragments CRUD.
// Role registry — the behavioral bundles agents bind by ref. Empty at boot;
// operators author roles via /api/roles, or "Save as role" lifts an agent's
// inline role into here. Refs resolve through this at agent-materialize time.
const roleRegistry = new InMemoryRoleRegistry();
const dagRegistry = stack.dagRegistry;
// Long-lived agent instances. Persisted alongside the registry so they
// survive restarts; the cascade still keys memory by `resourceId =
// instance.id`, so one instance = one per-(agent, owner) memory slot.
const instanceRegistry = stack.instanceRegistry;

// Secrets vault (see the stack above). Exposes /api/secrets HTTP CRUD + the
// dashboard's /secrets page; agent resolver fetches model.credentialRef from
// here at request time (BYOK).
const secretsStorage = stack.secretsStorage;

// MCP: the operator's allowlist of MCP servers recipes may attach by name
// (stdio commands can only come from here), read from the JSON file named
// by ZORYA_MCP_SERVERS_FILE. Recipes may also name public http endpoints
// when ZORYA_MCP_RECIPE_HTTP=1. Credentials resolve from the vault.
//   ZORYA_MCP_SERVERS_FILE=/etc/zorya/mcp-servers.json
const mcpServersFile = process.env.ZORYA_MCP_SERVERS_FILE;
const mcp = new ZoryaMcpServers({
  servers: mcpServersFile
    ? parseMcpServersConfig(JSON.parse(await Bun.file(mcpServersFile).text()))
    : [],
  recipeHttpServers: process.env.ZORYA_MCP_RECIPE_HTTP === "1",
  secrets: secretsStorage,
});

// ---------------------------------------------------------------------------
// Agents — auto-discovered from ./agents (mirrors the workflow scanner).
// Each .ts module exporting a `RegisterAgentInput` object gets registered
// under its `id`. Add a new file and restart — no edits here required.
//
// LLM providers stay configured here because they hold runtime state
// (round-robin index, echo turn counter) that should survive across
// requests but not across processes — they're deliberately not part of
// the JSON-serializable recipe shape on disk.

const agentScanRoot = path.join(import.meta.dir, "agents");
const rawAgentScan = await AgentScanner.scanFolder(agentScanRoot, {
  onAgent: (agent, src) =>
    console.log(`[zorya] discovered agent ${agent.id} (${path.relative(agentScanRoot, src)})`),
});
for (const w of rawAgentScan.warnings) console.warn(`[zorya] ${w}`);

// Recipes that need a live API key get filtered out when the key is
// missing, so the dashboard only surfaces agents that actually work.
const anthropicKeys = apiKeys("ANTHROPIC");
const openaiKeys = apiKeys("OPENAI");
const haveAnthropicKey = anthropicKeys.length > 0;
const agentScan = rawAgentScan;

/**
 * API keys for a provider: `<PREFIX>_API_KEYS` (comma-separated, rotated)
 * or `<PREFIX>_API_KEY`.
 */
function apiKeys(prefix: string): string[] {
  const list = process.env[`${prefix}_API_KEYS`] ?? process.env[`${prefix}_API_KEY`] ?? "";
  return list
    .split(",")
    .map((k) => k.trim())
    .filter((k) => k !== "");
}

/**
 * One provider per key; several keys rotate through `rotatingLLM`, with
 * their cooldowns in the pool's capacity store (shared via Postgres when
 * ZORYA_PG_URL is set). Slot ids follow the key order, so every replica
 * must list the keys in the same order.
 */
function keyedLLM(params: {
  keys: ReadonlyArray<string>;
  pool: string;
  make: (apiKey: string) => LLMProvider;
}): LLMProvider {
  const slots = params.keys.map((k) => params.make(k));
  if (slots.length === 1) return slots[0]!;
  return rotatingLLM(slots, {
    capacityStore: capacityStoreFor(params.pool),
    slotId: (_provider, i) => `key-${i}`,
    onCapacityStoreError: (err) => console.warn(`[zorya] capacity store (${params.pool}):`, err),
  });
}

const claudeSonnet = (): LLMProvider =>
  keyedLLM({
    keys: anthropicKeys,
    pool: "anthropic:claude-sonnet-4-6",
    make: (apiKey) => anthropic("claude-sonnet-4-6", { apiKey }),
  });
const claudeHaiku = (): LLMProvider =>
  keyedLLM({
    keys: anthropicKeys,
    pool: "anthropic:claude-haiku-4-5",
    make: (apiKey) => anthropic("claude-haiku-4-5-20251001", { apiKey }),
  });

// `support-bot` rotates through canned replies so multiple turns in a
// thread don't all return the same line. Other bots use templated echo.
function roundRobinLLM(replies: ReadonlyArray<string>): LLMProvider {
  let i = 0;
  return {
    chat: async () => {
      const content = replies[i % replies.length]!;
      i += 1;
      return {
        content,
        finishReason: "stop" as const,
        usage: { inputTokens: 24, outputTokens: 18 },
      };
    },
  };
}

// Wrap any provider with realistic latency: a "thinking" pause before the
// reply starts, then chunked deltas during the stream so the UI sees a
// natural typing cadence instead of a blob landing in one frame. Falls
// back to chat()-only consumers cleanly — the wrapper still applies the
// pre-delay there so non-streaming routes feel paced too.
const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));
const randInRange = ([lo, hi]: readonly [number, number]) =>
  Math.floor(lo + Math.random() * (hi - lo));

interface NaturalLLMOptions {
  /** Pre-response thinking delay range, in ms. Default `[300, 800]`. */
  preDelayMs?: readonly [number, number];
  /** Per-chunk delay range during streaming, in ms. Default `[20, 60]`. */
  chunkDelayMs?: readonly [number, number];
  /** Approximate characters per streamed chunk. Default `5`. */
  chunkSize?: number;
}

function naturalLLM(provider: LLMProvider, opts: NaturalLLMOptions = {}): LLMProvider {
  const preDelay = opts.preDelayMs ?? ([300, 800] as const);
  const chunkDelay = opts.chunkDelayMs ?? ([20, 60] as const);
  const chunkSize = opts.chunkSize ?? 5;
  return {
    chat: async (params: LLMChatParams): Promise<LLMResponse> => {
      await sleep(randInRange(preDelay));
      return provider.chat(params);
    },
    chatStream: async function* (params: LLMChatParams): AsyncIterable<LLMStreamChunk> {
      await sleep(randInRange(preDelay));
      // Re-use chat() so the underlying provider's per-call state (round-
      // robin index, tool-call counter) advances exactly once per turn,
      // regardless of which path the gateway takes.
      const r = await provider.chat(params);
      const text = r.content ?? "";
      for (let i = 0; i < text.length; i += chunkSize) {
        await sleep(randInRange(chunkDelay));
        yield { delta: text.slice(i, i + chunkSize) };
      }
      yield {
        delta: "",
        finishReason: r.finishReason,
        toolCalls: r.toolCalls,
        usage: r.usage,
        thinkingBlocks: r.thinkingBlocks,
      };
    },
  };
}

// ---------------------------------------------------------------------------
// Tools — auto-discovered from ./tools/ via createFileToolRegistry. Each
// `.ts` file in that folder exports a default tool({...}); the registry
// scans + watches them and the resolver's pickTools narrows per recipe
// (recipe.backend.tools list → which subset this agent gets).
//
// Tools that close over demo state (e.g. listWorkflows reading from
// `storage`) stay inline — the file-scan registry can't inject demo-
// specific deps, so host-supplied closures get merged on top of the
// scanned set below.

// `listWorkflows` — pokes into the demo's actual workflow storage so a
// live agent can answer "what's running on this server right now?". The
// tool closes over the outer `storage` and `workflowsByName` so it sees
// the same view as the dashboard.
const listWorkflowsTool: AgentTool<
  { limit?: number },
  {
    workflows: Array<{ name: string; recentRuns: number; lastStatus: string | null }>;
  }
> = tool({
  name: "listWorkflows",
  description:
    "List the workflow definitions registered on this Zorya server, with a count of recent runs and the most recent status per workflow.",
  parameters: z.object({
    limit: z
      .number()
      .int()
      .positive()
      .max(100)
      .optional()
      .describe("Max workflows to return. Default 25."),
  }),
  execute: async ({ limit = 25 }) => {
    const allRuns = await storage.listWorkflows({ limit: 500 });
    const byName = new Map<string, { count: number; lastStatus: string | null; lastAt: number }>();
    for (const run of allRuns) {
      const entry = byName.get(run.workflowName) ?? { count: 0, lastStatus: null, lastAt: 0 };
      entry.count += 1;
      const startedAt =
        typeof run.startedAt === "number"
          ? run.startedAt
          : run.startedAt
            ? new Date(run.startedAt).getTime()
            : 0;
      if (startedAt > entry.lastAt) {
        entry.lastAt = startedAt;
        entry.lastStatus = run.status;
      }
      byName.set(run.workflowName, entry);
    }
    const workflows = Object.keys(workflowsByName)
      .slice(0, limit)
      .map((name) => {
        const stats = byName.get(name);
        return {
          name,
          recentRuns: stats?.count ?? 0,
          lastStatus: stats?.lastStatus ?? null,
        };
      });
    return { workflows };
  },
});

// Folder-scan registry: each `.ts` file under ./tools/ default-exports a
// tool, the registry hot-reloads them on change, and the resolver's
// pickTools narrows per recipe. host-supplied tools (closures over demo
// state, like listWorkflows) get merged on top in resolveAgent below.
const toolRegistry = await createFileToolRegistry({
  dir: path.join(import.meta.dir, "tools"),
  onLoad: (name) => console.log(`[zorya] loaded tool ${name}`),
});

// Durable scheduler tool — agents call `scheduler.create(...)` to register
// a cron / interval job that re-fires the agent with `source: scheduled`.
// `getClient` is called per-execute with the live caller scope (read off
// `ctx.scope` populated by the agent runtime), so each schedule row gets
// stamped with the right (namespace, resource, thread, agentId) — no
// LocalAgent surface needed. Pairs with `dispatchAgentSchedule` which
// ZoryaServer auto-installs as the loop's fire override (see server.ts).
const schedulerTools = createDurableSchedulerTools({
  getClient: (scope) => inProcessSchedulerClient({ storage: schedulerStorage, scope }),
});

// Data-analysis tool pack — list_datasets, describe_dataset, query_dataset,
// data_quality_check, diff_datasets over a generated sales frame. Recipes
// pick the tools by name like any other host tool. The demo uses the
// in-memory engine so the image needs no native DuckDB module; a host with
// @promin/duckdb installed drops `engine` to get sql_query and file /
// DuckDB-table datasets read in place (see packages/data-agent-tools).
const DEMO_REGIONS = ["north", "south", "east", "west"];
const dataWorkspace = createDataWorkspace({
  engine: "memory",
  datasets: [
    {
      kind: "frame",
      name: "demo_sales",
      description: "Generated sales orders: order_id, region, product, amount, year",
      frame: DataFrame.fromArray(
        Array.from({ length: 50_000 }, (_, i) => ({
          order_id: i + 1,
          region: DEMO_REGIONS[(i * 7) % DEMO_REGIONS.length]!,
          product: `p${(i * 13) % 12}`,
          amount: ((i * 37) % 500) + 10,
          year: i % 3 === 0 ? 2023 : 2024,
        })),
      ),
    },
  ],
});
const dataTools = createDataTools({ workspace: dataWorkspace });

// Ollama config. Shared by `ollama-bot` (chat) and the consolidator
// (compaction / distillation across every agent).
//
// `OLLAMA_MODEL`: chat default. qwen2.5:3b has the best tool-calling
// discipline at this size — it doesn't fire tools on chitchat ("hello",
// "are you alive?") and doesn't leak JSON tool-call shapes into the
// content field on ambiguous prompts. llama3.2:3b is similar size but
// less disciplined; smaller variants (0.5b / 1.5b) either invent schema
// fields or skip tool calls entirely.
//
// `OLLAMA_CONSOLIDATOR_MODEL`: summarisation has no tool-call requirement
// so a tiny model trades quality for speed. Defaults to the chat model
// so a single `ollama pull` is enough to boot.
const OLLAMA_URL = process.env["OLLAMA_URL"] ?? "http://localhost:11434";
const OLLAMA_MODEL = process.env["OLLAMA_MODEL"] ?? "qwen2.5:3b";
const OLLAMA_CONSOLIDATOR_MODEL = process.env["OLLAMA_CONSOLIDATOR_MODEL"] ?? OLLAMA_MODEL;

// Per-agent LLM map — keyed by recipe id. Built once at boot. A discovered
// agent without an entry here falls through to a default `echoLLM` in the
// resolver, so adding a new agent file under `./agents` works without a
// code change here unless you need a custom provider. Every entry is
// wrapped with `naturalLLM` so the dashboard sees realistic latency +
// streaming cadence instead of a blob arriving in one frame.
const agentLlms: Record<string, LLMProvider> = {
  "echo-bot": naturalLLM(echoLLM({ template: "echo-bot says: I heard '{task}' (turn #{n})" })),
  "support-bot": naturalLLM(
    roundRobinLLM([
      "Thanks for reaching out. Could you tell me what error message you're seeing?",
      "Got it. Can you confirm whether this happens on every request or just some?",
      "Looks like a known caching issue. Try clearing your cookies for our domain — that resolves it for ~80% of cases.",
    ]),
  ),
  "research-bot": naturalLLM(
    echoLLM({
      template:
        "Researching '{task}'... summary (turn #{n}): I found 3 relevant past discussions on this topic.",
    }),
  ),
  "weather-bot": naturalLLM(weatherBotLLM()),
  // Live LLMs — bound only when the key is present. Anthropic's adapter
  // streams natively with real network latency, so we DON'T wrap it in
  // naturalLLM (that would pile fake delays on top of real ones).
  ...(haveAnthropicKey
    ? {
        "claude-bot": claudeSonnet(),
        "knowledge-bot": claudeSonnet(),
      }
    : {}),
  // Local LLM via Ollama — assumes `ollama serve` is running and the
  // chosen model has been pulled. Fast tiny model; good enough for the
  // demo and free.
  "ollama-bot": ollama({ model: OLLAMA_MODEL, baseURL: OLLAMA_URL }),
  ...(process.env["ZORYA_DEMO_SCRIPTED_DAG"] === "1" ? scriptedDagLlms() : {}),
};

// Model catalog — bridge between recipes that pin `backend.model = { provider, id }`
// and a runtime LLMProvider. Populated only with provider/model pairs we
// can actually serve in this boot (live keys present, ollama running).
// The designer UI's model dropdown reads this via `GET /api/agents/_catalog/models`.
const catalogItems: ModelCatalogItem[] = [
  {
    provider: "ollama",
    id: OLLAMA_MODEL,
    displayName: `Ollama · ${OLLAMA_MODEL}`,
    capabilities: ["chat"],
    costTier: "low",
    // Local and free: priced at $0, so cost budgets can run on it.
    pricing: { inputPerMillion: 0, outputPerMillion: 0 },
    llm: ollama({ model: OLLAMA_MODEL, baseURL: OLLAMA_URL }),
  },
];
if (haveAnthropicKey) {
  catalogItems.push(
    {
      provider: "anthropic",
      id: "claude-sonnet-4-6",
      displayName: "Claude Sonnet 4.6",
      contextLimit: 200_000,
      capabilities: ["chat", "tools", "vision", "thinking", "stream"],
      costTier: "mid",
      llm: claudeSonnet(),
    },
    {
      provider: "anthropic",
      id: "claude-haiku-4-5-20251001",
      displayName: "Claude Haiku 4.5",
      contextLimit: 200_000,
      capabilities: ["chat", "tools", "stream"],
      costTier: "low",
      llm: claudeHaiku(),
    },
  );
}
// OpenAI through the Responses API (stateless: reasoning is carried in the
// transcript, so recovered and replayed turns need no server-side state).
if (openaiKeys.length > 0) {
  const model = process.env["OPENAI_MODEL"] ?? "gpt-5-mini";
  catalogItems.push({
    provider: "openai",
    id: model,
    displayName: `OpenAI · ${model}`,
    capabilities: ["chat", "tools", "vision", "thinking", "stream"],
    costTier: "mid",
    llm: keyedLLM({
      keys: openaiKeys,
      pool: `openai:${model}`,
      make: (apiKey) => openaiResponses(model, { apiKey }),
    }),
  });
}
const modelCatalog = new InMemoryModelCatalog(catalogItems);

async function seedAgents() {
  if (agentScan.agents.length === 0) {
    console.log(`[zorya] no agents discovered under ${agentScanRoot}`);
    return;
  }
  // Unchanged recipes are left alone; an edited file becomes a new active
  // version. Pass `sync: true` to also remove recipes whose file is gone
  // (operator-authored recipes are never removed).
  const result = await applyDiscoveredAgents({
    registry: agentRegistry,
    agents: agentScan.agents,
    // An agent with an eval promotion gate keeps an edited file as a draft.
    canAutoPromote: async ({ id }) => {
      const gate = await stack.evalGateRegistry.get({ id });
      return !gate || !gate.enabled;
    },
  });
  for (const warning of result.warnings) console.warn(`[zorya] ${warning}`);
  if (result.added.length > 0) {
    console.log(`[zorya] registered new agents: ${result.added.join(", ")}`);
  }
  console.log(
    `[zorya] ${result.changed.length} of ${result.upserted.length} agent recipe(s) changed`,
  );
}

// Materialize a recipe into a live Agent. Dispatches on backend type so
// remote recipes are proxied over HTTP without touching the local LLM/memory
// stack. Defined as a named function so the network deps can pass it back in
// for recursive `callAgent` lookups.
//
// The optional `scope` carries the per-request (namespaceId, resourceId)
// for BYOK credential resolution. When the recipe declares
// `model.credentialRef`, the secret is fetched here and forwarded to
// the LLM factory's third arg. Existing recipes without credentialRef
// take the host-default path (pooled API keys via env vars).
async function resolveAgent(
  recipe: RegisteredAgent,
  scope?: { readonly namespaceId?: string; readonly resourceId?: string },
): Promise<Agent> {
  if (recipe.backend.type === "remote") return resolveRemoteAgent({ agent: recipe });
  // BYOK: resolve credentialRef from secrets vault before constructing
  // the LLM. Throws clearly when a ref is set but no value exists at
  // any scope; falls through to undefined (host default) when unset.
  const apiKey = await resolveCredentialRef({
    recipe,
    secrets: secretsStorage,
    ...(scope !== undefined && { scope }),
  });
  // Skills: resolve the recipe's catalog (description + whenToUse, pinned
  // versions) from the skill registry. `skip` so a recipe that pins a
  // not-yet-registered skill still resolves — same forgiving stance as
  // onUnknownTool. resolveLocalAgent injects the catalog block into the
  // system prompt and auto-attaches `loadSkill` when both are present.
  // Role binding: resolve it to the behavioral bundle (system prompt,
  // tools, skills, capabilities). `resolveRoleBinding` handles both inline
  // (no I/O) and ref (reads the role registry) bindings. resolveSkillCatalog
  // no longer reads `recipe.backend.skills` — it needs the role's skills
  // passed explicitly, so resolve the role first and hand them over.
  const roleDef = await resolveRoleBinding(recipe.backend.role, { roles: roleRegistry });
  const skillCatalog = await resolveSkillCatalog({
    recipe,
    registry: skillRegistry,
    skills: roleDef.skills ?? [],
    ...(roleDef.capabilities !== undefined && { capabilities: roleDef.capabilities }),
    onMissing: "skip",
  });
  // MCP: open (or reuse, per tenant namespace) the recipe's MCP servers
  // against the operator allowlist and hand their tools to the resolver.
  const mcpTools = await mcp.loadTools({ recipe, scope });
  // `backend.knowledge` bindings resolve against the managed knowledge bases
  // of the agent's namespace; the registry re-reads the store for a base
  // another replica created.
  const namespaceId = scope?.namespaceId;
  return resolveLocalAgent(recipe, {
    mcpTools,
    runner,
    memory: memoryStore,
    approvals: approvalStore,
    blobs: blobStore,
    ...(namespaceId !== undefined && { namespaceId }),
    retrievers: knowledgeBases.registry,
    skills: skillRegistry,
    skillCatalog,
    role: roleDef,
    fragments: fragmentRegistry,
    // Prices turns for cost budgets (`backend.budget.maxCostUsd`) from the
    // catalog's `pricing`; a model without one can't run under a cost budget.
    costs: catalogCostRegistry(modelCatalog),
    ...(apiKey !== undefined && { apiKey }),
    // Resolution order:
    //   1. Demo-specific id-keyed mocks (echo / round-robin / tool-calling
    //      placeholders) — kept so the hand-tuned demo agents still drive
    //      deterministic UI snapshots.
    //   2. ModelCatalog by `recipe.backend.model = { provider, id }` —
    //      the path a recipe authored in the designer UI takes.
    //   3. Echo fallback so a recipe pointing at an unknown model still
    //      boots (with an obvious "echo" output) instead of throwing.
    //
    // BYOK note: the third `byokKey` argument arrives when the recipe
    // declares `model.credentialRef` and the secret was resolved from
    // the vault. The demo's catalog doesn't currently rebuild providers
    // with per-tenant keys (single shared anthropic / ollama instance);
    // wiring that into InMemoryModelCatalog is a follow-up. For now
    // BYOK works end-to-end via the `apiKey` plumbing in resolveLocalAgent
    // — the value is captured but not yet swapped into the LLM provider.
    // The agent_secret table + credentialRef flow are still verifiable
    // in tests; this is a demo-side hook for production hosts to wire in.
    llm: (provider: string, id: string, _byokKey?: string) =>
      agentLlms[recipe.id] ?? modelCatalog.get(provider, id)?.llm ?? naturalLLM(echoLLM()),
    // Full registry of tools available; resolver's pickTools narrows by
    // recipe.backend.tools. listWorkflows is added inline because it
    // closes over `storage` + `workflowsByName`.
    tools: {
      ...toolRegistry.getTools(),
      listWorkflows: listWorkflowsTool,
      ...schedulerTools,
      ...dataTools,
    },
    // Compaction + distillation is summarisation work — route it to
    // local Ollama by default (free, private, no API roundtrip). Falls
    // back to Anthropic Haiku if `ZORYA_CONSOLIDATOR=anthropic` is set
    // and the API key is present, or to undefined if neither is
    // available (the chat LLM gets reused as a last resort).
    consolidatorLlm:
      process.env["ZORYA_CONSOLIDATOR"] === "anthropic" && haveAnthropicKey
        ? claudeHaiku()
        : ollama({ model: OLLAMA_CONSOLIDATOR_MODEL, baseURL: OLLAMA_URL }),
    // Auto-fire compactThread after each thread turn once the
    // uncompacted backlog crosses either gate. Demo numbers — low
    // enough that you'll see a rollup episode appear in the
    // inspector after a handful of chat turns. `background` mode
    // keeps the user-visible turn snappy.
    autoCompact: {
      messageThreshold: 12,
      tokenThreshold: 4_000,
      keepRecent: 6,
      mode: "background",
    },
    // Auto-fire distillThread once a thread reaches a sensible
    // "this conversation has substance" length. Blocking mode
    // here so concurrent turns can't both fire while the first
    // distill's LLM call is still in flight.
    autoDistill: {
      messageThreshold: 6,
      mode: "blocking",
    },
    contextBudget: {
      maxMessageTokens: 32_000,
      maxEpisodeTokens: 4_000,
    },
    // Agents-network wiring: gives recipes that declared backend.network
    // access to findAgent + callAgent. Recursive — callees resolve through
    // this same function (roles, credentials) for the scope they run in,
    // and each callAgent call runs the callee's turn as a child run.
    network: {
      registry: agentRegistry,
      resolve: resolveAgent,
      instanceRegistry,
    },
  });
}

// Demo tenants. Mirrors the UI default in agent-detail.tsx.
const DEMO_NAMESPACE = "acme";
const SEED_FACT_PREFIX = "Org doc available:";

// Seed namespace memory with KB metadata so any agent in the "acme"
// tenant has cross-cutting awareness of the org docs without having to
// search the knowledge base first. Idempotent: re-running the demo skips
// when seed facts already exist (we look for the SEED_FACT_PREFIX).
async function seedNamespaceMemory() {
  const existing = await memoryStore.listNamespaceFacts(DEMO_NAMESPACE);
  if (existing.some((f) => f.text.startsWith(SEED_FACT_PREFIX))) {
    return;
  }
  await memoryStore.upsertNamespace(DEMO_NAMESPACE, {
    staticRules:
      "This is the Acme org tenant. Namespace facts list the catalogue of internal documents " +
      "agents can point users to.",
    workingMemory:
      "Demo seed. Edit me from the memory inspector — every agent in this namespace will see " +
      "your changes on the next turn.",
  });
  for (const [id, doc] of ORG_KNOWLEDGE_BASE) {
    const tags = doc.tags.join(", ");
    await memoryStore.appendNamespaceFact(DEMO_NAMESPACE, {
      text: `${SEED_FACT_PREFIX} ${id} — ${doc.title} (${tags})`,
      source: "operator",
    });
  }
  console.log(
    `[zorya] seeded namespace memory for "${DEMO_NAMESPACE}" with ${ORG_KNOWLEDGE_BASE.size} KB doc facts`,
  );
}

// Registry so trigger-by-name works.
// Auto-discover workflows by scanning ./workflows. Every .ts module under
// that directory whose exports include a Workflow is registered under its
// `workflow.name`. Add a new file and restart — no edits here needed.
const scanRoot = path.join(import.meta.dir, "workflows");
const scanResult = await WorkflowScanner.scanFolder({
  root: scanRoot,
  onWorkflow: ({ name, sourcePath }) =>
    console.log(`[zorya] discovered workflow ${name} (${path.relative(scanRoot, sourcePath)})`),
});
for (const w of scanResult.warnings) console.warn(`[zorya] ${w}`);
const workflowsByName: Record<string, Workflow<unknown, unknown>> = scanResult.workflows;

function inputFor(name: string): unknown {
  switch (name) {
    case "order":
      return {
        orderId: Math.floor(Math.random() * 10_000),
        customer: `cust-${Math.floor(Math.random() * 100)}`,
      };
    case "payment":
      return { amount: Math.floor(Math.random() * 5_000) + 100, currency: "USD" };
    case "video-transcode":
      return {
        videoId: `vid-${Math.floor(Math.random() * 1_000_000)}`,
        url: "https://example.com/video.mp4",
      };
    case "onboarding":
      return { email: `user-${Math.floor(Math.random() * 10_000)}@example.com` };
    case "etl":
      return { source: "events-prod", batch: Math.floor(Math.random() * 100) };
    case "order-fulfillment":
      return {
        orderId: Math.floor(Math.random() * 10_000),
        items: ["sku-a", "sku-b"],
      };
    case "batch-process":
      return {
        batchId: `batch-${Math.floor(Math.random() * 10_000)}`,
        itemCount: 6 + Math.floor(Math.random() * 8),
      };
    case "approval-flow":
      return {
        requestId: Math.floor(Math.random() * 10_000),
        requester: `user-${Math.floor(Math.random() * 100)}`,
      };
    case "manual-approval":
      return {
        requestId: Math.floor(Math.random() * 10_000),
        requester: "scheduler",
        description: "Hourly manual-approval demo — open /approvals and resolve",
      };
    case "research":
      return {
        topic: ["durable-execution", "distributed-systems", "saga-patterns", "event-sourcing"][
          Math.floor(Math.random() * 4)
        ],
        sourceCount: 3 + Math.floor(Math.random() * 3),
      };
    case "versioned-greeter":
      return { name: ["world", "Promin", "Zorya", "Claude"][Math.floor(Math.random() * 4)] };
    default:
      return {};
  }
}

// Shared workflow-start queue — used by QueuedWorkflows fallback below
// so external workers (examples/worker.ts) can claim runs the
// in-process LocalWorkflows can't handle. Persisted to the same SQLite
// db as everything else, so triggers fired before a worker connects
// stay queued across demo restarts.
const workflowStarts = stack.workflowStarts;
// Worker-advertisement registry — same db, same lifetime. Workers
// re-advertise on connect, but persisting it means the dashboard's
// Workflows page survives a quick demo restart without going blank
// while the worker reconnects.
const advertisements = stack.advertisements;
// The one worker registry: external workers register into it over
// /rpc/worker and the Workers page lists it.
const workerRegistry = stack.workerRegistry;

// ---------------------------------------------------------------------------
// Background: seed a handful of runs on startup so the first page has data.
// Ongoing traffic comes from schedules — pausing a schedule actually stops
// its runs (no hidden random loop).

async function seedInitialRuns(
  seedTrigger: (name: string, input: unknown, opts: { namespace?: string }) => Promise<unknown>,
) {
  // Skip when the persistent DB already has runs — keep accumulated
  // history intact across restarts. Schedules still fire on their own
  // cadence so the dashboard stays animated.
  const existing = await storage.listWorkflows({ limit: 1 });
  if (existing.length > 0) {
    console.log("[zorya] storage already has runs — skipping initial seed");
    return;
  }
  // Seed every workflow once so the dashboard has data on first load,
  // and rotate through a few namespaces so the sidebar's namespace
  // switcher actually has alternates (it would otherwise only see
  // `default`/null on every row).
  const namespaces = ["tenant-a", "tenant-b", undefined];
  let i = 0;
  for (const name of Object.keys(workflowsByName)) {
    const namespace = namespaces[i++ % namespaces.length];
    await seedTrigger(name, inputFor(name), namespace !== undefined ? { namespace } : {});
  }
}

// ---------------------------------------------------------------------------
// Schedules — seed + lightweight poll-based firing

async function seedSchedules() {
  // Pin some schedules to specific namespaces so the runs they produce
  // populate tenant-a / tenant-b consistently — gives the namespace
  // switcher in the sidebar live, scheduled traffic to filter on.
  // Schedules carry the namespace BOTH on the top-level field (so the
  // dashboard's tenant switcher filters them via storage.listSchedules)
  // AND in metadata.namespace (so the demo's firer hands it to
  // triggerRun, which pre-creates the resulting workflow row in that
  // namespace). They're conceptually the same axis — the demo just has
  // to write it twice because schedule.namespace is what scheduler
  // storage queries on, while metadata.namespace is the input the
  // demo's firer reads.
  await schedulerStorage.upsertSchedule({
    id: "orders-every-15s",
    name: "Orders every 15s",
    intervalMs: 15_000,
    enabled: true,
    namespace: "tenant-a",
    metadata: { workflowName: "order", namespace: "tenant-a" },
  });
  await schedulerStorage.upsertSchedule({
    id: "payments-every-30s",
    name: "Payments every 30s",
    intervalMs: 30_000,
    enabled: true,
    jitterMs: 2_000,
    namespace: "tenant-a",
    metadata: { workflowName: "payment", namespace: "tenant-a" },
  });
  await schedulerStorage.upsertSchedule({
    id: "video-transcodes-every-45s",
    name: "Video transcodes every 45s",
    intervalMs: 45_000,
    enabled: true,
    namespace: "tenant-b",
    metadata: { workflowName: "video-transcode", namespace: "tenant-b" },
  });
  await schedulerStorage.upsertSchedule({
    id: "onboarding-every-60s",
    name: "Onboarding every 60s",
    intervalMs: 60_000,
    enabled: true,
    namespace: "tenant-b",
    metadata: { workflowName: "onboarding", namespace: "tenant-b" },
  });
  await schedulerStorage.upsertSchedule({
    id: "etl-hourly",
    name: "ETL hourly",
    cron: "0 * * * *",
    timezone: "UTC",
    enabled: true,
    metadata: { workflowName: "etl" },
  });
  await schedulerStorage.upsertSchedule({
    id: "fulfillment-every-40s",
    name: "Order fulfillment saga every 40s",
    intervalMs: 40_000,
    enabled: true,
    namespace: "tenant-a",
    metadata: { workflowName: "order-fulfillment", namespace: "tenant-a" },
  });
  await schedulerStorage.upsertSchedule({
    id: "batch-every-50s",
    name: "Batch process every 50s",
    intervalMs: 50_000,
    enabled: true,
    metadata: { workflowName: "batch-process" },
  });
  await schedulerStorage.upsertSchedule({
    id: "approvals-every-75s",
    name: "Approval flow every 75s",
    intervalMs: 75_000,
    enabled: true,
    metadata: { workflowName: "approval-flow" },
  });
  // Hourly manual approval — the auto-signaler ignores this workflow (it
  // targets name="approval-flow") so each fire stays pending until an
  // operator resolves it from /approvals. The seedSchedules kickstart
  // below also fires it once at boot so the page isn't empty out of the
  // gate on a fresh demo.
  await schedulerStorage.upsertSchedule({
    id: "manual-approval-hourly",
    name: "Manual approval (hourly, awaits operator)",
    cron: "0 * * * *",
    timezone: "UTC",
    enabled: true,
    metadata: { workflowName: "manual-approval" },
  });
  await schedulerStorage.upsertSchedule({
    id: "research-every-90s",
    name: "Research (journaled multi-activity) every 90s",
    intervalMs: 90_000,
    enabled: true,
    namespace: "tenant-b",
    metadata: { workflowName: "research", namespace: "tenant-b" },
  });
  await schedulerStorage.upsertSchedule({
    id: "weekly-payment-audit",
    name: "Weekly payment audit (paused)",
    cron: "0 2 * * 1",
    timezone: "UTC",
    enabled: false,
    metadata: { workflowName: "payment", input: { mode: "audit" } },
  });

  // Kickstart schedules that have never fired so the embedded
  // SchedulerLoop picks them up on its first poll. `upsertSchedule` alone
  // doesn't write `nextRun` — DurableScheduler.register would, but
  // the demo manages schedules through the storage directly.
  //
  // Only kickstart when `lastFired` is null. With persistent storage that
  // means "schedule has never run" — i.e. first boot or a brand-new
  // schedule was added. On subsequent restarts the existing nextRun
  // (committed by the previous boot's last poll) is honored, so schedules
  // resume from where they left off instead of re-firing immediately.
  const all = await schedulerStorage.listSchedules({ limit: 500 });
  const now = new Date();
  for (const s of all) {
    if (s.enabled === false) continue;
    const state = await schedulerStorage.loadScheduleState(s.id);
    if (state?.lastFired) continue;
    await schedulerStorage.setNextRun(s.id, now);
  }
}

/**
 * Auto-delivers the "approval" signal to any approval-flow run that's been
 * waiting for one. Runs every 5s. Half the approvals are approved, half
 * rejected — so the dashboard shows both terminal outcomes.
 */
function startApprovalAutoSignaler() {
  const delivered = new Set<string>();
  const tick = async () => {
    const runs = await storage.listWorkflows({
      name: "approval-flow",
      status: "suspended",
      limit: 50,
    });
    for (const r of runs) {
      if (delivered.has(r.workflowId)) continue;
      // Only deliver to runs whose review step is waiting for a signal.
      const waiting = Object.values(r.steps).some(
        (s) => s.stepName === "review" && s.status === "waiting_for_signal",
      );
      if (!waiting) continue;
      const approved = Math.random() < 0.5;
      const payload = { approved, by: `auto-signaler` };
      // Three steps: store for the Signals tab, complete the pending journal
      // entry, and re-run the workflow so the journaled step picks up the
      // completed entry and continues. The sleep scanner only handles
      // sleep resumption — signal completion needs its own nudge.
      await storage.deliverSignal({ workflowId: r.workflowId, signalName: "approval", payload });
      if (hasCapability(storage, "journal")) {
        await completeSignal({
          storage,
          workflowId: r.workflowId,
          stepName: "review",
          signalName: "approval",
          value: payload,
        });
      }
      delivered.add(r.workflowId);
      await runner
        .run({
          workflow: workflowsByName["approval-flow"]!,
          workflowId: r.workflowId,
          input: r.input,
        })
        .catch(() => {
          // Suspended errors are expected; failures are recorded in storage.
        });
    }
  };
  let pending: Promise<void> | undefined;
  const timer = setInterval(() => {
    pending ??= tick()
      .catch((error) => console.error("[zorya] approval signal failed", error))
      .finally(() => {
        pending = undefined;
      });
  }, 5_000);
  return async () => {
    clearInterval(timer);
    await pending;
  };
}

// ---------------------------------------------------------------------------
// Boot

// Namespace registry (SQLite, in the stack's db): with it configured, new
// runs, schedules and agent state only land in registered namespaces.
// Register the demo's tenants and "default", the agent chat's scope when
// no namespace is selected in the dashboard.
for (const id of ["default", "acme", "tenant-a", "tenant-b"]) {
  if (!(await stack.namespaceRegistry.get(id))) await stack.namespaceRegistry.create({ id });
}
await seedSchedules();
await seedAgents();
await seedNamespaceMemory();

// Sleep scanner + agent scan loop are now owned by the service classes
// (LocalWorkflows + ZoryaAgents). Their start() methods kick the loops
// once server.listen() runs. SIGINT/SIGTERM go through server.stop()
// which calls each service's stop() in turn.

const uiDir = process.env.ZORYA_UI_DIR ?? path.join(import.meta.dir, "..", "dist", "public");

// WorkflowVersionRegistry — drives the Deployments page and the
// promote/findActive routing. Register the three versions of the
// versioned-greeter demo workflow so the UI has something to promote
// between. Coordinator picks the active version via `findActive` when no
// explicit version is supplied to `runner.run({ name })`.
const { InMemoryWorkflowVersionRegistry } = await import("@promin/workflow");
const versionRegistry = new InMemoryWorkflowVersionRegistry();
const { versionedGreeterVersions } = await import("./workflows/versioned-greeter.ts");
for (const v of versionedGreeterVersions) versionRegistry.register(v);
console.log(
  `[zorya] versioned-greeter: registered ${versionedGreeterVersions
    .map((v) => `v${v.version}`)
    .join(", ")} (no active until promoted)`,
);

// The hybrid: local for in-process workflows, queued fallback for any
// workflow only an external worker advertises (e.g. examples/worker.ts).
const workflows = new LocalWorkflows({
  storage,
  runner,
  definitions: workflowsByName,
  versionRegistry,
  recovery: RecoveryStrategy.builder()
    .failStale({ olderThanMs: 60 * 60 * 1000, error: "Stale run auto-failed on restart" })
    .build(),
  fallback: new QueuedWorkflows({
    storage,
    workflowStarts,
    advertisements,
    workerRegistry,
    versionRegistry,
    acceptAny: true,
  }),
});

// Visual workflow builder (Builder page): drafts and published versions live
// in the stack's SQLite store; steps pick from the activity library in
// examples/workflow-steps. Published workflows run on `workflows` above and
// version through its registry.
const workflowBuilder = new ZoryaWorkflowBuilder({
  workflows,
  activities: new MapActivityCatalog(demoActivities()),
  store: stack.workflowSchemaStore,
});

// Tool catalog drives GET /api/agents/_catalog/tools (Designer's tool
// multi-select). Aggregates the host's static tools (the same map
// resolveLocalAgent picks from) + the file-discovered registry. The
// allowlisted MCP servers' tools are added by the server (`.mcp(mcp)`).
const agentToolCatalog = new DefaultAgentToolCatalog({
  inProcess: {
    listWorkflows: listWorkflowsTool,
    ...schedulerTools,
    ...dataTools,
  },
  file: toolRegistry.getTools(),
});

const agents = new ZoryaAgents({
  registry: agentRegistry,
  resolve: resolveAgent,
  memory: memoryStore,
  approvals: approvalStore,
  ...(turnGate !== undefined && { turnGate }),
  instances: instanceRegistry,
  models: modelCatalog,
  toolCatalog: agentToolCatalog,
  // The agent editor's Knowledge / RAG picker lists these.
  retrievers: knowledgeBases.registry,
  fragments: fragmentRegistry,
  roles: roleRegistry,
  // Generous demo budgets: a thread may spend 2M tokens over its life, a
  // namespace 10M a day. The chat header shows the spend against them.
  budgets: {
    ledger: usageLedger,
    thread: { maxTotalTokens: 2_000_000 },
    namespace: { limits: { maxTotalTokens: 10_000_000 }, windowMs: 86_400_000 },
  },
  scan: {
    root: agentScanRoot,
    intervalMs: 5_000,
    onTick: (tick) => {
      if (tick.added.length > 0) {
        console.log(`[zorya] hot-reload: registered new agents: ${tick.added.join(", ")}`);
      }
      for (const w of tick.warnings) console.warn(`[zorya] agent-scan: ${w}`);
    },
  },
});

// Skills service — owns the SkillRegistry that backs /api/skills CRUD, the
// agent editor's skill picker (/api/agents/_catalog/skills), and the
// resolver's catalog injection (see resolveAgent above). Hot-reloads skill
// manifests (.ts modules + SKILL.md) from ./skills on a tick. These are
// this repo's own skills, so the demo vouches for them (`trusted`); skills
// scanned from anywhere else should go through review.
const skillScanRoot = path.join(import.meta.dir, "skills");
const skills = new ZoryaSkills({
  registry: skillRegistry,
  scan: {
    root: skillScanRoot,
    intervalMs: 5_000,
    trusted: true,
    onTick: (tick) => {
      if (tick.added.length > 0) {
        console.log(`[zorya] hot-reload: registered new skills: ${tick.added.join(", ")}`);
      }
      for (const w of tick.warnings) console.warn(`[zorya] skill-scan: ${w}`);
    },
  },
});

// MCP endpoints — this server's own tools published over MCP. Endpoints
// reference shared tools by name (listWorkflows + the ./tools folder) or
// define their own; ./mcp is scanned like ./agents. A tenant connects at
// /ns/<namespace>/mcp/<id>, an operator at /mcp/<id>.
const mcpEndpoints = new ZoryaMcpEndpoints({
  registry: stack.mcpEndpointRegistry,
  tools: [{ listWorkflows: listWorkflowsTool }, toolRegistry],
  // Declared in code (the ./mcp folder holds the file-defined ones): a
  // builder endpoint mixing a shared tool with one that closes over demo
  // state, which a file under ./mcp couldn't reach. `.workflow("payment")`
  // adds two tools: `payment` starts a run (waiting up to `waitMs` for it to
  // end) and `payment_status` reads one.
  endpoints: [
    McpEndpoint.builder("workflows")
      .title("Workflow runs")
      .instructions(
        "Look at what this server is running and how recent runs ended. Start a payment with `payment` and follow it with `payment_status`.",
      )
      .tool("listWorkflows")
      .workflow("payment")
      .tool(
        tool({
          name: "countRuns",
          description: "Count stored runs by status.",
          parameters: z.object({}),
          idempotent: true,
          execute: async () => {
            const counts: Record<string, number> = {};
            for (const run of await storage.listWorkflows({ limit: 500 })) {
              counts[run.status] = (counts[run.status] ?? 0) + 1;
            }
            return counts;
          },
        }),
      )
      .description("Runs on this demo server, declared in demo.ts")
      .tags(["demo"])
      .build(),
  ],
  scan: {
    root: path.join(import.meta.dir, "mcp"),
    intervalMs: 5_000,
    onTick: (tick) => {
      if (tick.added.length > 0) {
        console.log(`[zorya] hot-reload: registered new MCP endpoints: ${tick.added.join(", ")}`);
      }
      for (const w of tick.warnings) console.warn(`[zorya] mcp-endpoint-scan: ${w}`);
      for (const e of tick.errors) console.warn(`[zorya] mcp-endpoint-scan: ${e}`);
    },
  },
});

// Fragments service — scans examples/fragments/*.md on boot + on a tick;
// the manager UI edits the same registry via /api/fragments CRUD.
const fragmentScanRoot = path.join(import.meta.dir, "fragments");
const fragments = new ZoryaFragments({
  registry: fragmentRegistry,
  scan: {
    root: fragmentScanRoot,
    intervalMs: 5_000,
    onTick: (tick) => {
      if (tick.added.length > 0) {
        console.log(`[zorya] hot-reload: registered new fragments: ${tick.added.join(", ")}`);
      }
      for (const w of tick.warnings) console.warn(`[zorya] fragment-scan: ${w}`);
    },
  },
});

// Custom fire override: schedules without a `metadata.input` arrive with
// `input === undefined`. SQLite's NOT NULL constraint rejects that, so
// synthesise a per-name default via `inputFor()` before triggering.
// Returning { handled: false } lets the scheduler fall through to its
// default workflow-trigger path (preserving runSource / namespace / etc).
const scheduler = new ZoryaScheduler({
  storage: schedulerStorage,
  workflows,
  agents,
  namespaces: "all",
  pollIntervalMs: 1_000,
  dispatchConcurrency: 5,
  fire: async (tick, schedule) => {
    const meta = (schedule.metadata ?? {}) as { workflowName?: string; input?: unknown };
    if (!meta.workflowName) return { handled: false };
    if (meta.input !== undefined) return { handled: false };
    // Synthesise the default input + dispatch via workflows.trigger
    await workflows.trigger(meta.workflowName, inputFor(meta.workflowName), {
      workflowId: `${tick.scheduleId}.${tick.tickNumber}`,
      runSource: "schedule",
      runSourceId: tick.scheduleId,
      ...(schedule.namespace !== undefined && { namespace: schedule.namespace }),
      metadata: {
        ...(schedule.metadata ?? {}),
        scheduleId: tick.scheduleId,
        scheduleTick: tick.tickNumber,
        scheduledAt: tick.scheduledAt.toISOString(),
        firedAt: tick.firedAt.toISOString(),
      },
    });
    return { handled: true };
  },
});

await seedInitialRuns((name, input, opts) => workflows.trigger(name, input, opts));

// ---------------------------------------------------------------------------
// Agentic DAG demo wiring — register 3 specialist recipes (planner /
// researcher / synthesizer) + the fan-out research-synthesis DAG
// the recipes power. Each node references one of these agentIds; the
// dag executor resolves them via the same resolveAgent path the chat
// gateway uses, so credentialRefs / tools / memory all flow through.
// ---------------------------------------------------------------------------

const dagAgentRecipes = [
  {
    id: "dag-planner",
    description: "Splits a topic into 3 research sub-questions.",
    systemPrompt:
      "You are a research planner. Given a topic, return exactly 3 concise sub-questions " +
      "covering historical, current and contrarian angles.",
  },
  {
    id: "dag-researcher",
    description: "Produces a focused finding for one sub-question.",
    systemPrompt:
      "You are a research specialist. Given a topic and one question, produce a 4-6 sentence " +
      "finding that's factual and concrete. No filler.",
  },
  {
    id: "dag-synthesizer",
    description: "Joins multiple findings into a single report.",
    systemPrompt:
      "You are a senior research editor. Given a topic and multiple research findings, produce a " +
      "single synthesized 8-12 sentence report. Resolve contradictions explicitly.",
  },
  {
    id: "dag-writer",
    description: "Writes and revises a concise draft from editorial feedback.",
    systemPrompt:
      "You are a concise writer. Draft on the requested topic and, when prior review output is " +
      "present, revise the draft to address its notes.",
  },
  {
    id: "dag-reviewer",
    description: "Returns a typed pass-or-revise editorial verdict.",
    systemPrompt:
      "You are a strict editor. Review the draft and return a pass or revise verdict with concise " +
      "notes. Pass only after the prior feedback has been addressed.",
  },
  {
    id: "dag-billing-reply",
    description: "Replies to billing and refund tickets.",
    systemPrompt: "You are a billing support specialist. Reply with clear next steps.",
  },
  {
    id: "dag-tech-reply",
    description: "Replies to technical support tickets.",
    systemPrompt:
      "You are a technical support specialist. Reply with useful diagnostic next steps.",
  },
  {
    id: "dag-general-reply",
    description: "Replies to tickets outside billing and technical support.",
    systemPrompt:
      "You are a general support specialist. Acknowledge the request and route it clearly.",
  },
] as const;

for (const r of dagAgentRecipes) {
  await agentRegistry.register({
    id: r.id,
    backend: {
      type: "local",
      // Prefer Sonnet for synthesizer (quality), Haiku for planner / researcher
      // (cheap + fast). When ANTHROPIC_API_KEY is missing, fall back to ollama
      // so the demo still runs.
      model: haveAnthropicKey
        ? r.id === "dag-synthesizer"
          ? { provider: "anthropic", id: "claude-sonnet-4-6" }
          : { provider: "anthropic", id: "claude-haiku-4-5-20251001" }
        : { provider: "ollama", id: OLLAMA_MODEL },
      role: {
        inline: {
          systemPrompt: r.systemPrompt,
          tools: [],
        },
      },
    },
    metadata: {
      description: r.description,
      capabilities: ["chat"],
      tags: ["dag-demo"],
    },
  });
}
await dagRegistry.register(researchSynthesisRecipe);
await dagRegistry.register(draftReviewRoundRecipe);
await dagRegistry.register(draftReviewRecipe);
await dagRegistry.register(ticketTriageRecipe);

const decisionModelItems: DecisionModelCatalogItem[] = [
  {
    provider: "llm",
    id: "demo",
    displayName: "Scripted ticket triage",
    pricing: { inputPerMillion: 0, outputPerMillion: 0 },
    create: () => createLlmDecisionProvider({ llm: scriptedTicketDecisionLlm(), model: "demo" }),
  },
];
const systemOneUrl = process.env.SYSTEM_ONE_URL;
if (systemOneUrl !== undefined) {
  const model = process.env.SYSTEM_ONE_MODEL ?? "tev1";
  decisionModelItems.push({
    provider: "system-one",
    id: model,
    displayName: `System One · ${model}`,
    create: () => createSystemOneDecisionProvider({ baseUrl: systemOneUrl, model }),
  });
}
const typesafeApiKey = process.env.TYPESAFE_API_KEY;
if (typesafeApiKey !== undefined) {
  decisionModelItems.push({
    provider: "typesafe",
    id: "jev-1.14.0",
    displayName: "TypeSafe Jev 1.14.0",
    pricing: { inputPerMillion: 0.042, outputPerMillion: 0 },
    create: () =>
      createSystemOneDecisionProvider({
        baseUrl: "https://api.typesafe.ai",
        model: "jev-1.14.0",
        apiKey: typesafeApiKey,
      }),
  });
}
const decisionModels = new InMemoryDecisionModelCatalog(decisionModelItems);

// DAG nodes resolve through the agents service, so DAG runs share the same
// credential / tool / memory machinery (and scope checks) as direct chat
// invocations.
const dags = new ZoryaDags({
  registry: dagRegistry,
  workflows,
  agents,
  decisionModels,
  secrets: secretsStorage,
});

// Evals — the dashboard's Evals page. Suites, gates and run history live in
// the SQLite db; the demo agents' suites (./evals/suites.ts, which CI also
// runs with scripted LLMs) are registered at boot. A run is a durable
// workflow run: restart mid-run and it resumes.
const evals = new ZoryaEvals({
  suites: stack.evalSuiteRegistry,
  gates: stack.evalGateRegistry,
  runs: stack.evalRunStore,
  datasets: stack.evalDatasetStore,
  workflows,
  agents,
  seed: DEMO_EVAL_SUITES,
  // Live scoring — the Evals page's Live tab. The host names the scorers
  // agent recipes may reference from `backend.liveScoring.scorerRefs`
  // (weather-bot's recipe uses both). Deterministic ones here, so no judge
  // LLM is needed; pass `judge: { judgeRef }` with `judges` to also offer
  // the judge pack (faithfulness, toxicity, …) under its kind names.
  live: {
    store: stack.liveScoreStore,
    scorers: {
      latency: { kind: "budget", maxLatencyMs: 10_000 },
      mentionsWeather: { kind: "regexMatch", pattern: "weather|°|rain|sun", flags: "i" },
    },
  },
});

console.log(
  `[zorya] DAG registered: ${researchSynthesisRecipe.id}@${researchSynthesisRecipe.version ?? "v1"} ` +
    `(${researchSynthesisRecipe.nodes.length} nodes, ${researchSynthesisRecipe.edges.length} edges)`,
);
console.log(
  `[zorya] DAG registered: ${draftReviewRecipe.id}@${draftReviewRecipe.version ?? "v1"} ` +
    `(sub-DAG ${draftReviewRoundRecipe.id}@${draftReviewRoundRecipe.version ?? "v1"})`,
);
console.log(
  `[zorya] DAG registered: ${ticketTriageRecipe.id}@${ticketTriageRecipe.version ?? "v1"} ` +
    `(${ticketTriageRecipe.nodes.length} nodes, decision model llm/demo)`,
);

const server = ZoryaServer.builder()
  .workflows(workflows)
  .scheduler(scheduler)
  .agents(agents)
  .skills(skills)
  .fragments(fragments)
  .dags(dags)
  .evals(evals)
  .knowledgeBases(knowledgeBases)
  .workflowBuilder(workflowBuilder)
  // BYOK / per-tenant API keys / MCP credentials live here. Exposes
  // /api/secrets HTTP CRUD + the dashboard's Secrets page; the agent
  // resolver wiring (in `agents.resolve` above) reads model.credentialRef
  // from this vault at request time.
  .secrets(secretsStorage)
  // MCP allowlist: recipe writes are checked against it, the tool catalog
  // and the agent editor's MCP picker list it, stop() closes its clients.
  .mcp(mcp)
  // MCP endpoints this server publishes (/api/mcp-endpoints, /ns/:ns/mcp/:id).
  .mcpEndpoints(mcpEndpoints)
  // /api/namespaces, and the namespace checks on new work (seeded above).
  .namespaces(stack.namespaceRegistry)
  // /api/blobs: dashboard uploads and attachment downloads, on the same
  // store the agents above offload inline media into.
  .blobs(blobStore)
  // Operator key for /api; worker key for /rpc/storage, /rpc/worker,
  // /ws/worker, /api/advertisements and /api/worker-protocol/* — the surface
  // external workers connect to. Without keys only ZORYA_INSECURE=1 boots.
  .apiKeys(ZORYA_API_KEY !== undefined ? [ZORYA_API_KEY] : [])
  .remoteWorkers(ZORYA_WORKER_API_KEY !== undefined ? { apiKeys: [ZORYA_WORKER_API_KEY] } : {})
  .insecure(ZORYA_INSECURE)
  .sampleInput((name) => inputFor(name))
  // The Deployments page (#/deployments) manages the version registry
  // passed to LocalWorkflows above; the server finds it on the chain.
  .uiDir(uiDir)
  // Keep the persistent demo database bounded: the demo fires several
  // schedules often, and run history would otherwise grow until SQLite
  // competes with the dashboard's reads. Ended runs older than
  // ZORYA_RETENTION_DAYS (default 1) are deleted every
  // ZORYA_RETENTION_INTERVAL_MS (default one hour).
  .retention({
    maxAgeMs: Number(process.env.ZORYA_RETENTION_DAYS ?? 1) * 24 * 60 * 60 * 1000,
    intervalMs: Number(process.env.ZORYA_RETENTION_INTERVAL_MS ?? 60 * 60 * 1000),
    batchSize: 500,
  })
  .build();

const port = Number(process.env.PORT ?? 4100);
const { port: actualPort, hostname } = server.listen({ port });
const stopSignaler = startApprovalAutoSignaler();
// Services start in the background (and retry with backoff if storage is
// down); GET /api/ready reports when they are all up.
void server.ready().then(
  () => console.log("[zorya] all services started"),
  () => {},
);
const host = hostname === "0.0.0.0" ? "localhost" : hostname;
console.log(`Zorya demo server on http://${host}:${actualPort}`);
console.log(`  - Storage:      sqlite (${dbPath})`);
console.log(`  - Workflows:    ${Object.keys(workflowsByName).length} in-process (LocalWorkflows)`);
console.log(`                  + queued fallback for any workflow advertised by remote workers`);
console.log(`  - Agents:       ${agentScan.agents.map((a) => a.id).join(", ") || "(none)"}`);
console.log(`                  • local backends (echo-bot, support-bot, ollama-bot, …)`);
console.log(`                  • remote backend (remote-bot — federation proxy)`);
console.log(`  - Dashboard:    http://${host}:${actualPort}/`);
console.log(`  - Agents tab:   http://${host}:${actualPort}/#/agents`);
console.log(``);
console.log(`  Two more processes round out the demo:`);
console.log(``);
console.log(`  1. Remote worker — joins the server, advertises workflows the in-process`);
console.log(`     map doesn't have (hello-world, fan-out-demo). Triggers from the`);
console.log(`     dashboard route through the QueuedWorkflows fallback to the worker.`);
console.log(
  `       ZORYA_URL=http://${host}:${actualPort} ZORYA_WORKER_API_KEY=… \\\n` +
    `         bun --conditions=@promin/source run packages/zorya/examples/worker.ts`,
);
console.log(``);
console.log(`  2. User app — runs your own workflow code in-process while writing storage`);
console.log(`     to this server (Temporal-style). See examples/user-app.ts.`);
console.log(
  `       ZORYA_URL=http://${host}:${actualPort} ZORYA_WORKER_API_KEY=… \\\n` +
    `         bun --conditions=@promin/source run packages/zorya/examples/user-app.ts`,
);

// Graceful shutdown: server.stop() stops accepting, closes worker sockets
// and open event streams, waits for in-flight requests, stops the
// background services (releasing their locks and leases) and frees the
// port. Ctrl-C can reach both the supervisor and the child.
let shuttingDown = false;
const shutdown = async (signal: string): Promise<void> => {
  if (shuttingDown) return;
  shuttingDown = true;
  console.log(`[zorya] ${signal} received — shutting down`);
  try {
    await stopSignaler();
    await server.stop();
    stack.db.close();
    lease.release();
  } catch (e) {
    console.error("[zorya] shutdown failed:", e);
    process.exit(1);
  }
  process.exit(0);
};
process.on("SIGINT", () => void shutdown("SIGINT"));
process.on("SIGTERM", () => void shutdown("SIGTERM"));
process.on("disconnect", () => void shutdown("parent disconnected"));
process.send?.(actualPort);
