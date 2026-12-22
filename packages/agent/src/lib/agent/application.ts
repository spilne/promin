import { ProminConfigurationError } from "./configuration-error.ts";
import {
  createWorkflowApp,
  InMemoryWorkflowStorage,
  type BoundWorkflow,
  type Workflow,
  type WorkflowRunner,
  type WorkflowRunnerConfig,
} from "@promin/workflow";
import type { AgentTurnHooks } from "../agent-action.ts";
import type { LLMProvider } from "../llm-provider.ts";
import type { AgentTool } from "../tool.ts";
import { composeTurnHooks } from "./turn-middleware.ts";
import { collectTools, type AgentBuilder, type AgentDefaults } from "./agent-builder.ts";
import type { LocalAgent, LocalAgentConfig } from "./local-agent.ts";

type Agents = Record<string, AgentBuilder<any, any>>;
type Workflows = Record<string, Workflow<any, any, any>>;
type Runtime = Omit<LocalAgentConfig<unknown>, "agent" | "runner"> & { runner?: WorkflowRunner };
type Dependencies = {
  model?: LLMProvider;
  middleware?: readonly AgentTurnHooks[];
  storage?: WorkflowRunnerConfig["storage"];
  tools?: readonly AgentTool<any, any>[];
};

export interface ProminApp<A extends Agents, W extends Workflows> {
  readonly runner: WorkflowRunner;
  agent<K extends keyof A & string>(
    name: K,
  ): A[K] extends AgentBuilder<infer T, any> ? LocalAgent<T> : never;
  workflow<K extends keyof W & string>(
    name: K,
  ): W[K] extends Workflow<infer I, infer O, infer E> ? BoundWorkflow<I, O, E> : never;
}

function register<T>(params: {
  current: Record<string, T>;
  additions: Record<string, T>;
  kind: string;
}) {
  const { current, additions, kind } = params;
  for (const key of Object.keys(additions)) {
    if (!key.trim())
      throw new ProminConfigurationError("invalid_name", `Expected a non-empty ${kind} key`);
    if (Object.hasOwn(current, key))
      throw new ProminConfigurationError("duplicate_registration", `Duplicate ${kind} "${key}"`);
  }
  return { ...current, ...additions };
}

function lookup<T>(params: { entries: Map<string, T>; key: string; kind: string }): T {
  const { entries, key, kind } = params;
  const found = entries.get(key);
  if (!found) {
    const names = [...entries.keys()].sort();
    const hint = names.length
      ? `Registered keys: ${names.join(", ")}.`
      : `Register one with .${kind}s({...}) before building.`;
    throw new ProminConfigurationError("unknown_registration", `Unknown ${kind} "${key}". ${hint}`);
  }
  return found;
}

/** Immutable registration preset. Each build owns one runner unless one is injected. */
export class ProminBuilder<A extends Agents = {}, W extends Workflows = {}> {
  private constructor(
    private readonly agentsByName: A,
    private readonly workflowsByName: W,
    private readonly deps: Dependencies,
  ) {}

  static create(): ProminBuilder {
    return new ProminBuilder({}, {}, {});
  }

  model(model: LLMProvider): ProminBuilder<A, W> {
    return new ProminBuilder(this.agentsByName, this.workflowsByName, { ...this.deps, model });
  }

  storage(storage: WorkflowRunnerConfig["storage"]): ProminBuilder<A, W> {
    return new ProminBuilder(this.agentsByName, this.workflowsByName, { ...this.deps, storage });
  }

  /** These tools are added to every registered agent. */
  tools(...tools: AgentTool<any, any>[]): ProminBuilder<A, W> {
    return new ProminBuilder(this.agentsByName, this.workflowsByName, {
      ...this.deps,
      tools: [...(this.deps.tools ?? []), ...tools],
    });
  }

  /** Wrap every agent turn, outside any hooks configured on the agent itself. */
  use(...layers: AgentTurnHooks[]): ProminBuilder<A, W> {
    return new ProminBuilder(this.agentsByName, this.workflowsByName, {
      ...this.deps,
      middleware: [...(this.deps.middleware ?? []), ...layers],
    });
  }

  agents<B extends Agents>(agents: B): ProminBuilder<A & B, W> {
    return new ProminBuilder(
      register({ current: this.agentsByName, additions: agents, kind: "agent" }) as A & B,
      this.workflowsByName,
      this.deps,
    );
  }

  workflows<B extends Workflows>(workflows: B): ProminBuilder<A, W & B> {
    return new ProminBuilder(
      this.agentsByName,
      register({
        current: this.workflowsByName,
        additions: workflows,
        kind: "workflow",
      }) as W & B,
      this.deps,
    );
  }

  build(runtime: Runtime = {}): ProminApp<A, W> {
    if (runtime.runner && this.deps.storage)
      throw new ProminConfigurationError(
        "conflicting_runtime",
        "Choose .storage(storage) or .build({ runner })",
      );
    const app = createWorkflowApp(
      runtime.runner
        ? { runner: runtime.runner }
        : { storage: this.deps.storage ?? new InMemoryWorkflowStorage() },
    );
    const defaults: AgentDefaults = {
      model: this.deps.model,
      tools: this.deps.tools?.length
        ? Object.freeze(collectTools({ entries: this.deps.tools }))
        : undefined,
      hooks: this.deps.middleware?.length ? composeTurnHooks(...this.deps.middleware) : undefined,
    };
    const agents = new Map<string, LocalAgent<any>>();
    for (const [key, preset] of Object.entries(this.agentsByName)) {
      agents.set(key, preset.withDefaults(defaults).build({ ...runtime, runner: app.runner }));
    }
    const workflows = new Map(
      Object.entries(this.workflowsByName).map(([key, def]) => [key, app.workflow(def)]),
    );
    return {
      runner: app.runner,
      agent: ((key: string) => lookup({ entries: agents, key, kind: "agent" })) as ProminApp<
        A,
        W
      >["agent"],
      workflow: ((key: string) =>
        lookup({ entries: workflows, key, kind: "workflow" })) as ProminApp<A, W>["workflow"],
    };
  }
}

export function promin(): ProminBuilder {
  return ProminBuilder.create();
}
