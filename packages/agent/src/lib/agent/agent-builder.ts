import { ProminConfigurationError } from "./configuration-error.ts";
import { createWorkflowRunner, InMemoryWorkflowStorage } from "@promin/workflow";
import type { z } from "zod";
import { composeTurnHooks } from "./turn-middleware.ts";
import type { AgentEngineConfig, AgentTurnHooks } from "../agent-action.ts";
import type { LLMProvider } from "../llm-provider.ts";
import type { AgentAbility } from "../ability/ability.ts";
import type { AgentTool } from "../tool.ts";
import { LocalAgent, type LocalAgentConfig } from "./local-agent.ts";

type Settings<Output> = Omit<AgentEngineConfig<Output>, "llm">;
type Runtime<Output> = Omit<LocalAgentConfig<Output>, "agent" | "runner"> & {
  readonly runner?: LocalAgentConfig<Output>["runner"];
};

export interface AgentDefaults {
  model?: LLMProvider;
  hooks?: AgentTurnHooks;
  tools?: Settings<unknown>["tools"];
}

function duplicateTool(params: { key: string; agentName?: string }) {
  const { key, agentName } = params;
  const where = agentName ? `agent "${agentName}"` : "application";
  return new ProminConfigurationError(
    "duplicate_registration",
    `Duplicate tool "${key}" on ${where}`,
  );
}

export function collectTools(params: {
  entries: readonly AgentTool<any, any>[];
  initial?: AgentDefaults["tools"];
  agentName?: string;
}) {
  const { entries, initial, agentName } = params;
  const tools = new Map(Object.entries(initial ?? {}));
  for (const entry of entries) {
    if (!entry.name.trim())
      throw new ProminConfigurationError("invalid_name", ".tools() requires named tools");
    if (tools.has(entry.name)) throw duplicateTool({ key: entry.name, agentName });
    tools.set(entry.name, entry);
  }
  return Object.fromEntries(tools);
}

function withAbilities<Output>(params: {
  settings: Settings<Output>;
  abilities: readonly AgentAbility[];
}): Settings<Output> {
  const { settings, abilities } = params;
  if (abilities.length === 0) return settings;
  const sections = abilities.flatMap(({ name, instructions }) =>
    instructions ? [`# ${name}\n${instructions.trim()}`] : [],
  );
  const systemPrompt = [settings.systemPrompt, ...sections].filter(Boolean).join("\n\n");
  const hooks = [...abilities.map((ability) => ability.hooks), settings.hooks].filter(
    (layer) => layer !== undefined,
  );
  const { tools: own, ...rest } = settings;
  const tools = collectTools({
    entries: abilities.flatMap((ability) => ability.tools ?? []),
    initial: own,
    agentName: settings.name,
  });
  const live = abilities.flatMap(({ liveTools }) => (liveTools ? [liveTools] : []));
  const getTools = () => ({
    ...Object.fromEntries(live.flatMap((read) => read().map((entry) => [entry.name, entry]))),
    ...tools,
  });
  return {
    ...rest,
    ...(systemPrompt && { systemPrompt }),
    ...(hooks.length > 0 && { hooks: composeTurnHooks(...hooks) }),
    ...(live.length > 0 ? { toolRegistry: { getTools, close: () => {} } } : { tools }),
  };
}

/** Immutable agent settings. Each build creates a fresh in-memory runner unless supplied. */
export class AgentBuilder<Output = unknown, Model extends LLMProvider | undefined = undefined> {
  private constructor(
    private readonly settings: Settings<Output>,
    private readonly provider: Model,
    private readonly attached: readonly AgentAbility[] = [],
  ) {}

  static named(name: string): AgentBuilder {
    if (!name.trim())
      throw new ProminConfigurationError("invalid_name", "agent() requires a non-empty name");
    return new AgentBuilder({ name }, undefined);
  }

  model(provider: LLMProvider): AgentBuilder<Output, LLMProvider> {
    return new AgentBuilder(this.settings, provider, this.attached);
  }

  private requireModel(fallback?: LLMProvider): LLMProvider {
    const provider = this.provider ?? fallback;
    if (!provider)
      throw new ProminConfigurationError(
        "missing_model",
        `Agent "${this.settings.name}" needs .model(provider) before .build()`,
      );
    return provider;
  }

  /** @internal Application dependencies are validated once per build. */
  withDefaults(defaults: AgentDefaults): AgentBuilder<Output, LLMProvider> {
    const { model, hooks, tools } = defaults;
    const settings = { ...this.settings };
    if (hooks) settings.hooks = settings.hooks ? composeTurnHooks(hooks, settings.hooks) : hooks;
    if (tools) {
      if (settings.tools) {
        for (const key of Object.keys(settings.tools)) {
          if (Object.hasOwn(tools, key)) throw duplicateTool({ key, agentName: settings.name });
        }
        settings.tools = { ...settings.tools, ...tools };
      } else settings.tools = tools;
    }
    return new AgentBuilder(settings, this.requireModel(model), this.attached);
  }

  instructions(systemPrompt: string): AgentBuilder<Output, Model> {
    return new AgentBuilder({ ...this.settings, systemPrompt }, this.provider, this.attached);
  }

  /** Adds tools by their declared names. A duplicate is usually a preset conflict. */
  tools(...entries: AgentTool<any, any>[]): AgentBuilder<Output, Model> {
    const tools = collectTools({
      entries,
      initial: this.settings.tools,
      agentName: this.settings.name,
    });
    return new AgentBuilder({ ...this.settings, tools }, this.provider, this.attached);
  }

  /**
   * Add what the agent can do. Each ability brings its tools, a section of
   * instructions after the agent's own, and its turn hooks.
   */
  abilities(...abilities: readonly AgentAbility[]): AgentBuilder<Output, Model> {
    const attached = [...this.attached, ...abilities];
    const names = attached.map((ability) => ability.name);
    const twice = names.find((name, i) => names.indexOf(name) !== i);
    if (twice !== undefined)
      throw new ProminConfigurationError(
        "duplicate_registration",
        `Duplicate ability "${twice}" on agent "${this.settings.name}"`,
      );
    return new AgentBuilder(this.settings, this.provider, attached);
  }

  /** Limit model steps per turn. Defaults to 20. */
  maxSteps(maxSteps: number): AgentBuilder<Output, Model> {
    return this.configure({ maxSteps });
  }

  output<T>(outputSchema: z.ZodType<T>): AgentBuilder<T, Model> {
    return new AgentBuilder<T, Model>(
      { ...this.settings, outputSchema },
      this.provider,
      this.attached,
    );
  }

  /** Configure less common engine settings, including budgets and guardrails. */
  configure(
    options: Omit<Settings<Output>, "name" | "tools" | "outputSchema">,
  ): AgentBuilder<Output, Model> {
    const settings = { ...this.settings, ...options };
    const { maxSteps } = settings;
    if (maxSteps !== undefined && (!Number.isSafeInteger(maxSteps) || maxSteps < 1))
      throw new ProminConfigurationError(
        "invalid_limit",
        `Agent "${settings.name}" requires maxSteps to be a positive integer`,
      );
    return new AgentBuilder(settings, this.provider, this.attached);
  }

  build(
    this: Model extends LLMProvider ? AgentBuilder<Output, Model> : never,
    runtime: Runtime<Output> = {},
  ): LocalAgent<Output> {
    const llm = this.requireModel();
    return new LocalAgent<Output>({
      ...runtime,
      runner: runtime.runner ?? createWorkflowRunner({ storage: new InMemoryWorkflowStorage() }),
      agent: { ...withAbilities({ settings: this.settings, abilities: this.attached }), llm },
    });
  }
}

/** Start a reusable local agent preset. Supply a model before building. */
export function agent(name: string): AgentBuilder {
  return AgentBuilder.named(name);
}
