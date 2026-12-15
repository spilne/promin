import { createWorkflowRunner, InMemoryWorkflowStorage } from "@promin/workflow";
import type { z } from "zod";
import type { AgentEngineConfig } from "../agent-action.ts";
import type { LLMProvider } from "../llm-provider.ts";
import type { AgentTool } from "../tool.ts";
import { LocalAgent, type LocalAgentConfig } from "./local-agent.ts";

type Settings<Output> = Omit<AgentEngineConfig<Output>, "llm">;
type Runtime<Output> = Omit<LocalAgentConfig<Output>, "agent" | "runner"> & {
  readonly runner?: LocalAgentConfig<Output>["runner"];
};

/** Immutable agent settings. Each build creates a fresh in-memory runner unless supplied. */
export class AgentBuilder<Output = unknown, Model extends LLMProvider | undefined = undefined> {
  private constructor(
    private readonly settings: Settings<Output>,
    private readonly provider: Model,
  ) {}

  static named(name: string): AgentBuilder {
    if (!name.trim()) throw new Error("agent() requires a non-empty name");
    return new AgentBuilder({ name }, undefined);
  }

  model(provider: LLMProvider): AgentBuilder<Output, LLMProvider> {
    return new AgentBuilder(this.settings, provider);
  }

  instructions(systemPrompt: string): AgentBuilder<Output, Model> {
    return new AgentBuilder({ ...this.settings, systemPrompt }, this.provider);
  }

  /** Adds tools by their declared names. A duplicate is usually a preset conflict. */
  tools(...entries: AgentTool<any, any>[]): AgentBuilder<Output, Model> {
    const tools = new Map(Object.entries(this.settings.tools ?? {}));
    for (const entry of entries) {
      if (!entry.name.trim()) throw new Error("agent.tools() requires named tools");
      if (tools.has(entry.name))
        throw new Error(`Duplicate tool "${entry.name}" on agent "${this.settings.name}"`);
      tools.set(entry.name, entry);
    }
    return new AgentBuilder({ ...this.settings, tools: Object.fromEntries(tools) }, this.provider);
  }

  /** Limit model steps per turn. Defaults to 20. */
  maxSteps(maxSteps: number): AgentBuilder<Output, Model> {
    return this.configure({ maxSteps });
  }

  output<T>(outputSchema: z.ZodType<T>): AgentBuilder<T, Model> {
    return new AgentBuilder<T, Model>({ ...this.settings, outputSchema }, this.provider);
  }

  /** Configure less common engine settings, including budgets and guardrails. */
  configure(
    options: Omit<Settings<Output>, "name" | "tools" | "outputSchema">,
  ): AgentBuilder<Output, Model> {
    const settings = { ...this.settings, ...options };
    const { maxSteps } = settings;
    if (maxSteps !== undefined && (!Number.isSafeInteger(maxSteps) || maxSteps < 1))
      throw new Error(`Agent "${settings.name}" requires maxSteps to be a positive integer`);
    return new AgentBuilder(settings, this.provider);
  }

  build(
    this: Model extends LLMProvider ? AgentBuilder<Output, Model> : never,
    runtime: Runtime<Output> = {},
  ): LocalAgent<Output> {
    if (!this.provider)
      throw new Error(`Agent "${this.settings.name}" needs .model(provider) before .build()`);
    return new LocalAgent<Output>({
      ...runtime,
      runner: runtime.runner ?? createWorkflowRunner({ storage: new InMemoryWorkflowStorage() }),
      agent: { ...this.settings, llm: this.provider },
    });
  }
}

/** Start a reusable local agent preset. Supply a model before building. */
export function agent(name: string): AgentBuilder {
  return AgentBuilder.named(name);
}
