import type { AgentTurnHooks } from "../agent-action.ts";
import type { AgentTool } from "../tool.ts";

/**
 * Something an agent can do: tools, when to use them, and what to clean up
 * after a turn. A general agent is a model with a few of these, added with
 * `agent(name).abilities(...)`.
 *
 * One ability serves every thread of the agent at once, so it keeps nothing
 * about a thread itself: its tools read `ctx.scope` and `ctx.turnFence`.
 */
export interface AgentAbility {
  /** Unique within an agent. Also the heading of its instructions. */
  readonly name: string;
  /** Added to the system prompt. Say when to use the tools, not what they do. */
  readonly instructions?: string;
  readonly tools?: ReadonlyArray<AgentTool<any, any>>;
  /**
   * Tools that come and go while the agent runs, read at every step. One with
   * the name of another tool is left out.
   */
  readonly liveTools?: () => ReadonlyArray<AgentTool<any, any>>;
  readonly hooks?: AgentTurnHooks;
}
