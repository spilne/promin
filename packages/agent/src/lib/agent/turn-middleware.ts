import type { AgentTurnHooks } from "../agent-action.ts";

/** Each side of the chain runs in one journaled activity. Keep hooks idempotent. */
export function composeTurnHooks(...layers: AgentTurnHooks[]): AgentTurnHooks {
  const before = layers.flatMap((layer) => layer.beforeTurn ?? []);
  const after = layers.flatMap((layer) => layer.afterTurn ?? []).reverse();
  const hooks: AgentTurnHooks = {};
  if (before.length) {
    hooks.beforeTurn = async (turn) => {
      let messages = turn.messages;
      for (const run of before) {
        messages = (await run({ ...turn, messages })) ?? messages;
      }
      return messages;
    };
  }
  if (after.length) {
    hooks.afterTurn = async (turn) => {
      for (const run of after) await run(turn);
    };
  }
  const settled = layers.flatMap((layer) => layer.settled ?? []).reverse();
  if (settled.length) {
    hooks.settled = async (turn) => {
      await Promise.allSettled(settled.map((run) => run(turn)));
    };
  }
  return hooks;
}
