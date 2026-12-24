import type { ToolPolicy, ToolVerdict } from "../tool.ts";

/** `*` in a pattern stands for any text. Every given field must match. */
export interface AccessRule {
  /** Names of tools, such as `github__*`. */
  readonly tools: ReadonlyArray<string>;
  /** Ids of the people who sent the message (`securityContext.actor.id`). */
  readonly people?: ReadonlyArray<string>;
  /** Ids of threads. */
  readonly threads?: ReadonlyArray<string>;
  readonly action: ToolVerdict;
}

/**
 * A `ToolPolicy` from a list of rules. The first rule that matches decides;
 * without one the tool's own `requireApproval` does. A rule about people never
 * matches a turn that nobody is known to have started, so end a list of
 * exceptions with a rule for everybody.
 */
export function createAccessPolicy(params: {
  readonly rules: ReadonlyArray<AccessRule>;
}): ToolPolicy {
  const rules = params.rules.map(({ tools, people, threads, action }) => ({
    tools: matcher(tools),
    people: people && matcher(people),
    threads: threads && matcher(threads),
    action,
  }));
  return ({ call, scope }) =>
    rules.find(
      (rule) =>
        rule.tools(call.name) &&
        (!rule.people || rule.people(scope?.securityContext?.actor.id)) &&
        (!rule.threads || rule.threads(scope?.threadId)),
    )?.action;
}

function matcher(patterns: ReadonlyArray<string>): (value: string | undefined) => boolean {
  const source = patterns.map((pattern) =>
    pattern
      .split("*")
      .map((part) => part.replace(/[\\^$.*+?()[\]{}|/-]/g, "\\$&"))
      .join("[^]*"),
  );
  const expression = new RegExp(`^(?:${source.join("|")})$`);
  return (value) => patterns.length > 0 && value !== undefined && expression.test(value);
}
