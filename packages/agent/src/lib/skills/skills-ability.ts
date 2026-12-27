import type { AgentAbility } from "../ability/ability.ts";
import { InMemorySkillRegistry } from "../versioned-registry/in-memory-registries.ts";
import { createLoadSkillTool } from "./load-skill-tool.ts";
import { parseMarkdownSkill } from "./parse-markdown-skill.ts";
import type { ResolvedSkillEntry } from "./resolve-skill-catalog.ts";

/**
 * Written know-how the model loads when a task needs it: how this team
 * releases, what a good report looks like. `documents` are markdown files with
 * a `name` and a `description` in their frontmatter, trusted like the prompt.
 */
export async function createSkillsAbility(params: {
  readonly documents: ReadonlyArray<{ readonly name: string; readonly text: string }>;
}): Promise<AgentAbility> {
  const registry = new InMemorySkillRegistry();
  const catalog: ResolvedSkillEntry[] = [];
  for (const { name, text } of params.documents) {
    const parsed = parseMarkdownSkill({ text, fallbackId: name.replace(/\.md$/i, "") });
    if (!parsed || "warning" in parsed) {
      throw new Error(`${name} is not a skill: ${parsed?.warning ?? "it has no frontmatter"}`);
    }
    const { id, version, description, whenToUse } = await registry.register(parsed.skill);
    if (catalog.some((entry) => entry.id === id)) throw new Error(`Two skills are called ${id}.`);
    catalog.push({ id, version, description, whenToUse });
  }
  const list = catalog.map(({ id, description }) => `- ${id}: ${description}`);
  return {
    name: "Skills",
    ...(catalog.length > 0 && {
      instructions: ["When a task matches one of these, load the skill first:", ...list].join("\n"),
      tools: [createLoadSkillTool({ registry, catalog })],
    }),
  };
}
