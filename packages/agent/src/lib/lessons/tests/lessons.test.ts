import { expect, it } from "bun:test";
import { lessonStoreTestSuite } from "../lesson-store-test-suite.ts";
import { InMemoryLessonStore, createLessonsAbility } from "../lessons.ts";
import { createSkillsAbility } from "../../skills/skills-ability.ts";

lessonStoreTestSuite(() => new InMemoryLessonStore());

it("remembers only with approval, once per call", async () => {
  const [search, remember] = createLessonsAbility({ store: new InMemoryLessonStore() }).tools!;
  expect(remember!.requireApproval).toBe(true);
  const ctx = { scope: { namespaceId: "n", threadId: "t" }, turnId: "w", toolCallId: "c" };
  await remember!.execute({ lesson: "Staging resets every night." }, ctx);
  await remember!.execute({ lesson: "Staging resets every night." }, ctx);
  const elsewhere = { ...ctx, scope: { namespaceId: "n", threadId: "t2" } };
  expect(await search!.execute({ query: "staging" }, elsewhere)).toBe(
    "- Staging resets every night.",
  );
});

it("offers skills from markdown files", async () => {
  const text = "---\nname: Release\ndescription: How to release.\n---\nTag first.";
  const { instructions, tools } = await createSkillsAbility({
    documents: [{ name: "r.md", text }],
  });
  expect(instructions).toContain("- release: How to release.");
  expect(await tools![0]!.execute({ id: "release" })).toMatchObject({ body: "Tag first." });
  const bad = createSkillsAbility({ documents: [{ name: "r.md", text: "no frontmatter" }] });
  await expect(bad).rejects.toThrow("r.md is not a skill");
});
