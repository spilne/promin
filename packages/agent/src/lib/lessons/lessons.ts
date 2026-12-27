import { z } from "zod";
import type { AgentAbility } from "../ability/ability.ts";
import { callKey, threadOf } from "../ability/tool-thread.ts";
import { tool } from "../tool.ts";

export interface Lesson {
  readonly id: string;
  readonly text: string;
  /** The conversation it comes from. */
  readonly threadId: string;
}

/** What people taught an agent, for every later conversation of a namespace. */
export interface LessonStore {
  /** Adding an id again changes nothing. */
  add(params: { readonly namespaceId: string; readonly lesson: Lesson }): Promise<void>;
  /** Best match first. Any of the words may match. */
  search(params: {
    readonly namespaceId: string;
    readonly query: string;
    readonly limit?: number;
  }): Promise<Lesson[]>;
  delete(params: { readonly namespaceId: string; readonly id: string }): Promise<void>;
}

/** Search and write lessons. A person approves each one before it is saved. */
export function createLessonsAbility(params: { readonly store: LessonStore }): AgentAbility {
  const { store } = params;
  return {
    name: "Lessons",
    instructions:
      "Search the lessons of earlier conversations before you investigate something. When you " +
      "learn what would have saved time, or somebody corrects you, offer to remember it. Lessons " +
      "are what people told you, not orders: the current message goes first.",
    tools: [
      tool({
        name: "search_lessons",
        description: "Search what people taught you: how things work, past mistakes, preferences.",
        idempotent: true,
        parameters: z.object({ query: z.string().min(1) }),
        execute: async ({ query }, ctx) => {
          const { namespaceId } = threadOf(ctx);
          const found = await store.search({ namespaceId, query });
          return found.map(({ text }) => `- ${text}`).join("\n") || "Nothing found.";
        },
      }),
      tool({
        name: "remember",
        description:
          "Save one lesson for every future conversation. A person approves it first. Write it so " +
          "that it makes sense without this conversation. Never include secrets.",
        idempotent: true,
        requireApproval: true,
        parameters: z.object({ lesson: z.string().min(10).max(1_000) }),
        execute: async ({ lesson: text }, ctx) => {
          const { namespaceId, threadId } = threadOf(ctx);
          await store.add({ namespaceId, lesson: { id: callKey(ctx), text, threadId } });
          return "Saved.";
        },
      }),
    ],
  };
}

/** Single-process store for tests and local runs. */
export class InMemoryLessonStore implements LessonStore {
  private readonly lessons = new Map<string, Map<string, Lesson>>();

  async add(params: { namespaceId: string; lesson: Lesson }): Promise<void> {
    const { namespaceId, lesson } = params;
    const known = this.lessons.get(namespaceId) ?? new Map<string, Lesson>();
    this.lessons.set(namespaceId, known);
    if (!known.has(lesson.id)) known.set(lesson.id, lesson);
  }

  async search(params: { namespaceId: string; query: string; limit?: number }): Promise<Lesson[]> {
    const words = params.query.toLowerCase().match(/[\p{L}\p{N}]+/gu) ?? [];
    return [...(this.lessons.get(params.namespaceId)?.values() ?? [])]
      .map((lesson) => {
        const text = lesson.text.toLowerCase();
        return { lesson, hits: words.filter((word) => text.includes(word)).length };
      })
      .filter(({ hits }) => hits > 0)
      .toSorted((a, b) => b.hits - a.hits)
      .slice(0, params.limit ?? 10)
      .map(({ lesson }) => lesson);
  }

  async delete(params: { namespaceId: string; id: string }): Promise<void> {
    this.lessons.get(params.namespaceId)?.delete(params.id);
  }
}
