// Machine-readable copies of the documentation for coding agents, following
// the llms.txt convention (https://llmstxt.org): `llms.txt` indexes every page
// with a one-line description, `llms-full.txt` concatenates them, and each
// page gets a raw Markdown copy next to its HTML (`/docs/x.html` → `/docs/x.md`).
// VitePress calls `writeLlmsFiles` from `buildEnd`; `scripts/check-documentation.ts`
// verifies the output.

import { mkdir, readFile, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import type { DefaultTheme } from "vitepress";

export const SITE_URL = "https://spilne.github.io/promin";

export const LLMS_TITLE = "Promin";

export const LLMS_SUMMARY =
  "Self-hosted TypeScript stack for durable AI agents and workflows: journaled agent turns, " +
  "tools, memory, human approvals, evals with promotion gates, durable workflows with " +
  "distributed workers and scheduling, the Zorya control plane, and DataFrame analytics. MIT licensed.";

export interface LlmsPage {
  /** Site route, e.g. `/docs/agent/overview` or `/docs/getting-started/`. */
  readonly route: string;
  readonly title: string;
  readonly description: string;
  /** Page Markdown without front matter, rewritten for agents (see `markdownForAgents`). */
  readonly markdown: string;
}

export interface LlmsSection {
  readonly title: string;
  readonly pages: ReadonlyArray<LlmsPage>;
}

/** Split YAML front matter of flat `key: value` lines from the page body. */
export function parseFrontmatter(markdown: string): {
  data: Record<string, string>;
  body: string;
} {
  const match = markdown.match(/^---\r?\n([\s\S]*?)\r?\n---\r?\n?/);
  if (!match) return { data: {}, body: markdown };
  const data: Record<string, string> = {};
  for (const line of match[1]!.split(/\r?\n/)) {
    const entry = line.match(/^([A-Za-z][\w-]*):\s*(.*)$/);
    if (!entry || entry[2] === "") continue;
    const value = entry[2]!.trim();
    if (value.startsWith('"')) data[entry[1]!] = JSON.parse(value) as string;
    else if (value.startsWith("'")) data[entry[1]!] = value.slice(1, -1).replaceAll("''", "'");
    else data[entry[1]!] = value;
  }
  return { data, body: markdown.slice(match[0].length) };
}

/** The URL of a route's raw Markdown copy. */
export function markdownUrl(route: string): string {
  const [path, hash] = route.split("#") as [string, string | undefined];
  const file = path.endsWith("/") ? `${path}index.md` : `${path}.md`;
  return `${SITE_URL}${file}${hash === undefined ? "" : `#${hash}`}`;
}

/** Output path of a route's raw Markdown copy, relative to the site root. */
export function markdownFile(route: string): string {
  return markdownUrl(route).slice(SITE_URL.length + 1);
}

/**
 * Undo the escaping VitePress needs and make links absolute: embed markers
 * are dropped, `&#123;` / `&lt;` style entities in prose become characters
 * again, and site links point at the pages' Markdown copies.
 */
export function markdownForAgents(markdown: string): string {
  let fence: string | undefined;
  const lines: string[] = [];
  for (const line of markdown.split("\n")) {
    const marker = line.match(/^\s*(`{3,}|~{3,})/);
    if (marker) {
      if (!fence) fence = marker[1]!;
      else if (marker[1]![0] === fence[0] && marker[1]!.length >= fence.length) fence = undefined;
      lines.push(line);
      continue;
    }
    if (fence) {
      lines.push(line);
      continue;
    }
    if (/^<!-- @(?:embed [^\s]+|end) -->$/.test(line.trim())) continue;
    lines.push(
      line
        .replace(/\]\((\/docs\/[^\s)]*)\)/g, (_all, route: string) => `](${markdownUrl(route)})`)
        .replaceAll("&#123;", "{")
        .replaceAll("&#125;", "}")
        .replaceAll("&lt;", "<")
        .replaceAll("&gt;", ">"),
    );
  }
  return `${lines
    .join("\n")
    .replace(/\n{3,}/g, "\n\n")
    .trim()}\n`;
}

/** Read one page's source and prepare it for the llms files. */
export function llmsPage(params: {
  route: string;
  source: string;
  fallbackTitle?: string;
}): LlmsPage {
  const { data, body } = parseFrontmatter(params.source);
  const title = data["title"] ?? params.fallbackTitle;
  const description = data["description"];
  if (!title) throw new Error(`${params.route}: front matter needs a title`);
  if (!description)
    throw new Error(`${params.route}: front matter needs a description for llms.txt`);
  return { route: params.route, title, description, markdown: markdownForAgents(body) };
}

/**
 * Group sidebar links into llms.txt sections in sidebar order: top-level
 * links form "Start here", each group its own section, and nested groups a
 * section named after both.
 */
export function sidebarSections(
  sidebar: ReadonlyArray<DefaultTheme.SidebarItem>,
): Array<{ title: string; links: Array<{ route: string; text: string }> }> {
  const sections: Array<{ title: string; links: Array<{ route: string; text: string }> }> = [];
  const start = { title: "Start here", links: [] as Array<{ route: string; text: string }> };
  sections.push(start);
  const visit = (items: ReadonlyArray<DefaultTheme.SidebarItem>, title: string) => {
    const section = { title, links: [] as Array<{ route: string; text: string }> };
    sections.push(section);
    for (const item of items) {
      if (item.items) visit(item.items, `${title}: ${item.text ?? ""}`.trim());
      else if (item.link) section.links.push({ route: item.link, text: item.text ?? item.link });
    }
  };
  for (const item of sidebar) {
    if (item.items) visit(item.items, item.text ?? "");
    else if (item.link) start.links.push({ route: item.link, text: item.text ?? item.link });
  }
  return sections.filter((section) => section.links.length > 0);
}

export function renderLlmsTxt(sections: ReadonlyArray<LlmsSection>): string {
  const out = [
    `# ${LLMS_TITLE}`,
    "",
    `> ${LLMS_SUMMARY}`,
    "",
    `Every page below links to its raw Markdown copy. [llms-full.txt](${SITE_URL}/llms-full.txt) ` +
      "holds all of them in one file. Packages are published as `@promin/*`; the effect runtime " +
      "is perfect (`@spilne/perfect-core`).",
  ];
  for (const section of sections) {
    out.push("", `## ${section.title}`, "");
    for (const page of section.pages)
      out.push(`- [${page.title}](${markdownUrl(page.route)}): ${page.description}`);
  }
  return `${out.join("\n")}\n`;
}

/** A page as a standalone Markdown document: its title and description, then its body. */
export function pageDocument(page: LlmsPage): string {
  if (page.markdown.startsWith("# ")) return page.markdown;
  return `# ${page.title}\n\n> ${page.description}\n\n${page.markdown}`;
}

export function renderLlmsFull(sections: ReadonlyArray<LlmsSection>): string {
  const out = [`# ${LLMS_TITLE}`, "", `> ${LLMS_SUMMARY}`, ""];
  for (const section of sections) {
    for (const page of section.pages)
      out.push("---", "", `Source: ${markdownUrl(page.route)}`, "", pageDocument(page));
  }
  return `${out.join("\n").trim()}\n`;
}

/** The source file of a docs route, relative to the VitePress source directory. */
export function sourceFile(route: string): string {
  return route.endsWith("/") ? `${route.slice(1)}index.md` : `${route.slice(1)}.md`;
}

/** Write `llms.txt`, `llms-full.txt` and every page's `.md` copy into `outDir`. */
export async function writeLlmsFiles(params: {
  srcDir: string;
  outDir: string;
  sidebar: ReadonlyArray<DefaultTheme.SidebarItem>;
}): Promise<{ pages: number }> {
  const sections: LlmsSection[] = [];
  let pages = 0;
  for (const section of sidebarSections(params.sidebar)) {
    const sectionPages: LlmsPage[] = [];
    for (const link of section.links) {
      const source = await readFile(join(params.srcDir, sourceFile(link.route)), "utf8");
      const page = llmsPage({ route: link.route, source, fallbackTitle: link.text });
      const target = join(params.outDir, markdownFile(link.route));
      await mkdir(dirname(target), { recursive: true });
      await writeFile(target, pageDocument(page));
      sectionPages.push(page);
      pages++;
    }
    sections.push({ title: section.title, pages: sectionPages });
  }
  await writeFile(join(params.outDir, "llms.txt"), renderLlmsTxt(sections));
  await writeFile(join(params.outDir, "llms-full.txt"), renderLlmsFull(sections));
  return { pages };
}
