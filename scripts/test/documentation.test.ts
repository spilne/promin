import { expect, test } from "bun:test";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  llmsPage,
  markdownFile,
  markdownForAgents,
  parseFrontmatter,
  sidebarSections,
  SITE_URL,
  writeLlmsFiles,
} from "../../documentation/.vitepress/llms.ts";
import { markdownForSite, renderEmbed, rewriteEmbeds } from "../../documentation/build.ts";

test("README prose is safe Vue Markdown while code and relative source links stay useful", () => {
  const content =
    "Use {input} and <T>. `Map<A>`\n```ts\nconst input = { n: 1 };\n```\n[example](./example.ts)";
  const converted = markdownForSite(content, join(import.meta.dir, "README.md"));
  expect(converted).toContain("&#123;input&#125; and &lt;T&gt;");
  expect(converted).toContain("`Map<A>`");
  expect(markdownForSite("> **Note:** {input}", "README.md")).toStartWith("> **Note:**");
  expect(converted).toContain("const input = { n: 1 };");
  expect(converted).toContain("https://github.com/spilne/promin/blob/main/scripts/test/example.ts");
});

test("embedded regions fail if renamed and code fences cannot be closed by the example", () => {
  expect(
    renderEmbed("// >>> example: main\nconst n = 1;\n// <<< example", "example.ts", "main"),
  ).toContain("const n = 1;");
  expect(() => renderEmbed("const n = 1;", "example.ts", "main")).toThrow("Missing");
  expect(renderEmbed('const text = "```";', "example.ts")).toStartWith("````ts");
});

test("docs regenerate from examples, stay stable, and reject malformed or missing references", async () => {
  const root = await mkdtemp(join(tmpdir(), "promin-docs-test-"));
  try {
    await writeFile(join(root, "example.ts"), "export const n = 1;\n");
    const original = "<!-- @embed example.ts -->\nold\n<!-- @end -->";
    const generated = await rewriteEmbeds(original, root);
    expect(generated).toContain("export const n = 1;");
    expect(await rewriteEmbeds(generated, root)).toBe(generated);
    await writeFile(join(root, "example.ts"), "export const n = 2;\n");
    expect(await rewriteEmbeds(generated, root)).toContain("export const n = 2;");
    await expect(rewriteEmbeds("<!-- @embed missing.ts -->", root)).rejects.toThrow("Malformed");
    await expect(
      rewriteEmbeds(original.replace("example.ts", "missing.ts"), root),
    ).rejects.toThrow();
    await expect(
      rewriteEmbeds(original.replace("example.ts", "../outside.ts"), root),
    ).rejects.toThrow("escapes");
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("pages become agent-readable Markdown: front matter parsed, escapes undone, site links absolute", () => {
  const { data, body } = parseFrontmatter(
    '---\ntitle: "Order \\u2014 ship"\ndescription: Plain text: with a colon\n---\n\nBody',
  );
  expect(data).toEqual({ title: "Order — ship", description: "Plain text: with a colon" });
  expect(body).toBe("\nBody");

  const markdown = markdownForAgents(
    [
      "<!-- @embed packages/agent/README.md -->",
      "Use &#123;input&#125; and &lt;T&gt;. See [tools](/docs/agent/overview#tools) and [start](/docs/getting-started/).",
      "```ts",
      'const html = "&lt;b&gt;"; // [kept](/docs/x)',
      "```",
      "<!-- @end -->",
    ].join("\n"),
  );
  expect(markdown).not.toContain("@embed");
  expect(markdown).toContain("Use {input} and <T>.");
  expect(markdown).toContain(`[tools](${SITE_URL}/docs/agent/overview.md#tools)`);
  expect(markdown).toContain(`[start](${SITE_URL}/docs/getting-started/index.md)`);
  expect(markdown).toContain('const html = "&lt;b&gt;"; // [kept](/docs/x)');
  expect(markdownFile("/docs/")).toBe("docs/index.md");

  expect(() => llmsPage({ route: "/docs/x", source: "---\ntitle: X\n---\n" })).toThrow(
    "description",
  );
});

test("llms.txt groups sidebar pages in order and every page gets a Markdown copy", async () => {
  const sidebar = [
    { text: "Home", link: "/docs/" },
    {
      text: "Agents",
      items: [
        { text: "Quickstart", link: "/docs/agent/quickstart" },
        { text: "Examples", items: [{ text: "One", link: "/docs/agent/examples/one" }] },
      ],
    },
  ];
  expect(sidebarSections(sidebar).map((s) => s.title)).toEqual([
    "Start here",
    "Agents",
    "Agents: Examples",
  ]);

  const root = await mkdtemp(join(tmpdir(), "promin-llms-test-"));
  try {
    const src = join(root, "src");
    const out = join(root, "out");
    await mkdir(join(src, "docs/agent/examples"), { recursive: true });
    await mkdir(out);
    const page = (title: string, body: string) =>
      `---\ntitle: ${title}\ndescription: About ${title}.\n---\n\n${body}\n`;
    await writeFile(join(src, "docs/index.md"), page("Home", "Welcome."));
    await writeFile(join(src, "docs/agent/quickstart.md"), page("Quickstart", "Run it."));
    await writeFile(
      join(src, "docs/agent/examples/one.md"),
      "---\ntitle: One\ndescription: First.\n---\n\n# One\n\nText.\n",
    );

    expect(await writeLlmsFiles({ srcDir: src, outDir: out, sidebar })).toEqual({ pages: 3 });
    const llms = await readFile(join(out, "llms.txt"), "utf8");
    expect(llms).toStartWith("# Promin\n\n> ");
    expect(llms).toContain(
      `## Agents\n\n- [Quickstart](${SITE_URL}/docs/agent/quickstart.md): About Quickstart.`,
    );
    expect(llms.indexOf("[Quickstart]")).toBeLessThan(llms.indexOf("[One]"));
    expect(await readFile(join(out, "docs/agent/quickstart.md"), "utf8")).toBe(
      "# Quickstart\n\n> About Quickstart.\n\nRun it.\n",
    );
    // A page with its own title keeps it rather than getting a second one.
    expect(await readFile(join(out, "docs/agent/examples/one.md"), "utf8")).toBe(
      "# One\n\nText.\n",
    );
    const full = await readFile(join(out, "llms-full.txt"), "utf8");
    for (const route of ["docs/index.md", "docs/agent/quickstart.md", "docs/agent/examples/one.md"])
      expect(full).toContain(`Source: ${SITE_URL}/${route}\n`);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});
