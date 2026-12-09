import { defineConfig } from "vitepress";
import { slug } from "github-slugger";
import { writeLlmsFiles } from "./llms.ts";
import { sidebar } from "./sidebar.ts";

const REPO = "https://github.com/spilne/promin";

export default defineConfig({
  title: "Promin",
  description:
    "Self-hosted durable AI agents and workflows for TypeScript: journaled turns, evals, workers and the Zorya control plane.",
  base: "/promin/",
  cleanUrls: true,
  lastUpdated: true,
  srcExclude: ["README.md"],
  ignoreDeadLinks: "localhostLinks",
  // Source READMEs use GitHub heading links in their tables of contents.
  markdown: { anchor: { slugify: slug }, headers: { slugify: slug } },
  head: [
    ["meta", { name: "theme-color", content: "#3c8772" }],
    ["link", { rel: "alternate", type: "text/plain", title: "llms.txt", href: "/promin/llms.txt" }],
  ],
  // Machine-readable docs for coding agents: llms.txt, llms-full.txt and a
  // Markdown copy of every page next to its HTML.
  async buildEnd(siteConfig) {
    await writeLlmsFiles({ srcDir: siteConfig.srcDir, outDir: siteConfig.outDir, sidebar });
  },
  themeConfig: {
    nav: [
      { text: "Guide", link: "/docs/getting-started/" },
      { text: "Concepts", link: "/docs/getting-started/concepts" },
      { text: "Agents", link: "/docs/agent/quickstart" },
      { text: "Workflows", link: "/docs/workflow/overview" },
      { text: "Perfect", link: "https://spilne.github.io/perfect/" },
    ],
    sidebar,
    socialLinks: [{ icon: "github", link: REPO }],
    editLink: {
      pattern: `${REPO}/edit/main/documentation/:path`,
      text: "Edit this page on GitHub",
    },
    search: { provider: "local" },
    outline: { level: [2, 3] },
    footer: {
      message:
        'Promin — durable agents and workflows, built on Perfect. MIT licensed. <a href="/promin/llms.txt">llms.txt</a>',
    },
  },
});
