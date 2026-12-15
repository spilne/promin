import { access, cp, mkdir, mkdtemp, readdir, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { packPackages, type PackedPackage } from "./pack-packages.ts";
import { ROOT, run } from "./workspace.ts";

/** Packages and subpaths that need Bun built-ins; everything else must also load under Node. */
const BUN_ONLY = new Set(["@promin/zorya", "@promin/sqlite", "@promin/cli/host"]);

const nodeCompatible = (name: string): boolean => !BUN_ONLY.has(name);

/**
 * Install `entry` with only its hard `@promin/*` dependencies (copies, so
 * Node and Bun cannot reach the full packed set through symlink real paths)
 * and prove its root entrypoint loads while its optional `@promin/*` peers
 * are absent.
 */
async function checkWithoutOptionalPeers(params: {
  entry: PackedPackage;
  packages: Map<string, PackedPackage>;
}): Promise<string[]> {
  const { entry, packages } = params;
  const meta = entry.manifest.peerDependenciesMeta ?? {};
  const absent = Object.keys(entry.manifest.peerDependencies ?? {}).filter(
    (name) => packages.has(name) && meta[name]?.optional,
  );
  if (absent.length === 0) return [];
  const installed = new Set<string>();
  const visit = (name: string): void => {
    if (installed.has(name)) return;
    installed.add(name);
    for (const dependency of Object.keys(packages.get(name)!.manifest.dependencies ?? {})) {
      if (packages.has(dependency)) visit(dependency);
    }
  };
  visit(entry.manifest.name);
  const leaked = absent.filter((name) => installed.has(name));
  if (leaked.length > 0) {
    throw new Error(
      `${entry.manifest.name}: optional peers ${leaked.join(", ")} are also hard dependencies`,
    );
  }
  // Outside the packed directory: module resolution walks every ancestor
  // node_modules, and the packed one holds every @promin package.
  const directory = await mkdtemp(join(tmpdir(), "promin-optional-peers-"));
  try {
    const modules = join(directory, "node_modules");
    await mkdir(join(modules, "@promin"), { recursive: true });
    for (const name of await readdir(join(ROOT, "node_modules"))) {
      if (name === "@promin" || name === ".bin") continue;
      await symlink(join(ROOT, "node_modules", name), join(modules, name), "dir");
    }
    for (const name of installed) {
      await cp(packages.get(name)!.unpacked, join(modules, name), { recursive: true });
    }
    await writeFile(
      join(directory, "package.json"),
      JSON.stringify({ private: true, type: "module" }),
    );
    await writeFile(
      join(directory, "smoke.mjs"),
      [
        `await import(${JSON.stringify(entry.manifest.name)});`,
        `for (const peer of ${JSON.stringify(absent)}) {`,
        "  let present = true;",
        "  try { await import(peer); } catch { present = false; }",
        "  if (present) throw new Error(`${peer} must be absent for this check`);",
        "}",
      ].join("\n"),
    );
    await run(["bun", "smoke.mjs"], directory);
    if (nodeCompatible(entry.manifest.name)) await run(["node", "smoke.mjs"], directory);
    return absent;
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
}

const packed = await packPackages();
try {
  const modules = join(packed.directory, "node_modules");
  await mkdir(join(modules, "@promin"), { recursive: true });
  const packedNames = new Set(packed.packages.map((p) => p.manifest.name));
  for (const name of await readdir(join(ROOT, "node_modules"))) {
    // Workspace packages are linked to their packed copies below.
    if (name === "@promin" || name === ".bin" || packedNames.has(name)) continue;
    await symlink(join(ROOT, "node_modules", name), join(modules, name), "dir");
  }
  const imports: string[] = [];
  const nodeImports: string[] = [];
  for (const entry of packed.packages) {
    const { manifest, unpacked } = entry;
    await symlink(unpacked, join(modules, manifest.name), "dir");
    for (const target of [manifest.main, manifest.types]) {
      if (!target) throw new Error(`${manifest.name}: main/types missing`);
      await access(join(unpacked, target));
    }
    for (const target of Object.values(manifest.bin ?? {})) await access(join(unpacked, target));
    for (const [subpath, value] of Object.entries(manifest.exports ?? {})) {
      if (subpath === "./package.json") continue;
      const targets = typeof value === "string" ? { default: value } : value;
      for (const [condition, target] of Object.entries(targets)) {
        // The source condition is a development convenience. Consumers must
        // resolve only shipped JS/declarations, without @promin/source.
        if (condition === "@promin/source") continue;
        await access(join(unpacked, target));
      }
      const specifier = manifest.name + (subpath === "." ? "" : subpath.slice(1));
      imports.push(`await import(${JSON.stringify(specifier)});`);
      if (nodeCompatible(manifest.name) && nodeCompatible(specifier) && subpath !== "./testing") {
        nodeImports.push(`await import(${JSON.stringify(specifier)});`);
      }
    }
  }
  const postgres = packed.packages.find((p) => p.manifest.name === "@promin/postgres");
  if (postgres) {
    const journal = await Bun.file(join(postgres.unpacked, "drizzle/meta/_journal.json")).json();
    for (const entry of journal.entries)
      await access(join(postgres.unpacked, "drizzle", `${entry.tag}.sql`));
  }
  const zorya = packed.packages.find((p) => p.manifest.name === "@promin/zorya");
  if (zorya) {
    for (const file of ["index.html", "app.js", "app.css"]) {
      await access(join(zorya.unpacked, "dist/public", file));
    }
    // The host-local security command must load from the published artifact
    // and explain first-admin bootstrap without requiring runtime secrets.
    await run(
      ["bun", join(zorya.unpacked, "dist/security-break-glass-cli.js"), "--help"],
      packed.directory,
    );
  }
  const create = packed.packages.find((p) => p.manifest.name === "create-promin");
  if (create) {
    const projectName = 'Promin "Demo" \\ Kyiv';
    // `npm create promin` runs the scaffolder on Node, from the tarball alone.
    await run(
      [
        "node",
        join(create.unpacked, "dist/bin/create-promin.js"),
        "scaffolded",
        "--name",
        projectName,
        "--yes",
      ],
      packed.directory,
    );
    for (const file of [
      "package.json",
      "promin.config.ts",
      ".gitignore",
      "src/agents/assistant.ts",
      "src/workflows/welcome.ts",
    ])
      await access(join(packed.directory, "scaffolded", file));
    const smoke = join(packed.directory, "scaffolded", "scaffold-smoke.mjs");
    await cp(join(ROOT, "scripts/fixtures/scaffold-smoke.mjs"), smoke);
    const project = join(packed.directory, "scaffolded");
    await run(["bun", resolve(ROOT, "node_modules/typescript/bin/tsc"), "--noEmit"], project);
    await run(["bun", smoke, projectName], project);
  }
  const runtimeCheck = [
    'const { flow: localFlow, workflow, createWorkflowRunner, InMemoryWorkflowStorage } = await import("@promin/workflow");',
    'const { succeed } = await import("@spilne/perfect-core");',
    'const flow = workflow({ name: "packed-smoke" }).step("double", ({ input }) => succeed(input * 2)).build();',
    "const runner = createWorkflowRunner({ storage: new InMemoryWorkflowStorage() });",
    'const result = await runner.run({ workflow: flow, workflowId: "packed-1", input: 21 });',
    "if (result !== 42) throw new Error(`Packed workflow returned ${result}`);",
    'const { agent, tool, promin } = await import("@promin/agent");',
    'const { z } = await import("zod");',
    'const double = tool("double").description("Double a number").input(z.object({ n: z.number() })).configure({ idempotent: true }).execute(({ n }) => n * 2);',
    'const ping = tool("ping").description("Ping").execute(() => "pong");',
    'if (!double.idempotent || await ping.execute({}) !== "pong") throw new Error("Packed tool defaults failed");',
    'if (await localFlow("double").input(z.number()).step("double", ({input}) => input * 2).execute(21) !== 42) throw new Error("Packed flow failed");',
    'const bot = agent("helper").tools(double).model({ chat: async () => ({ content: "ok", finishReason: "stop" }) }).build();',
    'if (await (await bot.invoke("hello")).text !== "ok") throw new Error("Packed agent invocation failed");',
    'const app = promin().model({ chat: async () => ({content:"ok", finishReason:"stop"}) }).agents({helper:agent("helper")}).workflows({flow}).build();',
    'if (await app.agent("helper").stream("go").text !== "ok" || await app.workflow("flow").run({workflowId:"app",input:21}) !== 42) throw new Error("Packed application failed");',
    'const parsed = workflow("parsed").input(z.object({n:z.number()})).step("compute", ({input}) => double.execute(input));',
    'if (await parsed.execute({n:21}) !== 42) throw new Error("Packed typed workflow failed");',
  ];
  await writeFile(join(packed.directory, "smoke.mjs"), [...imports, ...runtimeCheck].join("\n"));
  await writeFile(
    join(packed.directory, "node-smoke.mjs"),
    [...nodeImports, ...runtimeCheck].join("\n"),
  );
  // NODE_OPTIONS must not inject the repo's source condition into a consumer.
  if ((process.env.NODE_OPTIONS ?? "").includes("@promin/source"))
    throw new Error("Remove @promin/source from NODE_OPTIONS for artifact smoke tests");
  await run(["bun", "smoke.mjs"], packed.directory);
  await run(["node", "node-smoke.mjs"], packed.directory);
  const byName = new Map(packed.packages.map((p) => [p.manifest.name, p]));
  let optionalPeerChecks = 0;
  for (const entry of packed.packages) {
    const absent = await checkWithoutOptionalPeers({ entry, packages: byName });
    if (absent.length > 0) {
      optionalPeerChecks += 1;
      console.log(`${entry.manifest.name} root loads without ${absent.join(", ")}`);
    }
  }
  // Workflow-only installs of the stores must not pull in the agent or eval stacks.
  for (const name of ["@promin/postgres", "@promin/sqlite"]) {
    const peers = byName.get(name)?.manifest.peerDependenciesMeta ?? {};
    if (!peers["@promin/agent"]?.optional || !peers["@promin/evals"]?.optional)
      throw new Error(`${name}: @promin/agent and @promin/evals must be optional peers`);
  }
  await writeFile(
    join(packed.directory, "consumer.ts"),
    [
      'import { workflow, flow as localFlow } from "@promin/workflow";',
      'import { agent, tool, promin, type LLMProvider } from "@promin/agent";',
      'import { z } from "zod";',
      // Intermediate builders must also be nameable when a library exports presets.
      'export const named = workflow("named");',
      'export const described = tool("double").description("Double a number");',
      "export const typed = described.input(z.object({n:z.number()}));",
      'export const ping = tool("ping").description("Ping").execute(async () => "pong");',
      "const pong: Promise<string> = ping.execute({});",
      'export const local = localFlow("local").input(z.number()).step("double", ({ input }) => input * 2);',
      "// @ts-expect-error local flows retain their input schema",
      'void local.execute("bad");',
      "export const double = typed.configure({ idempotent: true }).execute(({n}) => n * 2);",
      'export const parsed = named.input(z.object({n:z.number()})).step("compute", ({input}) => double.execute(input));',
      "declare const model: LLMProvider;",
      'export const preset = agent("helper").model(model).tools(double);',
      'const answer: Promise<string> = preset.build().invoke("hello").then(run => run.text);',
      "// @ts-expect-error the builder requires a provider",
      'agent("missing").build();',
      "// @ts-expect-error schema input must survive the package boundary",
      'void parsed.execute({n:"wrong"});',
      'import { createWorkflowRunner, InMemoryWorkflowStorage } from "@promin/workflow";',
      'import { succeed } from "@spilne/perfect-core";',
      'export const flow = workflow<number>({ name: "consumer" }).step("double", ({ input }) => succeed(input * 2)).build();',
      'export const app = promin().model(model).agents({helper:agent("helper")}).workflows({flow}).build();',
      'const appResult: Promise<number> = app.workflow("flow").run({workflowId:"example",input:21});',
      "// @ts-expect-error named lookup rejects unknown agents",
      'app.agent("missing");',
      "const runner = createWorkflowRunner({ storage: new InMemoryWorkflowStorage() });",
      'void runner.run({ workflow: flow, workflowId: "valid-run", input: 21 });',
      'void runner.runSafe({ workflow: flow, workflowId: "valid-safe", input: 21 });',
      'void runner.start({ workflow: flow, workflowId: "valid-start", input: 21 });',
      'import { ZoryaRunner, ZoryaClient } from "@promin/zorya-client";',
      'import { ZoryaChatClient } from "@promin/zorya-client/chat";',
      'const client = new ZoryaClient({ url: "https://example.invalid" });',
      "const remote = new ZoryaRunner({ client });",
      "const result: Promise<number> = remote.run(flow, 21);",
      "const safe: Promise<{data: number; error: null} | {data: null; error: unknown}> = remote.runSafe(flow, 21);",
      "declare const chat: ZoryaChatClient;",
      'const page = await chat.listMessages({threadId: "t", fromSeq: 1});',
      "const cursor: number | undefined = page.nextFromSeq;",
      "// @ts-expect-error direct workflow calls must preserve the workflow input type",
      'void runner.run({ workflow: flow, workflowId: "invalid-run", input: "wrong" });',
      "// @ts-expect-error runSafe must preserve the workflow input type",
      'void runner.runSafe({ workflow: flow, workflowId: "invalid-safe", input: "wrong" });',
      "// @ts-expect-error start must preserve the workflow input type",
      'void runner.start({ workflow: flow, workflowId: "invalid-start", input: "wrong" });',
    ].join("\n"),
  );
  await writeFile(
    join(packed.directory, "package.json"),
    JSON.stringify({ private: true, type: "module" }),
  );
  await writeFile(
    join(packed.directory, "tsconfig.json"),
    JSON.stringify({
      compilerOptions: {
        module: "nodenext",
        moduleResolution: "nodenext",
        target: "ES2023",
        strict: true,
        skipLibCheck: false,
        declaration: true,
        types: ["node"],
        outDir: "dist",
      },
      files: ["consumer.ts"],
    }),
  );
  await run(
    ["bun", resolve(ROOT, "node_modules/typescript/bin/tsc"), "-p", "tsconfig.json"],
    packed.directory,
  );
  console.log(
    `Verified ${packed.packages.length} packed packages, ${imports.length} Bun exports, ${nodeImports.length} Node exports and ${optionalPeerChecks} roots without optional peers`,
  );
} finally {
  await packed.close();
}
