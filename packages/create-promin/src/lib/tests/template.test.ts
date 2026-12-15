import { describe, expect, it } from "bun:test";
import { readFileSync } from "node:fs";
import path from "node:path";
import ts from "typescript";
import { THIRD_PARTY_VERSIONS, toPackageName, ScaffoldError } from "../scaffold.ts";
import {
  outputPath,
  packageVersion,
  renderTemplate,
  substitute,
  type TemplateVariables,
} from "../template.ts";

const WORKSPACE_ROOT = path.resolve(import.meta.dir, "../../../../..");

const variables: TemplateVariables = {
  projectName: "My App",
  packageName: "my-app",
  prominVersion: "9.8.7",
  ...THIRD_PARTY_VERSIONS,
};

describe("renderTemplate", () => {
  it("renders every file of the default template with no placeholder left", async () => {
    const files = await renderTemplate({ variables });
    expect(files.map((f) => f.path).sort()).toEqual([
      ".dockerignore",
      ".env.example",
      ".gitignore",
      "Dockerfile",
      "README.md",
      "compose.yaml",
      "package.json",
      "promin.config.ts",
      "src/agents/assistant.ts",
      "src/evals/assistant.ts",
      "src/lib/weather.ts",
      "src/llms/scripted-weather.ts",
      "src/tools/lookup-weather.ts",
      "src/workflows/welcome.ts",
      "tsconfig.json",
    ]);
    for (const file of files)
      expect([file.path, file.content.includes("{{")]).toEqual([file.path, false]);
  });

  it("pins the promin packages to the release version and runs the CLI from scripts", async () => {
    const files = await renderTemplate({ variables });
    const manifest = JSON.parse(files.find((f) => f.path === "package.json")!.content) as {
      name: string;
      scripts: Record<string, string>;
      dependencies: Record<string, string>;
      devDependencies: Record<string, string>;
    };
    expect(manifest.name).toBe("my-app");
    expect(manifest.scripts).toMatchObject({ dev: "promin dev", start: "promin start" });
    expect(manifest.dependencies).toEqual({
      "@promin/agent": "^9.8.7",
      "@promin/cli": "^9.8.7",
      "@promin/workflow": "^9.8.7",
      zod: THIRD_PARTY_VERSIONS.zodVersion,
    });
    const config = files.find((f) => f.path === "promin.config.ts")!.content;
    expect(config).toContain('name: "My App"');
    const compose = files.find((f) => f.path === "compose.yaml")!.content;
    expect(compose).toContain("DATABASE_URL: postgres://");
    const dockerfile = files.find((f) => f.path === "Dockerfile")!.content;
    expect(dockerfile).toContain('"start"]');
    JSON.parse(files.find((f) => f.path === "tsconfig.json")!.content);
  });

  it("keeps multiline display names inside a single heading or comment", async () => {
    const projectName = "Kyiv\r\nSecond line";
    const files = await renderTemplate({ variables: { ...variables, projectName } });
    for (const path of ["Dockerfile", "compose.yaml", "README.md"]) {
      expect(files.find((file) => file.path === path)!.content).toContain("Kyiv Second line");
    }
    expect(files.find((file) => file.path === "promin.config.ts")!.content).toContain(
      JSON.stringify(projectName),
    );
  });

  it("escapes quoted and backslashed display names in the generated TypeScript config", async () => {
    const projectName = 'My "Demo" \\ App';
    const files = await renderTemplate({ variables: { ...variables, projectName } });
    const config = files.find((f) => f.path === "promin.config.ts")!.content;
    const transpiled = ts.transpileModule(config, {
      compilerOptions: { target: ts.ScriptTarget.ESNext },
      reportDiagnostics: true,
    });

    expect(
      transpiled.diagnostics?.filter(
        (diagnostic) => diagnostic.category === ts.DiagnosticCategory.Error,
      ),
    ).toEqual([]);
    expect(config).toContain(`name: ${JSON.stringify(projectName)},`);
  });
});

describe("template helpers", () => {
  it("maps template paths to output paths", () => {
    expect(outputPath("gitignore.tmpl")).toBe(".gitignore");
    expect(outputPath("env.example.tmpl")).toBe(".env.example");
    expect(outputPath("src/agents/assistant.ts.tmpl")).toBe("src/agents/assistant.ts");
  });

  it("refuses an unknown placeholder", () => {
    expect(substitute({ source: "{{ packageName }}", variables })).toBe("my-app");
    expect(() => substitute({ source: "{{nope}}", variables, file: "x.tmpl" })).toThrow(
      "unknown template placeholder {{nope}} in x.tmpl",
    );
  });

  it("derives package names", () => {
    expect(toPackageName("My App")).toBe("my-app");
    expect(toPackageName("  weird__Name!! ")).toBe("weird__name");
    expect(toPackageName("@scope/app")).toBe("@scope/app");
    expect(() => toPackageName("!!!")).toThrow(ScaffoldError);
  });

  it("uses the workspace's release version and third-party versions", () => {
    const root = JSON.parse(readFileSync(path.join(WORKSPACE_ROOT, "package.json"), "utf8")) as {
      devDependencies: Record<string, string>;
      workspaces: { catalog: Record<string, string> };
    };
    expect<string | undefined>(THIRD_PARTY_VERSIONS.zodVersion).toBe(
      root.workspaces.catalog["zod"],
    );
    expect<string | undefined>(THIRD_PARTY_VERSIONS.typesBunVersion).toBe(
      root.workspaces.catalog["@types/bun"],
    );
    expect<string | undefined>(THIRD_PARTY_VERSIONS.typescriptVersion).toBe(
      root.devDependencies["typescript"],
    );
    const cli = JSON.parse(
      readFileSync(path.join(WORKSPACE_ROOT, "packages/cli/package.json"), "utf8"),
    ) as { version: string };
    expect(packageVersion()).toBe(cli.version);
  });
});
