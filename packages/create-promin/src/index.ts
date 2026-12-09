// ---------------------------------------------------------------------------
// create-promin — scaffold a promin project from a template. The binary
// wraps `runCreatePromin`; `scaffoldProject` is the programmatic entry.
// ---------------------------------------------------------------------------

export {
  ScaffoldError,
  THIRD_PARTY_VERSIONS,
  scaffoldProject,
  toPackageName,
  type ScaffoldResult,
} from "./lib/scaffold.ts";
export {
  outputPath,
  packageVersion,
  renderTemplate,
  substitute,
  templateDir,
  type TemplateFile,
  type TemplateVariables,
} from "./lib/template.ts";
export {
  CREATE_USAGE,
  detectPackageManager,
  runCreatePromin,
  type PackageManager,
  type Prompter,
} from "./lib/create-cli.ts";
