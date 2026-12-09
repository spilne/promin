// ---------------------------------------------------------------------------
// @promin/cli/host — the project host behind `promin dev` and `promin start`,
// for embedding it in your own script or test. Needs Bun.
// ---------------------------------------------------------------------------

export {
  CONFIG_FILE_NAMES,
  ProminConfigError,
  findConfigFile,
  loadProminConfig,
  resolveProminConfig,
  type ProminConfigOverrides,
  type ResolvedProminConfig,
} from "./lib/config/load-config.ts";
export {
  DEV_SECRETS_PASSPHRASE,
  HostConfigError,
  resolveDashboardDir,
  startProjectHost,
  type HostLogger,
  type HostMode,
  type ProjectHost,
  type ProjectSummary,
} from "./lib/host/project-host.ts";
export {
  buildModelCatalogItems,
  unconfiguredModelLlm,
  type Env,
} from "./lib/host/model-catalog.ts";
export {
  isEvalSuiteSeed,
  scanEvalSuites,
  type EvalSuiteScanResult,
} from "./lib/host/eval-suite-scanner.ts";
export {
  isWatchedPath,
  startDevSupervisor,
  type DevSupervisor,
  type DevSupervisorConfig,
  type DevSupervisorLogger,
  type HostProcess,
  type ProjectWatcher,
  type SpawnHost,
} from "./lib/dev/dev-supervisor.ts";
export { runCli } from "./lib/cli/run-cli.ts";
