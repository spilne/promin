import {
  SandboxRunner,
  type SandboxCoordinator,
  type SandboxRunnerConfig,
} from "@promin/container";

export interface ProductionSandboxRunnerConfig extends Omit<SandboxRunnerConfig, "coordinator"> {
  coordinator: SandboxCoordinator;
}

/** Construct the production runner without permitting a process-local coordinator fallback. */
export function createProductionSandboxRunner(
  config: ProductionSandboxRunnerConfig,
): SandboxRunner {
  if (!config.coordinator) throw new Error("Production sandbox runner requires a coordinator");
  return new SandboxRunner(config);
}
