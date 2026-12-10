// ---------------------------------------------------------------------------
// ContainerStep — register a container-backed step in a StepRegistry
//
// Bridges ContainerRuntime to the distributed worker step system.
// Input is serialized via JSON, sent to the container, output parsed back.
// ---------------------------------------------------------------------------

import { tryPromise } from "@spilne/perfect-core";
import type { StepHandler } from "@promin/workflow/distributed";
import type { ContainerRuntime, ContainerSpec } from "./container-runtime.ts";

export interface ContainerStepConfig {
  /** Container spec — image, command, env, limits. */
  spec: ContainerSpec;
  /** Container runtime to use (Local, Docker, K8s). */
  runtime: ContainerRuntime;
}

/**
 * Create a step handler that executes inside a container.
 *
 * The handler serializes the step context (`input`, `prev`, `deps`,
 * `workflowId`, `stepName`, `attempt`) to JSON, passes it to the container,
 * and parses the output. Retry, timeout and `onFailure` come from the step's
 * definition, as for any queued step.
 *
 * @example
 * ```ts
 * const registry = new MapStepRegistry();
 *
 * registry.register({
 *   stepName: "train-model",
 *   handler: containerStep({
 *     spec: {
 *       image: "my-ml-image:latest",
 *       command: ["python", "train.py"],
 *       memoryLimit: "4g",
 *       gpu: true,
 *     },
 *     runtime: new DockerRuntime(),
 *   }),
 * });
 * ```
 */
export function containerStep(config: ContainerStepConfig): StepHandler {
  const { spec, runtime } = config;

  const handler: StepHandler = (ctx) => {
    const inputJson = JSON.stringify({
      input: ctx.input,
      prev: ctx.prev,
      deps: ctx.deps,
      workflowId: ctx.workflowId,
      stepName: ctx.stepName,
      attempt: ctx.attempt,
    });

    return tryPromise(
      async () => {
        const result = await runtime.run({
          spec,
          input: inputJson,
          stepName: ctx.stepName,
          workflowId: ctx.workflowId,
          signal: ctx.signal,
        });

        if (result.exitCode !== 0) {
          throw new Error(
            `Container step "${ctx.stepName}" failed (exit ${result.exitCode}): ${result.stderr || result.stdout}`,
          );
        }

        // Try to parse output JSON, fall back to stdout
        if (result.output !== undefined) return result.output;

        try {
          return JSON.parse(result.stdout);
        } catch {
          return result.stdout.trim();
        }
      },
      (e) => e,
    ).orDie();
  };

  return handler;
}
