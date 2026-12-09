// ---------------------------------------------------------------------------
// @promin/cli — what a project's `promin.config.ts` imports. Loads on Node
// and Bun alike; the host itself (Bun only) is `@promin/cli/host`.
// ---------------------------------------------------------------------------

export {
  ProminConfigSchema,
  defineConfig,
  type ProminConfig,
  type ProminConfigInput,
  type ProminDirs,
  type ProminModel,
} from "./lib/config/config-schema.ts";
export type { EvalSuiteSeed } from "@promin/zorya";
