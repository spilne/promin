// Eval stores entrypoint: import from "@promin/sqlite/evals".
// Needs the optional peers `@promin/evals` and `@promin/agent`; the package
// root never loads them.

export { SqliteEvalRunStore, type SqliteEvalRunStoreConfig } from "./lib/evals/eval-run-store.ts";
export {
  SqliteEvalDatasetStore,
  type SqliteEvalDatasetStoreConfig,
} from "./lib/evals/eval-dataset-store.ts";
export { SqliteEvalGateRegistry, SqliteEvalSuiteRegistry } from "./lib/evals/eval-registries.ts";
export {
  SqliteLiveScoreStore,
  type SqliteLiveScoreStoreConfig,
} from "./lib/evals/live-score-store.ts";
