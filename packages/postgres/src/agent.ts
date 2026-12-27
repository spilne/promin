// Agent stores entrypoint: import from "@promin/postgres/agent".
// Needs the optional peer `@promin/agent`; the package root never loads it.

export {
  PostgresVersionedRegistry,
  type PostgresVersionedRegistryConfig,
} from "./lib/agent/versioned-registry.ts";
export {
  PostgresAgentRegistry,
  PostgresDagRegistry,
  PostgresFragmentRegistry,
  PostgresMcpEndpointRegistry,
  PostgresRoleRegistry,
  PostgresSkillRegistry,
  type PostgresRegistryConfig,
} from "./lib/agent/registries.ts";
export {
  PostgresRemoteDeploymentRegistry,
  type PostgresRemoteDeploymentRegistryConfig,
} from "./lib/agent/remote-deployment-registry.ts";
export {
  PostgresKnowledgeBaseStore,
  type PostgresKnowledgeBaseStoreConfig,
} from "./lib/agent/knowledge-base-store.ts";
export { PostgresMemoryStore, type PostgresMemoryStoreConfig } from "./lib/agent/memory-store.ts";
export { PostgresLeaseStore, type PostgresLeaseStoreConfig } from "./lib/agent/lease-store.ts";
export {
  PostgresCapacityStore,
  type PostgresCapacityStoreConfig,
} from "./lib/agent/capacity-store.ts";
export { PostgresUsageLedger, type PostgresUsageLedgerConfig } from "./lib/agent/usage-ledger.ts";
export {
  PostgresPendingApprovalStore,
  type PostgresPendingApprovalStoreConfig,
} from "./lib/agent/pending-approval-store.ts";
export {
  PostgresSecretsStorage,
  type PostgresSecretsStorageConfig,
} from "./lib/agent/secrets-storage.ts";
export {
  PostgresToolAuditLogger,
  type PostgresToolAuditLoggerConfig,
  type ToolAuditLogQuery,
} from "./lib/agent/tool-audit-logger.ts";
export {
  PostgresToolHistoryStore,
  type PostgresToolHistoryStoreConfig,
} from "./lib/agent/tool-history-store.ts";
export {
  PostgresAgentInstanceRegistry,
  type PostgresAgentInstanceRegistryConfig,
} from "./lib/agent/agent-instance-registry.ts";
export {
  PgVectorRetriever,
  type PgVectorEnsureSchemaOptions,
  type PgVectorRetrieverConfig,
} from "./lib/agent/pgvector-retriever.ts";
export {
  PostgresWorkspaceStore,
  type PostgresWorkspaceStoreConfig,
} from "./lib/agent/workspace-store.ts";
export {
  PostgresAgentFileStore,
  type PostgresAgentFileStoreConfig,
} from "./lib/agent/file-store.ts";
export { PostgresAgentJobStore, type PostgresAgentJobStoreConfig } from "./lib/agent/job-store.ts";
export { PostgresAgentInbox, type PostgresAgentInboxConfig } from "./lib/agent/inbox.ts";
export { PostgresLessonStore, type PostgresLessonStoreConfig } from "./lib/agent/lesson-store.ts";
