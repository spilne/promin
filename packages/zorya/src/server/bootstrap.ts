import {
  NamespaceExistsError,
  isValidNamespaceId,
  type CreateNamespaceInput,
  type NamespaceRegistry,
} from "@promin/workflow";
import { normalizeNamespaceCreate } from "@promin/workflow/storage-kit";

export interface ZoryaBootstrapTenant {
  readonly id: string;
  readonly displayName?: string;
  readonly namespaces?: readonly CreateNamespaceInput[];
}

export interface ZoryaBootstrapConfig {
  readonly namespaces?: readonly CreateNamespaceInput[];
  readonly tenants?: readonly ZoryaBootstrapTenant[];
}

/** Provision a deployment or workspace using the same create-only rules as startup. */
export async function provisionZoryaBootstrap(
  registry: NamespaceRegistry,
  config: ZoryaBootstrapConfig,
): Promise<void> {
  await provisionBootstrapRecords(registry, bootstrapRecords(config));
}

/** Validate the whole manifest before writing any records. */
export function bootstrapRecords(config: ZoryaBootstrapConfig): readonly CreateNamespaceInput[] {
  const records = (config.namespaces ?? []).map((namespace) => {
    if (typeof namespace.id === "string" && namespace.id.startsWith("tenant:")) {
      throw new Error(`Bootstrap namespace "${namespace.id}" uses the reserved tenant: prefix`);
    }
    return namespace;
  });
  for (const tenant of config.tenants ?? []) {
    validateIdPart(tenant.id);
    const rootId = `tenant:${tenant.id}`;
    records.push({
      id: rootId,
      displayName: tenant.displayName ?? tenant.id,
      metadata: { tenantId: tenant.id },
    });
    for (const namespace of tenant.namespaces ?? []) {
      validateIdPart(namespace.id);
      records.push({
        ...namespace,
        id: `${rootId}:${namespace.id}`,
        displayName: namespace.displayName ?? namespace.id,
        metadata: { ...namespace.metadata, tenantId: tenant.id },
      });
    }
  }

  const ids = new Set<string>();
  return records.map((record) => {
    if (ids.has(record.id)) throw new Error(`Duplicate bootstrap namespace "${record.id}"`);
    ids.add(record.id);
    return normalizeNamespaceCreate(record);
  });
}

export async function provisionBootstrapRecords(
  registry: NamespaceRegistry,
  records: readonly CreateNamespaceInput[],
): Promise<void> {
  for (const record of records) {
    try {
      await registry.create(record);
    } catch (error) {
      if (!(error instanceof NamespaceExistsError)) throw error;
    }
  }
}

function validateIdPart(id: string): void {
  if (typeof id !== "string" || !isValidNamespaceId(id) || id.includes(":")) {
    throw new Error(`Invalid bootstrap tenant or namespace ID "${id}"`);
  }
}
