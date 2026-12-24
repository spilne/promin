import type { AgentAbility } from "../ability/ability.ts";
import type { SecretsStorage } from "../secrets/types.ts";
import type { AgentTool } from "../tool.ts";
import type { McpClientPool } from "./mcp-client-pool.ts";
import { createMcpTools } from "./mcp-tools.ts";
import type { McpServerConfig } from "./types.ts";

export interface McpAbilityConfig {
  readonly servers: ReadonlyArray<McpServerConfig>;
  readonly pool: McpClientPool;
  /** Resolves each server's `credentialRef`. */
  readonly secrets?: SecretsStorage;
  /** Namespace the credentials are looked up in, before the global ones. */
  readonly namespaceId?: string;
  /** Leave out a server that does not answer, instead of failing. */
  readonly onUnavailable?: (params: { readonly server: string; readonly error: unknown }) => void;
}

/**
 * The tools of MCP servers, listed once: call it again to see new ones. All
 * threads share one connection and one credential per server.
 */
export async function createMcpAbility(config: McpAbilityConfig): Promise<AgentAbility> {
  const { servers, pool, secrets, namespaceId, onUnavailable } = config;
  const loaded = await Promise.all(
    servers.map(async (server) => {
      try {
        const { credentialRef: key } = server;
        const scope = { ...(namespaceId !== undefined && { namespaceId }) };
        const credential = key ? await secrets?.resolve({ ...scope, key }) : undefined;
        if (key && !credential) throw new Error(`There is no secret ${key}.`);
        const handle = pool.server({
          server,
          ...scope,
          ...(credential && { credential: credential.value }),
        });
        return { server, tools: Object.values((await createMcpTools({ handle })).tools) };
      } catch (error) {
        const failure = new Error(`MCP server ${server.name} is unavailable`, { cause: error });
        if (!onUnavailable) throw failure;
        onUnavailable({ server: server.name, error });
        return undefined;
      }
    }),
  );
  const found = loaded.filter((entry) => entry !== undefined);
  const lines = found.map(
    ({ server: { name, description } }) => `- ${name}__*${description ? `: ${description}` : ""}`,
  );
  return {
    name: "Connected services",
    ...(lines.length > 0 && {
      instructions: ["Tools of other systems, by the start of their names:", ...lines].join("\n"),
    }),
    tools: found.flatMap(({ tools }) => tools as ReadonlyArray<AgentTool<any, any>>),
  };
}
