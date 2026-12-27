import { SystemWallClock, type WallClock } from "@promin/workflow";
import type { AgentAbility } from "../ability/ability.ts";
import type { SecretsStorage } from "../secrets/types.ts";
import type { AgentTool } from "../tool.ts";
import type { McpClientPool } from "./mcp-client-pool.ts";
import { createMcpTools } from "./mcp-tools.ts";
import type { McpServerConfig } from "./types.ts";

const DEFAULT_RETRY_MS = 30_000;

export interface McpAbilityConfig {
  readonly servers: ReadonlyArray<McpServerConfig>;
  readonly pool: McpClientPool;
  /** Resolves each server's `credentialRef`. */
  readonly secrets?: SecretsStorage;
  /** Namespace the credentials are looked up in, before the global ones. */
  readonly namespaceId?: string;
  /**
   * Start without a server that does not answer, instead of failing. It is
   * asked again until it does, and its tools are there from then on. Called
   * once per server.
   */
  readonly onUnavailable?: (params: { readonly server: string; readonly error: unknown }) => void;
  /** Wait before a server that did not answer is asked again. Default 30 seconds. */
  readonly retryMs?: number;
  readonly clock?: WallClock;
}

/**
 * The tools of MCP servers, listed once per server: call it again to see new
 * ones. All threads share one connection and one credential per server.
 */
export async function createMcpAbility(config: McpAbilityConfig): Promise<AgentAbility> {
  const { servers, pool, secrets, namespaceId, onUnavailable } = config;
  const { retryMs = DEFAULT_RETRY_MS, clock = SystemWallClock } = config;
  const loaded = new Map<string, ReadonlyArray<AgentTool<any, any>>>();

  const load = async (server: McpServerConfig): Promise<void> => {
    const { credentialRef: key } = server;
    const scope = { ...(namespaceId !== undefined && { namespaceId }) };
    const credential = key ? await secrets?.resolve({ ...scope, key }) : undefined;
    if (key && !credential) throw new Error(`There is no secret ${key}.`);
    const handle = pool.server({
      server,
      ...scope,
      ...(credential && { credential: credential.value }),
    });
    loaded.set(server.name, Object.values((await createMcpTools({ handle })).tools));
  };
  const loadLater = (server: McpServerConfig): void => {
    const timer = clock.setTimeout(() => {
      load(server).catch(() => loadLater(server));
    }, retryMs);
    timer.unref?.();
  };

  await Promise.all(
    servers.map(async (server) => {
      try {
        await load(server);
      } catch (error) {
        const failure = new Error(`MCP server ${server.name} is unavailable`, { cause: error });
        if (!onUnavailable) throw failure;
        onUnavailable({ server: server.name, error });
        loadLater(server);
      }
    }),
  );
  const lines = servers.map(({ name, description }) => {
    const missing = loaded.has(name) ? "" : " (did not answer at the start; may come later)";
    return `- ${name}__*${description ? `: ${description}` : ""}${missing}`;
  });
  const tools = () => servers.flatMap(({ name }) => loaded.get(name) ?? []);
  return {
    name: "Connected services",
    ...(lines.length > 0 && {
      instructions: ["Tools of other systems, by the start of their names:", ...lines].join("\n"),
    }),
    ...(loaded.size === servers.length ? { tools: tools() } : { liveTools: tools }),
  };
}
