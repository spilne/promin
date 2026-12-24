import { SlackClient, SlackSocket, slackInboxWriter } from "@promin/agent-slack";
import { PostgresAgentInbox } from "@promin/postgres/agent";
import { openSecrets, readConfig, readSettings } from "./config.ts";
import { connect } from "./database.ts";
import { log } from "./log.ts";

/** Receives events from Slack and stores them. Run two or more: Slack sends each event to one. */
export async function runGateway(): Promise<void> {
  const settings = readSettings();
  const secrets = openSecrets(settings);
  const { name } = await readConfig(settings);
  const { sql, db } = await connect(await secrets.read("DATABASE_URL"));
  const socket = new SlackSocket({
    client: new SlackClient({
      baseUrl: settings.SLACK_API_URL,
      token: () => secrets.read("SLACK_APP_TOKEN"),
    }),
    onInbound: slackInboxWriter(new PostgresAgentInbox({ db, namespaceId: name })),
    onError: (error) => log("slack-socket", { error: String(error) }),
  });
  await socket.start();
  Bun.serve({
    port: 8080,
    fetch: () => new Response(null, { status: socket.connected ? 200 : 503 }),
  });
  log("gateway-started");
  process.once("SIGTERM", async () => {
    await socket.stop();
    await sql.end();
    process.exit(0);
  });
}
