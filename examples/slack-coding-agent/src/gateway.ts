import { SlackClient, SlackSocket } from "@promin/agent-slack";
import { readSettings, secretReader } from "./config.ts";
import { log } from "./log.ts";
import { connect, Inbox } from "./state.ts";

/** Receives events from Slack and stores them. Run two or more: Slack sends each event to one. */
export async function runGateway(): Promise<void> {
  const settings = readSettings();
  const secret = secretReader(settings);
  const { sql } = await connect(await secret("DATABASE_URL"));
  const inbox = new Inbox(sql);
  const socket = new SlackSocket({
    client: new SlackClient({
      baseUrl: settings.SLACK_API_URL,
      token: () => secret("SLACK_APP_TOKEN"),
    }),
    onInbound: (inbound) => inbox.add(inbound),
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
