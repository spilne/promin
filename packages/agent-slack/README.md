# @promin/agent-slack

Puts a promin agent in Slack, on Slack's agent sessions.

- **Shows that it works.** The thread says "Working..." with a Stop button from the first second, and every tool call appears in one plan that is edited in place. It is not a stream, because Slack ends streams after ten minutes.
- **No public address needed.** `SlackSocket` opens the connection itself (Socket Mode). `readSlackRequest` verifies and reads requests if you prefer HTTP.
- **Nothing is lost.** Slack gets its receipt only after your handler stored the event. Every event has an `eventId` that stays the same when Slack sends it again.
- **Speaks when spoken to.** Only mentions, direct messages, the Stop button and clicked buttons reach your code.

```typescript
import {
  SlackClient,
  SlackSocket,
  SlackTurnProgress,
  postSlackMarkdown,
} from "@promin/agent-slack";

const client = new SlackClient({ token: process.env.SLACK_BOT_TOKEN! });

const socket = new SlackSocket({
  client: new SlackClient({ token: process.env.SLACK_APP_TOKEN! }),
  // Store the event here and let a worker run the turn.
  onInbound: (inbound) => queue.add(inbound),
});
await socket.start();

// In the worker:
const progress = new SlackTurnProgress({ client, thread: inbound.thread });
await progress.start();
const run = agent.stream(inbound.text);
for await (const event of run.fullStream) progress.handle(event);
await postSlackMarkdown({ client, thread: inbound.thread, markdown: await run.text });
await progress.finish("done");
```

With `AgentHost` you need none of the worker code: `SlackAgentChannel` is its channel. It also keeps the files people share, gives the agent a `post_file` tool, and turns approvals into buttons. `slackInboxWriter(inbox)` is the `onInbound` for it. See `examples/slack-agent`.

By default the plan shows tool names only. `describe` can show more, but everybody in the channel sees it, so keep secrets and private data out.

## Slack app settings

Enable the agent feature (`agent_view`) and Socket Mode.

| Setting         | Value                                                                                                                                 |
| --------------- | ------------------------------------------------------------------------------------------------------------------------------------- |
| Bot scopes      | `assistant:write`, `chat:write`, `app_mentions:read`, `im:history`, `channels:history`, `groups:history`, `files:read`, `files:write` |
| Bot events      | `app_mention`, `message.im`, `agent_session_stopped` (without it Slack shows no Stop button)                                          |
| App-level token | `connections:write`                                                                                                                   |
