# @promin/zorya-client

Typed HTTP client for the Zorya workflow and agent server. Install with
`bun add @promin/zorya-client`.

`ZoryaClient` exposes workflow triggering, remote storage and worker
registration. `ZoryaWorker` drives queued workflow starts, and `ZoryaRunner`
adapts remote workflow execution. The package also exports the worker control
socket and the `runAgentTask` helper for running an agent task through Zorya.

## Running a workflow

Use `run` to await the output, `runSafe` to handle a returned error, or
`start` to get a handle while execution continues. All three accept the same
options for a new run. For example, to start a workflow and read its result
later in the same process, pass your workflow definition and input to the
runner.

```ts
import { ZoryaRunner } from "@promin/zorya-client";

const runner = new ZoryaRunner({ client });
const handle = await runner.start(
  verifyOrder,
  { orderId: 42 },
  {
    namespace: "store",
    metadata: { source: "checkout" },
  },
);
const result = await handle.result();
```

The runner executes the workflow in your process and saves its state to
Zorya. It first records the run on the server, which needs a worker key and a
server configured with `QueuedWorkflows` and `remoteWorkers`; no worker has to
advertise the workflow. Use a worker if execution must continue after this process exits.

## Worker agent streams

`runAgentTask` publishes the agent's structured session events to the worker
control socket and durably batches them in the run's workflow storage. Read
them from `GET /api/runs/:id/agent-stream`. Every event has
`id: <workflowId>:<chunkIndex>:<eventIndex>`. `Last-Event-ID` resumes after
that event; `?from=<chunkIndex>:<eventIndex>` starts at the named event.
Because the log is shared, the request can
land on a different Zorya replica than the worker socket. Disconnecting only
detaches the viewer and never cancels the run.

Each model-call attempt begins with `stream.reset`. Clear token text collected
since the previous reset before applying later `token.delta` events; this keeps
a recovered call coherent when a worker died after publishing only a partial
answer. `reconstructDurableAgentText(events)` applies that rule for custom
consumers.

Persistence flushes every 100 ms or 4 KiB under the run lock's fence. An event
larger than 64 KiB becomes a content-free `stream.event_truncated` record. The
events' serialized JSON is capped at 4 MiB per run (excluding small batch and
storage framing overhead), and slow storage is bounded with a coalesced
`stream.truncated` backpressure record. The log is removed with the workflow by
the ordinary run-retention policy. `WORKER_AGENT_EVENTS_STREAM` and
`WorkerAgentEventBatch` expose the wire/storage contract for custom consumers.

See the [Zorya guide](https://spilne.github.io/promin/docs/agent/zorya/)
for server setup, authentication and API behavior.

## Chat client

`ZoryaChatClient` (from `@promin/zorya-client/chat`) talks to one agent's
thread routes. The `./chat` entry is browser-safe: it uses only `fetch`,
`ReadableStream` and `TextDecoder` and loads no Node or Bun module, so the
same code runs in a browser, Node and Bun. It is also exported from the
package root.

```ts
import { ZoryaChatClient, ZoryaApprovalPendingError } from "@promin/zorya-client/chat";

const chat = new ZoryaChatClient({
  url: "https://zorya.example.com",
  agentId: "support",
  // The scope every thread route checks: a namespace, and a resource or an owner.
  namespaceId: "acme",
  resourceId: "alice",
  headers: async () => ({ authorization: `Bearer ${await getToken()}` }),
});

const thread = await chat.createThread({ title: "Billing" });

for await (const event of chat.streamMessage({
  threadId: thread.threadId,
  content: "Where is o-123?",
})) {
  if (event.type === "text-delta") render(event.delta);
  if (event.type === "tool-call") showTool(event.toolName, event.input);
  if (event.type === "tool-result") showResult(event.toolCallId, event.content);
  if (event.type === "suspended") askToApprove(event.approvals);
  if (event.type === "done") showUsage(event.usage);
}
```

- **Threads.** `createThread`, `listThreads` (cursor paged), `getThread`
  (title, metadata and the approvals its turns wait for), `renameThread`.
- **Messages.** `listMessages({ threadId, fromSeq, limit })` reads a page
  oldest first. Messages are numbered from 1 per thread. A page defaults
  to 500 messages and holds at most 1,000. Use `pageMessages({ threadId })`
  to iterate through the complete history.
- **Sending.** `content` is a string or the text, image and file parts of
  `MessageContent` (`@promin/agent/browser`, re-exported from `./chat`).
  `sendMessage` waits for the turn (its answer, or the approvals it stopped
  on); `streamMessage` streams it. Both take an optional `clientContext`
  (what your UI is showing, as JSON) that the agent's host resolves into
  context for the turn. A `tool-result` event carries `affects` (resources
  the call changed: refetch them) and `effects` (what the UI should do now,
  such as a navigation) when the tool declares them.
- **Streamed events.** `turn-start`, `text-delta`, `reset` (drop the deltas
  from `fromSeq` on: a recovered model call restarts), `tool-call`,
  `tool-result`, `approval-required`, `retriever-failed`, `usage`, then one
  of `done`, `suspended` or `error`. Each carries the server's event id
  (`<turnId>:<seq>`).
- **Reconnect.** A stream that drops reattaches after the last event it
  received (`GET .../stream` with `Last-Event-ID`), with exponential backoff
  (`reconnect: { maxAttempts, initialDelayMs, maxDelayMs }`); a send that
  delivered nothing is sent again with the same turn key, so the turn runs
  once. When the attempts run out the stream ends with
  `{ type: "error", error: "connection_lost" }`. `resumeTurn({ threadId,
lastEventId })` reattaches later, for example after a page reload.
- **Attachments.** On a server with a blob store, `uploadBlob({ data,
mediaType })` (`data`: `Blob`, `Uint8Array` or `ArrayBuffer`) stores the
  bytes in the client's namespace (`POST /api/blobs`) and returns their
  `BlobInfo` (`{ ref, mediaType, size, createdAt }`); send it as a part with
  `imagePart({ blob: info })` or `filePart({ blob: info, filename })`.
  `fetchBlob({ ref })` reads a blob back with the client's headers as a
  `Blob` (use `URL.createObjectURL` to show an image); `blobUrl(ref)` is its
  address, for an `<img src>` when the browser authenticates by cookie.
  Large inline images and files are moved into the store by the server
  anyway, so uploading first only keeps them out of the turn's request.
- **Approvals and cancellation.** Use `listApprovals` to find pending calls.
  To submit a decision immediately, use `await chat.approve(decision)`.
  To follow the resumed turn, iterate `chat.decideApproval(decision)` instead.
  The stream sends the decision when iteration starts. Closing the stream
  detaches the reader. Call `cancelTurn` to stop the turn.
- **Errors.** A refusal throws `ZoryaChatError` with the HTTP `status`, the
  server's `code` and `requestId`; `ZoryaApprovalPendingError` (409, with
  the pending `approvals`), `ZoryaTurnInProgressError` and
  `ZoryaBudgetExceededError` (429) are its typed subclasses.
- **Time.** Backoff waits go through `clock` (`{ setTimeout }`; a
  `WallClock` from `@promin/workflow` fits), so tests drive them with a
  `FakeWallClock`.

### AI SDK chat UIs

The agent's `POST /api/agents/:id/chat` endpoint answers in the AI SDK UI
message stream protocol, so `useChat` (and the framework-agnostic `Chat`)
can talk to it directly; see "Chat UIs" in the Zorya guide. The chat client
gives the transport its URL and scope fields, and decides approvals:

```ts
import { DefaultChatTransport, type UIMessage } from "ai";
import { useChat } from "@ai-sdk/react";
import {
  APPROVAL_REQUIRED_DATA,
  type ChatApprovalRequiredData,
  type ChatStreamMetadata,
} from "@promin/zorya-client/chat";

type ZoryaUIMessage = UIMessage<
  ChatStreamMetadata,
  { [APPROVAL_REQUIRED_DATA]: ChatApprovalRequiredData }
>;

const { messages, sendMessage } = useChat<ZoryaUIMessage>({
  id: threadId, // the chat id is the Zorya thread id
  transport: new DefaultChatTransport({
    api: chat.chatUrl,
    body: chat.chatBody,
    // Zorya keeps the history: send only the new message.
    prepareSendMessagesRequest: ({ id, messages, body, trigger, messageId }) => ({
      body: { ...body, id, trigger, messageId, message: messages.at(-1) },
    }),
  }),
});

// A turn that waits for an approval ends with a `data-approval-required`
// part. Decide it, then continue: the resumed turn streams into the same
// assistant message.
await chat.approve({ threadId, toolCallId, approved: true });
await sendMessage();
```

Runnable examples: `packages/zorya/examples/chat/typed-client.ts` (Node)
and `packages/zorya/examples/chat/ai-sdk-chat.ts` (the AI SDK's chat without
a UI framework), both against `chat-demo-server.ts`.
