// ---------------------------------------------------------------------------
// `@promin/zorya-client/chat` — the typed thread / chat client, safe to bundle
// for the browser: nothing reachable from here loads a Node or Bun built-in
// (`src/lib/chat/tests/chat-entry.test.ts` enforces that).
// ---------------------------------------------------------------------------

export * from "./lib/chat/index.ts";
export type { BlobMediaSource, ContentPart, MessageContent, Message } from "@promin/agent/browser";
export type { BlobInfo } from "@promin/workflow";
