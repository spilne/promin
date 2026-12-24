/**
 * Stand-ins for Slack, Claude and a git server, for the smoke test only.
 * They keep what they are sent, so that the test can look at it.
 */
import type { ServerWebSocket } from "bun";

type Json = Record<string, unknown>;
interface ToolCall {
  readonly name: string;
  readonly input: Json;
}

const text = (value: string) => value;
const calls = (...list: ToolCall[]) => list;
const call = (name: string, input: Json): ToolCall => ({ name, input });

/** What the model does, step by step, when a message contains `[name]`. */
const SCRIPTS: Record<string, ReadonlyArray<string | ToolCall[]>> = {
  fix: [
    calls(
      call("read_file", { workspace: "api", path: "add.sh" }),
      call("read_file", { workspace: "client", path: "README.md" }),
    ),
    calls(
      call("edit_file", {
        workspace: "api",
        path: "add.sh",
        oldText: "$1 - $2",
        newText: "$1 + $2",
      }),
      call("write_file", { workspace: "client", path: "NOTES.md", content: "add.sh is fixed\n" }),
    ),
    // The test takes the worker away during the first, and the sandbox during the second.
    calls(call("shell", { workspace: "api", command: "sleep 12; sh test.sh" })),
    calls(call("shell", { workspace: "api", command: "sleep 8 && sh test.sh" })),
    calls(
      call("open_pull_request", { repo: "api", title: "Fix add", body: "It subtracted." }),
      call("open_pull_request", { repo: "client", title: "Add a note", body: "See api." }),
    ),
    text("Fixed: add.sh subtracted. The test passes."),
  ],
  again: [
    calls(call("shell", { workspace: "api", command: "sh test.sh" })),
    text("Still fixed in this sandbox."),
  ],
  stop: [
    calls(call("shell", { workspace: "api", command: "sleep 100" })),
    text("This must never be said."),
  ],
  remember: [
    calls(call("remember", { lesson: "Deployments of the api freeze on Fridays." })),
    text("I will remember that."),
  ],
  recall: [
    calls(call("search_knowledge", { query: "when are api deployments frozen" })),
    text("Looked it up."),
  ],
  protected: [
    calls(call("write_file", { workspace: "api", path: ".github/workflows/x.yml", content: "x" })),
    calls(call("open_pull_request", { repo: "api", title: "CI", body: "CI" })),
    text("Tried it."),
  ],
};

const messages: Json[] = [];
const requests: Json[] = [];
const statuses: Json[] = [];
const toolResults: Json[] = [];
const sockets = new Set<ServerWebSocket<undefined>>();
let clock = 1_800_000_000;
let nextId = 0;

const nextTs = () => `${++clock}.000100`;

function slack(method: string, body: Json): Json {
  switch (method) {
    case "apps.connections.open":
      return { ok: true, url: `ws://${process.env["FAKES_HOST"]}/socket` };
    case "chat.postMessage": {
      const message = { ...body, ts: nextTs(), bot_id: "B1", edits: 0 };
      messages.push(message);
      return { ok: true, ts: message.ts };
    }
    case "chat.update": {
      const message = messages.find((m) => m["ts"] === body["ts"]);
      if (!message) return { ok: false, error: "message_not_found" };
      Object.assign(message, body, { edits: Number(message["edits"]) + 1 });
      return { ok: true, ts: message["ts"] };
    }
    case "conversations.replies": {
      const thread = messages.filter((m) => [m["thread_ts"], m["ts"]].includes(body["ts"]));
      return { ok: true, messages: thread };
    }
    case "agents.sessions.setStatus":
      statuses.push(body);
      return { ok: true };
    default:
      return { ok: false, error: "unknown_method" };
  }
}

/** Slack sends an event again when it is unsure, so this always sends it twice. */
function deliver(payload: Json): void {
  const socket = [...sockets][nextId % sockets.size];
  for (let i = 0; i < 2; i++) {
    socket?.send(JSON.stringify({ type: "events_api", envelope_id: `E${++nextId}`, payload }));
  }
}

function say(params: { text: string; channel: string; threadTs?: string }): string {
  const ts = nextTs();
  const thread = params.threadTs ? { thread_ts: params.threadTs } : {};
  const event = { channel: params.channel, user: "U1", text: params.text, ts, ...thread };
  messages.push({ ...event });
  deliver({
    type: "event_callback",
    event_id: `Ev${ts}`,
    team_id: "T1",
    event: { type: "app_mention", ...event },
  });
  return params.threadTs ?? ts;
}

function claude(body: Json): Json {
  const history = body["messages"] as Array<{ role: string; content: string | Json[] }>;
  const blocks = (content: string | Json[]) =>
    typeof content === "string" ? [{ type: "text", text: content }] : content;
  let script = "";
  let start = 0;
  history.forEach((message, i) => {
    if (message.role !== "user") return;
    for (const block of blocks(message.content)) {
      if (block["type"] === "tool_result") {
        const known = toolResults.some((r) => r["tool_use_id"] === block["tool_use_id"]);
        if (!known) toolResults.push(block);
      }
      const name = /.*\[(\w+)\]/s.exec(String(block["text"] ?? ""))?.[1];
      if (name && name in SCRIPTS) [script, start] = [name, i];
    }
  });
  const step = history.slice(start).filter((m) => m.role === "assistant").length;
  const answer = SCRIPTS[script]?.[step] ?? "There is no script for this.";
  requests.push({ script, step });
  const content =
    typeof answer === "string"
      ? [{ type: "text", text: answer }]
      : answer.map((c) => ({ type: "tool_use", id: `toolu_${script}_${++nextId}`, ...c }));
  return {
    id: `msg_${++nextId}`,
    type: "message",
    role: "assistant",
    model: body["model"],
    content,
    stop_reason: typeof answer === "string" ? "end_turn" : "tool_use",
    usage: { input_tokens: 10, output_tokens: 10 },
  };
}

function asStream(message: Json): Response {
  const events: Json[] = [
    { type: "message_start", message: { ...message, content: [], stop_reason: null } },
  ];
  (message["content"] as Json[]).forEach((block, index) => {
    const isText = block["type"] === "text";
    events.push(
      {
        type: "content_block_start",
        index,
        content_block: isText ? { type: "text", text: "" } : { ...block, input: {} },
      },
      {
        type: "content_block_delta",
        index,
        delta: isText
          ? { type: "text_delta", text: block["text"] }
          : { type: "input_json_delta", partial_json: JSON.stringify(block["input"]) },
      },
      { type: "content_block_stop", index },
    );
  });
  events.push(
    {
      type: "message_delta",
      delta: { stop_reason: message["stop_reason"] },
      usage: { output_tokens: 10 },
    },
    { type: "message_stop" },
  );
  const body = events.map((e) => `event: ${String(e["type"])}\ndata: ${JSON.stringify(e)}\n\n`);
  return new Response(body.join(""), { headers: { "content-type": "text/event-stream" } });
}

const git = Bun.spawn(
  ["git", "daemon", "--base-path=/git", "--export-all", "--enable=receive-pack", "--reuseaddr"],
  { stdout: "inherit", stderr: "inherit" },
);
process.once("SIGTERM", () => {
  git.kill();
  process.exit(0);
});

Bun.serve({
  port: 9090,
  async fetch(request, server) {
    const { pathname } = new URL(request.url);
    if (pathname === "/socket") {
      return server.upgrade(request) ? undefined : new Response(null, { status: 400 });
    }
    const body = request.method === "POST" ? ((await request.json()) as Json) : {};
    if (pathname.startsWith("/api/")) return Response.json(slack(pathname.slice(5), body));
    if (pathname === "/v1/messages") {
      const message = claude(body);
      return body["stream"] ? asStream(message) : Response.json(message);
    }
    switch (pathname) {
      case "/test/say":
        return Response.json({
          thread: say(body as { text: string; channel: string; threadTs?: string }),
        });
      case "/test/deliver":
        deliver(body);
        return Response.json({});
      case "/test/state":
        return Response.json({
          messages,
          requests,
          statuses,
          toolResults,
          sockets: sockets.size,
        });
      default:
        return new Response("ok");
    }
  },
  websocket: {
    open(socket) {
      sockets.add(socket);
      socket.send(JSON.stringify({ type: "hello" }));
    },
    close: (socket) => void sockets.delete(socket),
    message() {},
  },
});
