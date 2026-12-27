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

const PROBE = "ffprobe -v error -select_streams v -show_entries stream=width,height -of csv";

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
      call("open_pull_request", { workspace: "api", title: "Fix add", body: "It subtracted." }),
      call("open_pull_request", { workspace: "client", title: "Add a note", body: "See api." }),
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
    calls(call("search_lessons", { query: "when are api deployments frozen" })),
    text("Looked it up."),
  ],
  protected: [
    calls(call("write_file", { workspace: "api", path: ".github/workflows/x.yml", content: "x" })),
    calls(call("open_pull_request", { workspace: "api", title: "CI", body: "CI" })),
    text("Tried it."),
  ],
  denied: [
    calls(call("write_file", { workspace: "api", path: "x", content: "x" })),
    text("I may not write."),
  ],
  shorts: [
    calls(call("fetch_file", { workspace: "media", name: "talk.mp4" })),
    calls(call("shell", { workspace: "media", command: `${PROBE} talk.mp4` })),
    calls(
      call("run_in_background", {
        workspace: "media",
        title: "Cut two shorts [posted]",
        command:
          "sleep 12; for i in 0 1; do ffmpeg -loglevel error -y -ss $((i * 10)) -t 8 -i talk.mp4 " +
          `-vf 'crop=ih*9/16:ih,scale=720:1280' -c:v libx264 -preset ultrafast short-$i.mp4 && ${PROBE} short-$i.mp4; done`,
        outputs: ["short-0.mp4", "short-1.mp4"],
      }),
    ),
    text("I am cutting two shorts and will post them here."),
  ],
  posted: [
    calls(call("post_file", { name: "short-0.mp4" }), call("post_file", { name: "short-1.mp4" })),
    text("Here are your two shorts."),
  ],
  cover: [
    calls(call("find_models", { query: "picture" })),
    calls(
      call("run_model", { model: "painter", title: "Cover [covered]", input: { prompt: "a cat" } }),
    ),
    calls(call("run_model", { model: "painter", title: "Another", input: { prompt: "a dog" } })),
    text("The cover is on its way."),
  ],
  covered: [
    calls(call("list_files", {})),
    calls(
      call("view_file", {
        // The file has a number of its job in front.
        get name() {
          return /[\w-]*cover\.png/.exec(JSON.stringify(toolResults))?.[0];
        },
      }),
    ),
    text("The cover is ready."),
  ],
};

const uploads: Array<{ id: string; name: string; bytes: number; thread?: unknown }> = [];
const paintings: Json[] = [];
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
    case "files.getUploadURLExternal": {
      const id = `F${++nextId}`;
      uploads.push({ id, name: String(body["filename"]), bytes: 0 });
      return {
        ok: true,
        file_id: id,
        upload_url: `http://${process.env["FAKES_HOST"]}/upload/${id}`,
      };
    }
    case "files.completeUploadExternal":
      for (const { id } of JSON.parse(String(body["files"])) as Array<{ id: string }>) {
        Object.assign(
          uploads.find((upload) => upload.id === id)!,
          { thread: body["thread_ts"] },
        );
      }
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

interface Said {
  readonly text: string;
  readonly channel: string;
  readonly threadTs?: string;
  readonly user?: string;
  readonly file?: string;
}

function say(params: Said): string {
  const ts = nextTs();
  const thread = params.threadTs ? { thread_ts: params.threadTs } : {};
  const { channel, user = "U1", text, file: name } = params;
  const file = name && {
    id: `F${++nextId}`,
    name,
    mimetype: "video/mp4",
    size: Bun.file(`/files/${name}`).size,
    url_private_download: `http://${process.env["FAKES_HOST"]}/files/${name}`,
  };
  const event = { channel, user, text, ts, ...thread, ...(file && { files: [file] }) };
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

/** Slack ignores a JSON body where it takes only forms. */
async function readBody(request: Request): Promise<Json> {
  const { pathname } = new URL(request.url);
  const text = await request.text();
  const form = request.headers.get("content-type")?.startsWith("application/x-www-form-urlencoded");
  if (form) return Object.fromEntries(new URLSearchParams(text));
  const formOnly = /\/(conversations\.replies|files\.\w+)$/.test(pathname);
  return formOnly || text === "" ? {} : (JSON.parse(text) as Json);
}

/** A paid model that needs 12 seconds. */
async function paint(params: { pathname: string; request: Request }): Promise<Response> {
  const { pathname, request } = params;
  if (request.headers.get("authorization") !== "Bearer paint") {
    return new Response("no key", { status: 401 });
  }
  if (request.method === "POST") {
    paintings.push({ ...(await readBody(request)), at: Date.now() });
    return Response.json({ id: paintings.length });
  }
  const painting = paintings[Number(pathname.split("/").at(-1)) - 1]!;
  if (Date.now() - Number(painting["at"]) < 12_000) return Response.json({ status: "painting" });
  // Red, 6x4 pixels.
  const picture =
    "iVBORw0KGgoAAAANSUhEUgAAAAYAAAAEAQMAAACXytwAAAAAA1BMVEX/AAAZ4gk3AAAAC0lEQVQI12NggAAAAAgAAS8g3TEAAAAASUVORK5CYII=";
  return Response.json({ status: "ok", picture, usd: 0.4 });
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
    if (pathname.startsWith("/files/")) {
      const allowed = request.headers.get("authorization") === "Bearer xoxb-smoke";
      return new Response(allowed ? Bun.file(pathname) : null, { status: allowed ? 200 : 403 });
    }
    if (pathname.startsWith("/upload/")) {
      const upload = uploads.find(({ id }) => pathname.endsWith(`/${id}`))!;
      upload.bytes = (await request.arrayBuffer()).byteLength;
      return new Response("OK");
    }
    if (pathname.startsWith("/painter")) return paint({ pathname, request });
    const body = request.method === "POST" ? await readBody(request) : {};
    if (pathname.startsWith("/api/")) return Response.json(slack(pathname.slice(5), body));
    if (pathname === "/v1/messages") {
      const message = claude(body);
      return body["stream"] ? asStream(message) : Response.json(message);
    }
    switch (pathname) {
      case "/test/say":
        return Response.json({ thread: say(body as unknown as Said) });
      case "/test/deliver":
        deliver(body);
        return Response.json({});
      case "/test/state":
        return Response.json({
          messages,
          requests,
          statuses,
          toolResults,
          uploads,
          paintings,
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
