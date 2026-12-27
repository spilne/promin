import { describe, expect, it } from "bun:test";
import {
  AgentFiles,
  InMemoryAgentFileStore,
  InMemoryAgentInbox,
  type AgentChannel,
  type AgentInbox,
  type ChannelOutcome,
} from "@promin/agent";
import { InMemoryBlobStore } from "@promin/workflow";
import { SlackAgentChannel, slackInboxWriter } from "../slack-agent-channel.ts";
import { parseSlackPayload } from "../slack-inbound.ts";
import { fakeSlack, type SlackCall } from "./fake-slack.ts";

const threadId = "T1:C1:100.1";
const thread = { namespaceId: "n", threadId };

function setup(reply?: (call: SlackCall) => Response | undefined) {
  const slack = fakeSlack(reply ? { reply } : {});
  const blobs = new InMemoryBlobStore();
  const files = new AgentFiles({ store: new InMemoryAgentFileStore(), blobs });
  const channel = new SlackAgentChannel({ client: slack.client, namespaceId: "n", files });
  const inbox = new InMemoryAgentInbox();
  const receive = (event: Record<string, unknown>) =>
    slackInboxWriter(inbox)(
      parseSlackPayload({
        type: "event_callback",
        event_id: `Ev${String(event["ts"])}`,
        team_id: "T1",
        event: { type: "app_mention", channel: "C1", user: "U1", thread_ts: "100.1", ...event },
      })!,
    );
  const open = async (target: AgentChannel = channel) => {
    const item = (await inbox.next({ threadId }))!;
    const saveState = (state: unknown) => inbox.saveState({ id: item.id, state });
    return target.open({ item, inbox, saveState });
  };
  return { ...slack, files, channel, inbox, receive, open };
}
const posts = (of: ReturnType<typeof setup>["of"]) =>
  of("chat.postMessage").map(({ body }) => JSON.stringify(body["blocks"]));

const ANSWERED: ChannelOutcome = { type: "answered", text: "Hello", finishReason: "stop" };
async function handled(params: { inbox: AgentInbox; id: string; outcome: ChannelOutcome }) {
  const { inbox, id, outcome } = params;
  await inbox.saveOutcome({ id, outcome });
  await inbox.done({ id });
}

describe("SlackAgentChannel", () => {
  it("gives what was said since the agent's last answer, asked for as a form", async () => {
    const messages = [
      { ts: "100.1", user: "U1", text: "old" },
      { ts: "103.1", user: "U2", text: "it broke again" },
      { ts: "104.1", bot_id: "B1", text: "bot noise" },
      { ts: "105.1", user: "U1", text: "<@BOT> look" },
    ];
    const { receive, open, inbox, of } = setup(({ method }) =>
      method === "conversations.replies" ? Response.json({ ok: true, messages }) : undefined,
    );
    await receive({ ts: "102.1", text: "<@BOT> hi" });
    await handled({ inbox, id: "Ev102.1", outcome: ANSWERED });
    await receive({ ts: "105.1", text: "<@BOT> look" });
    const turn = await open();
    expect(turn.input).toMatchObject({ type: "message", from: "U1" });
    const { task } = turn.input as { task: string };
    expect(task).toContain("U2: it broke again");
    expect(task).not.toContain("old");
    expect(task).not.toContain("bot noise");
    expect(task).toEndWith("<@U1>: look");
    expect(of("conversations.replies")[0]!.body).toMatchObject({ form: true, channel: "C1" });
    turn.close!();
    // The next attempt sees the same, without asking again.
    expect((await open()).input).toEqual(turn.input);
    expect(of("conversations.replies")).toHaveLength(1);
  });

  it("gives again what a turn that did not run was told", async () => {
    const messages = [
      { ts: "103.1", user: "U2", text: "use the blue one" },
      { ts: "104.1", user: "U1", text: "<@BOT> and make it big" },
    ];
    const { receive, open, inbox } = setup(({ method }) =>
      method === "conversations.replies" ? Response.json({ ok: true, messages }) : undefined,
    );
    await receive({ ts: "102.1", text: "<@BOT> hi" });
    await handled({ inbox, id: "Ev102.1", outcome: ANSWERED });
    await receive({ ts: "104.1", text: "<@BOT> and make it big" });
    await handled({ inbox, id: "Ev104.1", outcome: { type: "blocked" } });
    await receive({ ts: "105.1", text: "<@BOT> do what we said" });
    const { input, close } = await open();
    const { task } = input as { task: string };
    expect(task).toContain("use the blue one");
    expect(task).toContain("make it big");
    close!();
  });

  it("brings the files of earlier messages", async () => {
    const url = "https://files.slack.com/files/report.csv";
    const shared = { id: "F1", name: "report.csv", mimetype: "text/csv", size: 3 };
    const messages = [
      { ts: "100.1", user: "U1", text: "", files: [{ ...shared, url_private_download: url }] },
    ];
    const { receive, open, files } = setup(({ method }) => {
      if (method === "conversations.replies") return Response.json({ ok: true, messages });
      return method === "report.csv" ? new Response("1,2") : undefined;
    });
    await receive({ ts: "101.1", text: "<@BOT> sum this up" });
    const { input, close } = await open();
    const { task } = input as { task: string };
    expect(task).toContain("U1: [shared report.csv]");
    expect(task).toContain("- report.csv (text/csv, 3 bytes)");
    expect((await files.list({ thread })).map(({ name }) => name)).toEqual(["report.csv"]);
    close!();
  });

  it("copies shared files into the conversation, once", async () => {
    const { receive, open, files } = setup(({ method }) =>
      method === "in.csv" ? new Response("1,2") : undefined,
    );
    const url = "https://files.slack.com/files/in.csv";
    const evil = { id: "F2", name: "x", size: 1, url_private_download: "https://evil.example/x" };
    await receive({
      ts: "100.1",
      text: "<@BOT> sum this",
      files: [
        { id: "F1", name: "in.csv", mimetype: "text/csv", size: 3, url_private_download: url },
        evil,
        { id: "F3", name: "hidden" },
      ],
    });
    for (let attempt = 0; attempt < 2; attempt++) {
      const { input, close } = await open();
      const { task } = input as { task: string };
      expect(task).toContain("- in.csv (text/csv, 3 bytes)");
      expect(task).toContain("- x: could not be read");
      close!();
    }
    expect((await files.list({ thread })).map(({ name }) => name)).toEqual(["in.csv"]);
  });

  it("posts files of the conversation", async () => {
    const { channel, files, of, calls } = setup(({ method }) => {
      if (method !== "files.getUploadURLExternal") return undefined;
      const upload = { upload_url: "https://files.slack.com/upload/v1/abc", file_id: "F9" };
      return Response.json({ ok: true, ...upload });
    });
    await files.save({ thread, name: "out.txt", content: [Buffer.from("done")] });
    const [post] = channel.ability.tools!;
    const ctx = { scope: thread };
    expect(await post!.execute({ name: "none" }, ctx)).toContain("There is no file none");
    expect(await post!.execute({ name: "out.txt" }, ctx)).toBe("Posted out.txt.");
    expect(of("files.getUploadURLExternal")[0]!.body).toMatchObject({ length: "4" });
    const sent = calls.find(({ method }) => method === "abc")!.body["content"] as Blob;
    expect(await sent.text()).toBe("done");
    expect(of("files.completeUploadExternal")[0]!.body).toMatchObject({
      form: true,
      files: '[{"id":"F9","title":"out.txt"}]',
      thread_ts: "100.1",
    });
  });

  it("asks with everything the call will do", async () => {
    const { receive, open, of } = setup();
    await receive({ ts: "100.1", text: "<@BOT> drop it" });
    const input = { sql: "```\ndrop table x" };
    const approvals = [{ toolCallId: "c1", toolName: "db__run", input }];
    await (await open()).end({ type: "waiting", approvals });
    const [question] = posts(of);
    expect(question).toContain("May I use db__run?");
    expect(question).toContain("drop table x");
    expect(question).toContain("````");
    expect(question).toContain('"value":"c1"');
    expect(of("agents.sessions.setStatus").at(-1)!.body["status"]).toBe("suspended");
  });

  it("reads a click as a decision, and shows who decided", async () => {
    const { inbox, open, of } = setup();
    const click = parseSlackPayload({
      type: "block_actions",
      team: { id: "T1" },
      user: { id: "U2" },
      channel: { id: "C1" },
      message: { ts: "101.1", thread_ts: "100.1" },
      actions: [{ action_id: "promin_deny", action_ts: "9", value: "c1" }],
    });
    await slackInboxWriter(inbox)(click!);
    const turn = await open();
    expect(turn.input).toEqual({ type: "decision", toolCallId: "c1", approved: false, by: "U2" });
    await turn.decided!();
    expect(of("chat.update")[0]!.body).toMatchObject({ ts: "101.1", text: "Denied by <@U2>" });
    turn.close!();
  });

  it("answers once, also when the end is repeated after a crash", async () => {
    const { receive, open, of } = setup();
    await receive({ ts: "100.1", text: "<@BOT> hi" });
    const outcome: ChannelOutcome = { type: "answered", text: "Hello", finishReason: "stop" };
    await (await open()).end(outcome);
    await (await open()).end(outcome);
    expect(posts(of)).toEqual(['[{"type":"markdown","text":"Hello"}]']);
  });

  it("keeps a stop apart from the messages", async () => {
    const { inbox, receive } = setup();
    await receive({ ts: "100.1", text: "<@BOT> hi" });
    await receive({ type: "agent_session_stopped", ts: "2" });
    expect(await inbox.stopRequested({ id: "Ev100.1" })).toBe(true);
  });
});
