import { describe, expect, it } from "bun:test";
import type { AgentEvent } from "@promin/agent";
import { FakeWallClock } from "@promin/workflow";
import { SlackTurnProgress, type SlackTurnProgressConfig } from "../slack-turn-progress.ts";
import { fakeSlack, settle, type SlackCall } from "./fake-slack.ts";

const THREAD = { channel: "C1", threadTs: "1.0" };
const start = (id: string): AgentEvent => ({
  type: "tool-call",
  call: { id, name: "shell", input: { command: `run ${id}` } },
});
const end = (id: string, failed = false): AgentEvent => ({
  type: "tool-result",
  result: { toolCallId: id, name: "shell", content: "private output", failed },
});

interface Plan {
  title: string;
  tasks: Array<{ task_id: string; title: string; status: string }>;
}
const plan = (call: SlackCall | undefined) => (call!.body["blocks"] as Plan[])[0]!;

function setup(config: Partial<SlackTurnProgressConfig> = {}, reply?: () => Response) {
  const clock = FakeWallClock.create(0);
  const slack = fakeSlack({ clock, ...(reply && { reply }) });
  const progress = new SlackTurnProgress({
    client: slack.client,
    thread: THREAD,
    clock,
    ...config,
  });
  return { clock, slack, progress };
}

describe("SlackTurnProgress", () => {
  it("shows work at once, then each tool call in one message", async () => {
    const saved: string[] = [];
    const { clock, slack, progress } = setup({ onMessage: ({ ts }) => void saved.push(ts) });
    await progress.start();
    expect(slack.calls).toEqual([
      {
        method: "agents.sessions.setStatus",
        body: { channel_id: "C1", thread_ts: "1.0", status: "processing" },
      },
    ]);
    progress.handle(start("a"));
    clock.advance(0);
    await settle(() => saved.length === 1);
    expect(plan(slack.of("chat.postMessage")[0]).tasks).toEqual([
      { task_id: "a", title: "shell", status: "in_progress" },
    ]);
    progress.handle(end("a"));
    progress.handle(start("b"));
    progress.handle(end("b", true));
    expect(slack.of("chat.update")).toHaveLength(0);
    clock.advance(3_000);
    await settle(() => slack.of("chat.update").length === 1);
    expect(slack.of("chat.update")[0]!.body["ts"]).toBe(saved[0]);
    expect(plan(slack.of("chat.update")[0]).tasks.map((t) => t.status)).toEqual([
      "complete",
      "error",
    ]);
    await progress.finish("done");
    expect(plan(slack.of("chat.update").at(-1)).title).toBe("Done in 2 steps");
    expect(slack.calls.at(-1)!.body["status"]).toBe("active");
    expect(slack.of("chat.postMessage")).toHaveLength(1);
    expect(JSON.stringify(slack.calls)).not.toContain("private output");
    expect(JSON.stringify(slack.calls)).not.toContain("run a");
    expect(clock.pendingCount()).toBe(0);
  });

  it("goes on with the message of an earlier attempt", async () => {
    const { slack, progress } = setup({ messageTs: "9.9" });
    await progress.start();
    progress.handle(start("a"));
    await progress.finish("stopped");
    expect(slack.of("chat.postMessage")).toHaveLength(0);
    expect(slack.of("chat.update")[0]!.body["ts"]).toBe("9.9");
    expect(plan(slack.of("chat.update")[0]).tasks[0]!.status).toBe("error");
  });

  it("posts no plan for a turn without tool calls, and asks for the user when it waits", async () => {
    const { slack, progress } = setup();
    await progress.start();
    await progress.finish("waiting");
    expect(slack.calls.map((c) => c.body["status"])).toEqual(["processing", "suspended"]);
  });

  it("keeps a long turn alive and its plan within Slack's 50 tasks", async () => {
    const { clock, slack, progress } = setup();
    await progress.start();
    clock.advance(20 * 60 * 1000);
    await settle(() => slack.calls.length === 2);
    expect(slack.calls[1]!.body["status"]).toBe("processing");
    for (let i = 0; i < 70; i++) progress.handle(start(`t${i}`));
    await progress.finish("done");
    const { tasks, title } = plan(slack.of("chat.postMessage")[0]);
    expect(tasks).toHaveLength(50);
    expect(tasks[0]!.title).toBe("21 earlier steps");
    expect(tasks[1]!.task_id).toBe("t21");
    expect(title).toBe("Done in 70 steps");
  });

  it("never fails the turn when Slack does", async () => {
    const errors: unknown[] = [];
    const { progress } = setup({ onError: (e) => errors.push(e) }, () =>
      Response.json({ ok: false, error: "channel_not_found" }),
    );
    await progress.start();
    progress.handle(start("a"));
    await progress.finish("failed");
    expect(errors).toHaveLength(3);
  });
});
