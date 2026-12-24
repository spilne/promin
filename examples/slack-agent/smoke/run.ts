/** Drives the installed example through the fakes. Started by run.sh. */
import { $ } from "bun";

interface State {
  readonly messages: ReadonlyArray<Record<string, unknown>>;
  readonly requests: ReadonlyArray<{ readonly script: string; readonly step: number }>;
  readonly statuses: ReadonlyArray<{ readonly thread_ts: string; readonly status: string }>;
  readonly toolResults: ReadonlyArray<{
    readonly tool_use_id: string;
    readonly content: unknown;
  }>;
  readonly uploads: ReadonlyArray<{
    readonly name: string;
    readonly bytes: number;
    readonly thread?: string;
  }>;
  readonly paintings: ReadonlyArray<unknown>;
  readonly sockets: number;
}

const container = process.env["K3S_CONTAINER"]!;
const forward = Bun.spawn(["kubectl", "-n", "slack-agent", "port-forward", "svc/fakes", ":9090"], {
  stdout: "pipe",
  stderr: "inherit",
});
const { value: line } = await forward.stdout.getReader().read();
const base = `http://127.0.0.1:${/127\.0\.0\.1:(\d+)/.exec(new TextDecoder().decode(line))![1]}`;

const post = async (path: string, body: unknown) =>
  (await fetch(`${base}${path}`, { method: "POST", body: JSON.stringify(body) })).json();
const state = async () => (await (await fetch(`${base}/test/state`)).json()) as State;
const say = async (params: { text: string; threadTs?: string; user?: string; file?: string }) =>
  ((await post("/test/say", { channel: "C1", ...params })) as { thread: string }).thread;
const inThread = (s: State, thread: string) => s.messages.filter((m) => m["thread_ts"] === thread);
const said = (s: State, thread: string) => JSON.stringify(inThread(s, thread));
const results = (s: State, script: string) =>
  JSON.stringify(s.toolResults.filter((r) => r.tool_use_id.startsWith(`toolu_${script}_`)));

async function until<T>(params: {
  readonly what: string;
  readonly check: () => Promise<T | undefined | false>;
  readonly seconds?: number;
}): Promise<T> {
  const { what, check, seconds = 60 } = params;
  const start = performance.now();
  for (;;) {
    const value = await check();
    if (value) {
      console.log(`ok   ${what} (${((performance.now() - start) / 1000).toFixed(1)} s)`);
      return value;
    }
    if (performance.now() - start > seconds * 1000) {
      console.log(JSON.stringify(await state(), null, 1).slice(-6_000));
      throw new Error(`Not within ${seconds} s: ${what}`);
    }
    await Bun.sleep(300);
  }
}

function expect(params: { readonly what: string; readonly ok: boolean; readonly got: unknown }) {
  if (!params.ok) throw new Error(`${params.what}: ${JSON.stringify(params.got)}`);
  console.log(`ok   ${params.what}`);
}

/** SIGKILL, so that nothing can be handed over. */
async function killWorkerOf(text: string): Promise<void> {
  const pods = (await $`kubectl -n slack-agent get pods -l app=worker -o name`.text()).trim();
  for (const pod of pods.split("\n")) {
    const logs = await $`kubectl -n slack-agent logs ${pod} -c worker`.text();
    if (!logs.includes(text)) continue;
    const id = (
      await $`kubectl -n slack-agent get ${pod} -o ${"jsonpath={.status.containerStatuses[0].containerID}"}`.text()
    ).replace("containerd://", "");
    await $`docker exec ${container} ctr -n k8s.io tasks kill -s SIGKILL ${id}`.quiet();
    return;
  }
  throw new Error(`No worker has ${text}.`);
}

/** Name and workspace of every sandbox pod. */
async function sandboxes(): Promise<Array<{ name: string; workspace: string }>> {
  const label = "promin.dev/component=workspace-sandbox";
  const list = (await $`kubectl -n slack-agent-sandboxes get pods -l ${label} -o json`.json()) as {
    items: Array<{ metadata: { name: string; annotations: Record<string, string> } }>;
  };
  return list.items.map(({ metadata }) => ({
    name: metadata.name,
    workspace: metadata.annotations["promin.dev/workspace"]!,
  }));
}

try {
  await until({
    what: "both gateways are connected",
    check: async () => (await state()).sockets === 2,
  });
  await $`kubectl -n slack-agent-sandboxes create job mirror-now --from=cronjob/mirror`.quiet();
  await $`kubectl -n slack-agent-sandboxes wait --for=condition=complete job/mirror-now --timeout=60s`.quiet();
  console.log("ok   the shared repository is mirrored");

  const fix = await say({ text: "<@BOT> [fix] add.sh is wrong" });
  await until({
    what: "Slack shows the tool that runs",
    check: async () => said(await state(), fix).includes("Running sleep in api"),
  });
  await killWorkerOf(fix);
  await until({
    what: "another worker finishes the command of a killed worker",
    check: async () => (await state()).requests.some((r) => r.script === "fix" && r.step === 3),
  });
  await Bun.sleep(1_500);
  const lost = (await sandboxes()).find((pod) => pod.workspace.endsWith(`${fix}:api`));
  await $`kubectl -n slack-agent-sandboxes delete pod ${lost!.name} --force --grace-period=0`.quiet();
  await until({
    what: "the turn survives the loss of its sandbox too",
    check: async () => said(await state(), fix).includes("The test passes."),
  });
  let now = await state();
  const answers = inThread(now, fix).filter((m) => JSON.stringify(m).includes("The test passes."));
  expect({ what: "it answers once", ok: answers.length === 1, got: answers });
  const plans = inThread(now, fix).filter((m) => Number(m["edits"]) > 0);
  expect({ what: "it shows one plan", ok: plans.length === 1, got: plans });
  const fixed = results(now, "fix");
  expect({ what: "the tests ran", ok: fixed.split("PASS").length === 3, got: fixed });
  expect({ what: "it read the shared repository", ok: fixed.includes("calls add.sh"), got: fixed });
  const show = async (args: string[]) =>
    $`kubectl -n slack-agent exec deploy/fakes -- git ${args}`.text();
  const branches = (await show(["-C", "/git/api.git", "branch", "--list", "agent/*"])).trim();
  const patch = await show(["-C", "/git/api.git", "show", "--format=%s", branches]);
  expect({ what: "it pushed the fix", ok: patch.includes("+echo $(($1 + $2))"), got: patch });
  const other = await show(["-C", "/git/client.git", "show", "--format=%s", branches]);
  expect({ what: "and the second repository", ok: other.includes("NOTES.md"), got: other });

  // A long command and a paid model, both in the background, and their worker dies.
  const shorts = await say({ text: "<@BOT> [shorts] make shorts of this", file: "talk.mp4" });
  const cover = await say({ text: "<@BOT> [cover] and a cover" });
  await until({
    what: "the turns end while the work goes on",
    check: async () =>
      said(await state(), shorts).includes("will post them here") &&
      said(await state(), cover).includes("on its way"),
  });
  now = await state();
  expect({
    what: "it saw the recording",
    ok: results(now, "shorts").includes("640,360"),
    got: now.toolResults,
  });
  const refused = results(now, "cover");
  expect({
    what: "the budget holds",
    ok: refused.includes("Not started: it may cost"),
    got: refused,
  });
  await killWorkerOf('"kind":"command"');
  await killWorkerOf('"kind":"model"').catch(() => {}); // Often the same one.
  const stop = await say({ text: "<@BOT> [stop] this takes long" });
  const remember = await say({ text: "<@BOT> [remember] no deployments on Fridays" });
  await say({ text: "<@BOT> [again]", threadTs: fix });
  await until({
    what: "a follow-up finds the work of the first turn",
    check: async () => results(await state(), "again").includes("PASS"),
  });
  await until({
    what: "the long command runs",
    check: async () => said(await state(), stop).includes("Running sleep in api"),
  });
  await post("/test/deliver", {
    type: "event_callback",
    event_id: "EvStop",
    team_id: "T1",
    event: { type: "agent_session_stopped", channel: "C1", thread_ts: stop, user: "U1" },
  });
  await until({
    what: "the Stop button ends it",
    check: async () => said(await state(), stop).includes("Stopped."),
    seconds: 20,
  });
  const question = await until({
    what: "it asks before it saves a lesson",
    check: async () =>
      inThread(await state(), remember).find((m) => JSON.stringify(m).includes("whole team?")),
  });
  const button = JSON.stringify(question["blocks"]);
  const approve = (user: string, at: string) =>
    post("/test/deliver", {
      type: "block_actions",
      team: { id: "T1" },
      user: { id: user },
      channel: { id: "C1" },
      message: { ts: question["ts"], thread_ts: remember },
      actions: [
        {
          action_id: /"action_id":"([^"]*approve[^"]*)"/.exec(button)![1],
          action_ts: at,
          value: /"value":"([^"]*)"/.exec(button)![1],
        },
      ],
    });
  await approve("U1", "1.1");
  await until({
    what: "only an approver may approve",
    check: async () => said(await state(), remember).includes("may not decide this"),
  });
  await approve("U2", "1.2");
  await until({
    what: "an approval continues the turn",
    check: async () => said(await state(), remember).includes("I will remember that."),
  });
  await say({ text: "<@BOT> [recall] may I deploy?" });
  await say({ text: "<@BOT> [protected]" });
  await say({ text: "<@BOT> [denied]", user: "U3" });
  await until({
    what: "a rule for one person holds",
    check: async () => results(await state(), "denied").includes("U3 may only read."),
  });
  await until({
    what: "another thread finds the lesson",
    check: async () => results(await state(), "recall").includes("freeze on Fridays"),
  });
  await until({
    what: "it may not change CI",
    check: async () => results(await state(), "protected").includes("only people may change"),
  });
  await until({
    what: "the shorts are posted",
    check: async () => said(await state(), shorts).includes("Here are your two shorts."),
    seconds: 90,
  });
  await until({
    what: "and the cover is ready",
    check: async () => said(await state(), cover).includes("The cover is ready."),
  });
  now = await state();
  const posted = now.uploads.filter(({ thread, bytes }) => thread === shorts && bytes > 10_000);
  expect({
    what: "two files, each once",
    ok: posted.length === 2 && now.uploads.length === 2,
    got: now.uploads,
  });
  expect({ what: "one picture was paid for", ok: now.paintings.length === 1, got: now.paintings });
  const files = results(now, "covered");
  expect({ what: "it is a file of the thread", ok: files.includes("cover.png"), got: files });
  const seen = files.includes('"media_type":"image/png"');
  expect({ what: "the model sees the picture", ok: seen, got: files });
  await until({
    what: "no sandbox is left behind",
    check: async () => (await sandboxes()).length === 0,
    seconds: 30,
  });
  now = await state();
  const open = new Map(now.statuses.map((s) => [s.thread_ts, s.status]));
  const busy = [...open.values()].filter((status) => status === "processing");
  expect({ what: "no thread still says that it works", ok: busy.length === 0, got: [...open] });
  expect({ what: "nobody ignored Stop", ok: !said(now, stop).includes("never be said"), got: 0 });
  console.log("All good.");
} finally {
  forward.kill();
}
