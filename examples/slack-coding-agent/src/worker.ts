import { hostname } from "node:os";
import {
  AgentTurnGate,
  TurnInProgressError,
  anthropic,
  type AgentRunOutput,
  type HeldTurnLease,
  type LLMProvider,
} from "@promin/agent";
import {
  SLACK_APPROVE_ACTION,
  SlackClient,
  SlackTurnProgress,
  formatSlackThread,
  postSlackMarkdown,
  readSlackThread,
  slackApprovalBlocks,
  type SlackTurnOutcome,
} from "@promin/agent-slack";
import { KubernetesSandboxHost } from "@promin/container/workspace";
import { PostgresWorkflowStorage } from "@promin/postgres";
import { PostgresLeaseStore } from "@promin/postgres/agent";
import { WorkflowLockError, createWorkflowRunner } from "@promin/workflow";
import { KubeConfig } from "@kubernetes/client-node";
import { NAMESPACE, createTurnAgent, describeCall, type AgentDependencies } from "./agent.ts";
import {
  readCatalog,
  readSettings,
  secretReader,
  type Repository,
  type Settings,
} from "./config.ts";
import { log } from "./log.ts";
import { Publisher } from "./publish.ts";
import { Inbox, Learnings, RepositoryHeads, connect, type InboxItem } from "./state.ts";

const POLL_MS = 1_000;
const MAX_ATTEMPTS = 10;

/** Runs turns. Every worker can take every thread; the lease decides who has it. */
export async function runWorker(options: { readonly llm?: LLMProvider } = {}): Promise<void> {
  const settings = readSettings();
  const secret = secretReader(settings);
  const database = await connect(await secret("DATABASE_URL"));
  const { db } = database;
  const inbox = new Inbox(database.sql);
  const instanceId = `${hostname()}-${process.pid}`;
  const gate = new AgentTurnGate({
    leaseStore: new PostgresLeaseStore({ db }),
    defaultTtlMs: settings.LEASE_MS,
  });
  const storage = await PostgresWorkflowStorage.create({ db, instanceId });
  const deps: AgentDependencies = {
    database,
    catalog: await readCatalog(settings),
    heads: new RepositoryHeads(database.sql),
    learnings: new Learnings(database.sql),
    publisher: new Publisher({
      githubApiUrl: settings.GITHUB_API_URL,
      githubToken: () => secret("GITHUB_TOKEN"),
    }),
    runner: createWorkflowRunner({
      storage,
      lock: {
        durationMs: settings.LEASE_MS,
        heartbeatIntervalMs: Math.floor(settings.LEASE_MS / 3),
      },
    }),
    llm:
      options.llm ??
      anthropic(settings.MODEL, {
        apiKey: await secret("ANTHROPIC_API_KEY"),
        baseUrl: settings.ANTHROPIC_BASE_URL,
        maxTokens: 32_000,
      }),
    host: createSandboxHosts(settings),
  };
  const slack = new SlackClient({
    baseUrl: settings.SLACK_API_URL,
    token: () => secret("SLACK_BOT_TOKEN"),
  });

  const running = new Map<string, HeldTurnLease>();
  process.once("SIGTERM", async () => {
    // Turns are durable: let go of them, and another worker carries on.
    await Promise.allSettled([...running.values()].map((held) => held.release()));
    process.exit(0);
  });
  log("worker-started", { instanceId, repositories: deps.catalog.map((r) => r.name) });

  for (;;) {
    try {
      for (const threadKey of await inbox.waitingThreads()) {
        if (running.size >= settings.MAX_TURNS_PER_WORKER) break;
        if (running.has(threadKey)) continue;
        const held = await gate
          .hold({
            key: { namespaceId: NAMESPACE, threadId: threadKey },
            ownerId: instanceId,
            policy: "strict",
          })
          .catch((error: unknown) => {
            if (error instanceof TurnInProgressError) return undefined;
            throw error;
          });
        if (!held) continue;
        running.set(threadKey, held);
        void workOnThread({ threadKey, held, deps, inbox, slack })
          .catch((error: unknown) => log("thread-failed", { threadKey, error: String(error) }))
          .finally(async () => {
            await held.release();
            running.delete(threadKey);
          });
      }
    } catch (error) {
      log("poll-failed", { error: String(error) });
    }
    await Bun.sleep(POLL_MS);
  }
}

interface ThreadWork {
  readonly threadKey: string;
  readonly held: HeldTurnLease;
  readonly deps: AgentDependencies;
  readonly inbox: Inbox;
  readonly slack: SlackClient;
}

async function workOnThread(work: ThreadWork): Promise<void> {
  const { threadKey, held, inbox } = work;
  while (!held.fence.signal.aborted) {
    const item = await inbox.next(threadKey);
    if (!item) return;
    log("turn-started", { threadKey, eventId: item.event_id, attempt: item.attempts });
    const finished = await runTurn({ ...work, item });
    if (!finished) return;
    await inbox.done(item.event_id);
    log("turn-finished", { threadKey, eventId: item.event_id });
  }
}

/** `false` leaves the item for a later attempt, by this worker or another. */
async function runTurn(params: ThreadWork & { readonly item: InboxItem }): Promise<boolean> {
  const { threadKey, held, deps, inbox, slack, item } = params;
  const { inbound } = item;
  const { thread } = inbound;
  const stop = new AbortController();
  const { agent, suspend } = createTurnAgent({
    deps,
    threadKey,
    epoch: held.fence.epoch!,
    eventId: item.event_id,
    userId: inbound.userId,
    onStale: (error) => {
      // The engine would show this to the model as a failed tool and go on.
      log("replaced", { threadKey, error: error.message });
      process.exit(1);
    },
  });
  const progress = new SlackTurnProgress({
    client: slack,
    thread,
    describe: describeCall,
    ...(inbound.kind === "message" && { sessionTitle: inbound.text.slice(0, 80) }),
    ...(item.progress_ts && { messageTs: item.progress_ts }),
    onMessage: ({ ts }) => inbox.saveProgress({ eventId: item.event_id, ts }),
    onError: (error) => log("progress-failed", { threadKey, error: String(error) }),
  });
  const stopPoll = setInterval(() => {
    inbox.stopRequested(item).then(
      (requested) => requested && stop.abort(new Error("Stopped by the user")),
      () => {},
    );
  }, POLL_MS);

  let outcome: SlackTurnOutcome = "done";
  try {
    await progress.start();
    if (item.attempts > MAX_ATTEMPTS) {
      throw new Error("This message keeps taking its worker down.");
    }
    if (await inbox.stopRequested(item)) {
      outcome = "stopped";
      return true;
    }
    const conversation = await agent.thread(threadKey);
    let run: AgentRunOutput;
    const options = { fence: held.fence, signal: stop.signal };
    if (inbound.kind === "action") {
      const approved = inbound.actionId === SLACK_APPROVE_ACTION;
      const pending = (await conversation.pendingApprovals!()).some(
        (approval) => approval.toolCallId === inbound.value,
      );
      if (!pending && item.attempts === 1) return true;
      await slack.updateMessage({
        channel: thread.channel,
        ts: inbound.messageTs,
        text: `${approved ? "Approved" : "Denied"} by <@${inbound.userId}>`,
        blocks: [],
      });
      run = conversation.resumeStream!(inbound.value, { approved, by: inbound.userId }, options);
    } else if (inbound.kind === "message") {
      const context = item.context ?? (await readContext({ inbox, slack, item }));
      const task = [context, `<@${inbound.userId}>: ${inbound.text}`].filter(Boolean).join("\n\n");
      // The same key on every attempt continues the turn instead of starting it again.
      run = conversation.stream({ task }, { ...options, turnKey: item.event_id });
    } else {
      return true;
    }

    const approvals: Array<{ toolCallId: string; input: unknown }> = [];
    const text = run.text.then(
      (value) => ({ value }),
      (error: unknown) => ({ error }),
    );
    for await (const event of run.fullStream) {
      progress.handle(event);
      if (event.type === "approval-requested") approvals.push(event);
    }
    const result = await text;
    if (held.fence.signal.aborted) return false;
    if (stop.signal.aborted) {
      outcome = "stopped";
      await postSlackMarkdown({ client: slack, thread, markdown: "Stopped." });
      return true;
    }
    if (approvals.length > 0 || (await conversation.pendingApprovals!()).length > 0) {
      outcome = "waiting";
      for (const { toolCallId, input } of approvals) {
        const lesson = String((input as { lesson?: unknown }).lesson ?? JSON.stringify(input));
        const markdown = `**May I remember this for the whole team?**\n\n> ${lesson.replaceAll("\n", "\n> ")}`;
        await slack.postMessage({
          thread,
          text: "I need your approval",
          blocks: slackApprovalBlocks({ id: toolCallId, markdown }),
        });
      }
      if (approvals.length === 0) {
        const markdown = "Please decide on the request above first, then ask again.";
        await postSlackMarkdown({ client: slack, thread, markdown });
      }
      return true;
    }
    if ("error" in result) throw result.error;
    const reason = await run.finishReason;
    const cut = reason === "stop" ? "" : `\n\n_I stopped early (${reason}). Ask me to continue._`;
    const markdown = `${result.value.trim() || "Done."}${cut}`;
    await postSlackMarkdown({ client: slack, thread, markdown });
    return true;
  } catch (error) {
    if (held.fence.signal.aborted) return false;
    log("turn-failed", { threadKey, attempt: item.attempts, error: String(error) });
    // The run lock of a lost worker can outlive its lease for a moment.
    if (isLocked(error) && item.attempts < MAX_ATTEMPTS) {
      await Bun.sleep(POLL_MS);
      return false;
    }
    outcome = "failed";
    const markdown = "Sorry, something went wrong on my side. Please try again.";
    await postSlackMarkdown({ client: slack, thread, markdown }).catch(() => {});
    return true;
  } finally {
    clearInterval(stopPoll);
    if (!held.fence.signal.aborted) {
      await progress.finish(outcome);
      await suspend();
    }
  }
}

function isLocked(error: unknown): boolean {
  for (let cause = error; cause instanceof Error; cause = cause.cause) {
    if (cause instanceof WorkflowLockError) return true;
  }
  return false;
}

/** What people wrote since the agent last spoke here. Saved, so that a second attempt sees the same. */
async function readContext(params: {
  readonly inbox: Inbox;
  readonly slack: SlackClient;
  readonly item: InboxItem;
}): Promise<string> {
  const { inbox, slack, item } = params;
  const { inbound } = item;
  if (inbound.kind !== "message" || inbound.thread.threadTs === inbound.ts) return "";
  const after = Number((await inbox.lastHandled(item.thread_key)) ?? 0);
  const messages = await readSlackThread({
    client: slack,
    thread: inbound.thread,
    before: inbound.ts,
  });
  const context = formatSlackThread(messages.filter((m) => !m.fromBot && Number(m.ts) > after));
  await inbox.saveContext({ eventId: item.event_id, context });
  return context;
}

function createSandboxHosts(settings: Settings): (repository: Repository) => KubernetesSandboxHost {
  const kubeConfig = new KubeConfig();
  kubeConfig.loadFromCluster();
  const config = {
    kubeConfig,
    namespace: settings.SANDBOX_NAMESPACE,
    networkIsolation: settings.SANDBOX_NETWORK,
    imagePullPolicy: settings.SANDBOX_PULL_POLICY,
    limits: {
      cpu: settings.SANDBOX_CPU,
      memory: settings.SANDBOX_MEMORY,
      "ephemeral-storage": settings.SANDBOX_DISK,
    },
    requests: { cpu: "100m", memory: "256Mi", "ephemeral-storage": "256Mi" },
    ...(settings.SANDBOX_RUNTIME_CLASS && { runtimeClassName: settings.SANDBOX_RUNTIME_CLASS }),
  };
  const claimName = settings.SHARED_VOLUME_CLAIM;
  const imageHost = new KubernetesSandboxHost(config);
  const mirrorHost =
    claimName &&
    new KubernetesSandboxHost({
      ...config,
      scratchPath: "/workspace",
      sharedVolumes: [{ mountPath: "/shared", source: { persistentVolumeClaim: { claimName } } }],
    });
  return ({ name, mirror }) => {
    if (!mirror) return imageHost;
    if (!mirrorHost) throw new Error(`${name} has a mirror, but SHARED_VOLUME_CLAIM is not set.`);
    return mirrorHost;
  };
}
