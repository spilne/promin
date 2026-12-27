import type { BlobStore, WallClock } from "@promin/workflow";
import type { AgentAbility } from "../ability/ability.ts";
import { threadOf } from "../ability/tool-thread.ts";
import type { AgentFiles } from "../files/agent-files.ts";
import type { FileThread } from "../files/types.ts";
import type { ToolExecuteContext } from "../tool.ts";
import { SCRATCH_COMMIT, scratchWorkspaceSetup } from "./scratch.ts";
import type {
  KeptFile,
  StaleWorkspaceError,
  WorkspaceSandboxHost,
  WorkspaceStore,
} from "./types.ts";
import { createWorkspaceTools } from "./workspace-tools.ts";
import { Workspace, type WorkspaceEvent } from "./workspace.ts";

const DEFAULT_SCRATCH_DIRECTORY = "/workspace/files";

/** One place the model can work in: an image with tools, and maybe a repository. */
export interface SandboxSpec {
  /** What the model calls it. */
  readonly name: string;
  /** For the model: what is in it and what it is good for. */
  readonly description: string;
  /** Pin it by digest: a thread keeps the image it started with. */
  readonly image: string;
  /** The repository in it. Without one the sandbox starts with an empty folder. */
  readonly repository?: {
    /** Where a new thread starts. A thread stays on the commit it started with. */
    readonly commit: string | (() => Promise<string>);
    readonly directory: string;
    /** Puts the repository into a new sandbox, when the image does not hold it. */
    readonly setup?: (params: { readonly commit: string }) => string;
  };
  /** Instead of the host of the ability, such as one with other volumes. */
  readonly host?: WorkspaceSandboxHost;
}

export interface SandboxesConfig {
  readonly specs: ReadonlyArray<SandboxSpec>;
  readonly host: WorkspaceSandboxHost;
  readonly store: WorkspaceStore;
  readonly blobs: BlobStore;
  /** Lets the model copy files of the conversation in and out. */
  readonly files?: AgentFiles;
  /** Folder of the sandboxes without a repository. Default `/workspace/files`. */
  readonly directory?: string;
  /** Longest a command of a turn may run. Longer work is a job. Default 5 minutes. */
  readonly commandTimeoutMs?: number;
  /** Applied to every output before it is stored or shown, to mask secrets. */
  readonly redact?: (output: string) => string;
  readonly onStale?: (error: StaleWorkspaceError) => void;
  readonly onEvent?: (event: WorkspaceEvent & { readonly workspaceId: string }) => void;
  readonly clock?: WallClock;
}

interface OpenThread {
  readonly epoch: number;
  readonly workspaces: Map<string, Promise<Workspace>>;
}

/** What a job starts with: the files of a sandbox as they were at one moment. */
export interface SandboxSnapshot {
  readonly name: string;
  readonly image: string;
  readonly baseCommit: string;
  readonly checkpoint: string | null;
  readonly files: ReadonlyArray<KeptFile>;
}

/**
 * Sandboxes for every thread of an agent. Each thread has one of each spec,
 * started when the model first uses it and given back when the turn stops; the
 * work in it is saved after every call.
 */
export class Sandboxes implements AgentAbility {
  readonly name = "Sandboxes";
  readonly instructions: string;
  readonly tools: AgentAbility["tools"];
  readonly hooks: AgentAbility["hooks"];
  private readonly config: SandboxesConfig;
  private readonly specs: ReadonlyMap<string, SandboxSpec>;
  private readonly threads = new Map<string, OpenThread>();

  constructor(config: SandboxesConfig) {
    if (config.specs.length === 0) throw new Error("Sandboxes need at least one spec.");
    this.config = config;
    this.specs = new Map(config.specs.map((spec) => [spec.name, spec]));
    if (this.specs.size !== config.specs.length) throw new Error("Two sandboxes have one name.");
    const list = config.specs.map(({ name, description }) => `- ${name}: ${description}`);
    this.instructions = [
      "You have computers of your own, called workspaces, without network. Write whatever " +
        "commands and scripts the task needs; a failed command is a normal result to learn from. " +
        "Each workspace has its own files: they do not see each other's.",
      ...list,
    ].join("\n");
    const names = config.specs.map(({ name }) => name);
    this.tools = createWorkspaceTools({
      workspace: { names, open: (name, ctx) => this.open(name, ctx) },
      fileTools: config.files !== undefined,
    });
    this.hooks = {
      settled: async ({ scope, fence, workflowId }) => {
        const key = threadKey(threadOf({ scope, turnId: workflowId }));
        const open = this.threads.get(key);
        if (!open || (fence?.epoch !== undefined && open.epoch !== fence.epoch)) return;
        this.threads.delete(key);
        // Another worker has the thread, and maybe these very sandboxes.
        if (fence?.signal.aborted) return;
        const closing = [...open.workspaces.values()].map(async (ws) => (await ws).suspend());
        await Promise.allSettled(closing);
      },
    };
  }

  /** The workspace of the thread that `ctx` runs in. */
  open(name: string, ctx: ToolExecuteContext): Promise<Workspace> {
    const thread = threadOf(ctx);
    const key = threadKey(thread);
    const epoch = ctx.turnFence?.epoch ?? 1;
    let open = this.threads.get(key);
    if (!open || open.epoch < epoch) {
      open = { epoch, workspaces: new Map() };
      this.threads.set(key, open);
    }
    const { workspaces } = open;
    const known = workspaces.get(name);
    if (known && open.epoch === epoch) return known;
    const opened = this.start({ name, thread, epoch });
    if (open.epoch === epoch) {
      workspaces.set(name, opened);
      // A failed start must not stay: the next call tries again.
      opened.catch(() => workspaces.delete(name));
    }
    return opened;
  }

  /** The commit a thread's workspace started from; `null` when it was never used. */
  async baseCommit(params: {
    readonly name: string;
    readonly thread: FileThread;
  }): Promise<string | null> {
    return (await this.config.store.get({ id: workspaceId(params) }))?.baseCommit ?? null;
  }

  /** The saved state of a thread's workspace, for a job that continues from it. */
  async snapshot(params: {
    readonly name: string;
    readonly thread: FileThread;
  }): Promise<SandboxSnapshot> {
    // The model may have started a call that writes at the same time as the job.
    const open = this.threads.get(threadKey(params.thread))?.workspaces.get(params.name);
    await (await open?.catch(() => undefined))?.settled();
    await this.create(params);
    const record = (await this.config.store.get({ id: workspaceId(params) }))!;
    const { image, baseCommit, checkpoint, files } = record;
    return { name: params.name, image, baseCommit, checkpoint, files };
  }

  /**
   * A sandbox apart from those of the turns, with a life of its own. Each
   * `attempt` starts from the snapshot again and ends the one before it.
   */
  async detached(params: {
    readonly id: string;
    readonly attempt: number;
    readonly thread: FileThread;
    readonly snapshot: SandboxSnapshot;
    readonly commandTimeoutMs: number;
  }): Promise<Workspace> {
    const { attempt, thread, snapshot, commandTimeoutMs } = params;
    const { name, ...state } = snapshot;
    const { host = this.config.host } = this.spec(name);
    if (attempt > 1) await host.delete({ id: `${params.id}:${attempt - 1}` });
    const id = `${params.id}:${attempt}`;
    await this.config.store.create({ id, ...state });
    const { baseCommit } = snapshot;
    return this.workspace({ id, epoch: 1, thread, name, baseCommit, commandTimeoutMs });
  }

  private async start(params: {
    name: string;
    thread: FileThread;
    epoch: number;
  }): Promise<Workspace> {
    await this.create(params);
    const id = workspaceId(params);
    const { baseCommit } = (await this.config.store.get({ id }))!;
    return this.workspace({ ...params, id, baseCommit });
  }

  /** Does nothing for a workspace that exists: it keeps its image and commit. */
  private async create(params: { name: string; thread: FileThread }): Promise<void> {
    const id = workspaceId(params);
    if (await this.config.store.get({ id })) return;
    const { image, repository } = this.spec(params.name);
    const commit = repository?.commit ?? SCRATCH_COMMIT;
    const baseCommit = typeof commit === "string" ? commit : await commit();
    await this.config.store.create({ id, image, baseCommit });
  }

  private workspace(params: {
    id: string;
    name: string;
    thread: FileThread;
    epoch: number;
    baseCommit: string;
    commandTimeoutMs?: number;
  }): Workspace {
    const { store, blobs, files, redact, onStale, onEvent, clock } = this.config;
    const { id, thread, epoch, baseCommit } = params;
    const { repository, host = this.config.host } = this.spec(params.name);
    const directory = repository?.directory ?? this.config.directory ?? DEFAULT_SCRATCH_DIRECTORY;
    const setup = repository
      ? repository.setup?.({ commit: baseCommit })
      : scratchWorkspaceSetup({ directory });
    const commandTimeoutMs = params.commandTimeoutMs ?? this.config.commandTimeoutMs;
    return new Workspace({
      id,
      epoch,
      store,
      blobs,
      host,
      directory,
      ...(setup && { setup }),
      ...(files && { files: { store: files, thread } }),
      ...(commandTimeoutMs && { commandTimeoutMs }),
      ...(redact && { redact }),
      ...(onStale && { onStale }),
      ...(onEvent && { onEvent: (event) => onEvent({ ...event, workspaceId: id }) }),
      ...(clock && { clock }),
    });
  }

  private spec(name: string): SandboxSpec {
    const spec = this.specs.get(name);
    if (!spec) throw new Error(`There is no workspace ${name} any more.`);
    return spec;
  }
}

function threadKey({ namespaceId, threadId }: FileThread): string {
  return JSON.stringify([namespaceId, threadId]);
}

function workspaceId(params: { readonly name: string; readonly thread: FileThread }): string {
  const { namespaceId, threadId } = params.thread;
  return `${namespaceId}/${threadId}:${params.name}`;
}
