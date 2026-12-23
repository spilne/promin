import { SystemWallClock, type BlobStore, type WallClock } from "@promin/workflow";
import {
  SandboxLostError,
  StaleWorkspaceError,
  type WorkspaceRecord,
  type WorkspaceSandboxHost,
  type WorkspaceStore,
} from "./types.ts";

const DEFAULT_DIRECTORY = "/workspace/repo";
const DEFAULT_COMMAND_TIMEOUT_MS = 5 * 60 * 1000;
const DEFAULT_MAX_OUTPUT_BYTES = 8_000;
const DEFAULT_MAX_PATCH_BYTES = 20 * 1024 * 1024;
const MAX_ATTEMPTS = 3;
const PATCH_MEDIA_TYPE = "text/x-diff";
/** Present only in a sandbox whose files were completely restored. */
const READY = ".git/promin-ready";

export type WorkspaceEvent =
  | { readonly type: "sandbox-created"; readonly durationMs: number }
  | { readonly type: "sandbox-reused" }
  | { readonly type: "sandbox-lost"; readonly callId?: string; readonly reason: string }
  | { readonly type: "restored" }
  | { readonly type: "answered-from-record"; readonly callId: string }
  | { readonly type: "saved"; readonly callId: string; readonly patchBytes: number };

export interface CodingWorkspaceConfig {
  readonly id: string;
  /** Fencing token of this worker, higher than any before (a lease's `epoch`). */
  readonly epoch: number;
  readonly store: WorkspaceStore;
  readonly host: WorkspaceSandboxHost;
  readonly blobs: BlobStore;
  /** Where the image keeps the repository. Default `/workspace/repo`. */
  readonly directory?: string;
  /**
   * Shell script that puts the repository into `directory` of a new sandbox,
   * for an image that does not hold it. See `sharedRepositorySetup`.
   */
  readonly setup?: string;
  /** Longest a command may run. Default 5 minutes. */
  readonly commandTimeoutMs?: number;
  /** Output of one call given to the model; the whole log stays in the sandbox. Default 8,000. */
  readonly maxOutputBytes?: number;
  /** A call that makes the change larger than this is undone. Default 20 MiB. */
  readonly maxPatchBytes?: number;
  /** Applied to every output before it is stored or shown, to mask secrets. */
  readonly redact?: (output: string) => string;
  /** Another worker took over: stop the turn. */
  readonly onStale?: (error: StaleWorkspaceError) => void;
  readonly onEvent?: (event: WorkspaceEvent) => void;
  readonly clock?: WallClock;
}

/**
 * A repository an agent works in, on a sandbox that may disappear.
 *
 * After every call the output and a patch of all changes are saved together,
 * under the model's tool call id. So a call that is replayed after a crash is
 * answered from the record instead of running twice, and a lost sandbox is
 * rebuilt with exactly the changes the model was told about. Files ignored by
 * git are not part of the patch.
 */
export class CodingWorkspace {
  private readonly config: CodingWorkspaceConfig;
  private readonly directory: string;
  private readonly clock: WallClock;
  private queue: Promise<unknown> = Promise.resolve();
  private checkpoint: string | null = null;
  private claimed: WorkspaceRecord | undefined;
  private opened = false;

  constructor(config: CodingWorkspaceConfig) {
    this.config = config;
    this.directory = config.directory ?? DEFAULT_DIRECTORY;
    this.clock = config.clock ?? SystemWallClock;
  }

  /**
   * Take ownership and make the sandbox match the last checkpoint. The first
   * call does it too; opening early finds problems before the model starts.
   */
  async open(): Promise<void> {
    await this.enqueue(() =>
      this.guard(() => {
        this.opened = false;
        return this.withSandbox({
          run: async () => {},
          gaveUp: () => {
            throw new SandboxLostError(`The sandbox was lost ${MAX_ATTEMPTS} times at its start.`);
          },
        });
      }),
    );
  }

  /**
   * Run a shell command. A failing command is a normal result: the output
   * starts with its exit code. Nothing it started outlives its time limit.
   */
  shell(params: {
    readonly callId: string;
    readonly command: string;
    readonly timeoutMs?: number;
    readonly signal?: AbortSignal;
  }): Promise<string> {
    const { maxOutputBytes = DEFAULT_MAX_OUTPUT_BYTES } = this.config;
    const limit = this.config.commandTimeoutMs ?? DEFAULT_COMMAND_TIMEOUT_MS;
    const seconds = Math.max(1, Math.ceil(Math.min(params.timeoutMs ?? limit, limit) / 1000));
    const head = Math.floor(maxOutputBytes / 4);
    return this.change({
      callId: params.callId,
      ...(params.signal && { signal: params.signal }),
      stdin: Buffer.from(params.command),
      args: [params.callId.replace(/[^\w-]/g, "_")],
      script: `dir=/tmp/promin-commands; mkdir -p "$dir"; log="$dir/$1.log"; cat > "$dir/$1.sh"
timeout -s KILL ${seconds} setsid sh -c 'echo $$ > "$1.pid"; exec sh "$1.sh"' sh "$dir/$1" > "$log" 2>&1 < /dev/null
code=$?
if [ "$code" -eq 137 ]; then
  kill -9 -- "-$(cat "$dir/$1.pid")" 2>/dev/null
  echo "Killed: over the time limit of ${seconds} s, or out of memory."
fi
echo "exit code: $code"
size=$(wc -c < "$log")
if [ "$size" -le ${maxOutputBytes} ]; then cat "$log"; else
  head -c ${head} "$log"
  printf '\\n[... %s bytes in total, full log: %s ...]\\n' "$size" "$log"
  tail -c ${maxOutputBytes - head} "$log"
fi`,
    });
  }

  /** The file's text, or `null` when there is none. */
  async readFile(params: { readonly path: string }): Promise<string | null> {
    const result = await this.enqueue(() =>
      this.guard(() =>
        this.withSandbox({
          run: () => this.run({ script: '[ -f "$1" ] || exit 44; cat "$1"', args: [params.path] }),
          gaveUp: () => ({ code: 1, stdout: Buffer.from("the sandbox was lost repeatedly") }),
        }),
      ),
    );
    if (result.code === 44) return null;
    if (result.code !== 0) throw new Error(`Cannot read ${params.path}: ${text(result.stdout)}`);
    return text(result.stdout);
  }

  writeFile(params: {
    readonly callId: string;
    readonly path: string;
    readonly content: string;
    readonly signal?: AbortSignal;
  }): Promise<string> {
    return this.change({
      callId: params.callId,
      ...(params.signal && { signal: params.signal }),
      stdin: Buffer.from(params.content),
      args: [params.path],
      script: `{ mkdir -p "$(dirname "$1")" && cat > "$1"; } 2>&1 && echo "Wrote $1."`,
    });
  }

  /** Replace text that occurs exactly once in a file. */
  async editFile(params: {
    readonly callId: string;
    readonly path: string;
    readonly oldText: string;
    readonly newText: string;
    readonly signal?: AbortSignal;
  }): Promise<string> {
    const { callId, path, oldText, newText, signal } = params;
    // Replayed after it was applied, the old text is gone; the record knows the answer.
    const recorded = await this.recorded(callId);
    if (recorded !== null) return recorded;
    const content = await this.readFile({ path });
    if (content === null) return `Not changed: ${path} does not exist.`;
    const parts = oldText === "" ? [] : content.split(oldText);
    if (parts.length !== 2) {
      const found = Math.max(0, parts.length - 1);
      return `Not changed: the old text occurs ${found} times in ${path}, not once.`;
    }
    return this.writeFile({
      callId,
      path,
      content: parts.join(newText),
      ...(signal && { signal }),
    });
  }

  /** Throw away every change and go back to the base commit. */
  async reset(params: { readonly callId: string; readonly signal?: AbortSignal }): Promise<string> {
    const { baseCommit } = this.claimed ?? (await this.guard(() => this.claim()));
    return this.change({
      ...params,
      stdin: new Uint8Array(),
      args: [baseCommit],
      script: `{ git reset -q --hard "$1" && git clean -fdq; } 2>&1 && echo "All changes are gone. The files are at commit $1."`,
    });
  }

  /** Image, commit, changed files and free resources, as text for the model. */
  async status(): Promise<string> {
    const record = await this.config.store.get({ id: this.config.id });
    if (!record) throw new Error(`Workspace ${this.config.id} does not exist.`);
    const state = await this.enqueue(() =>
      this.guard(() =>
        this.withSandbox({
          run: () => this.run({ script: STATUS, args: [record.baseCommit] }),
          gaveUp: () => ({ code: 1, stdout: Buffer.from("The sandbox does not start.") }),
        }),
      ),
    );
    return `image: ${record.image}\nbase commit: ${record.baseCommit}\n${text(state.stdout)}`;
  }

  /** Everything changed since the base commit, as a binary-safe git patch. */
  async patch(): Promise<Uint8Array> {
    return this.enqueue(() =>
      this.guard(async () => {
        const record = await this.config.store.get({ id: this.config.id });
        if (record?.epoch !== this.config.epoch) throw new StaleWorkspaceError(this.config.id);
        return this.load(record.checkpoint);
      }),
    );
  }

  /** Give up the sandbox and keep the work: `open` brings it back. */
  async suspend(): Promise<void> {
    await this.enqueue(async () => {
      this.opened = false;
      await this.config.host.delete({ id: this.config.id });
    });
  }

  private async recorded(callId: string): Promise<string | null> {
    const output = await this.config.store.getOutput({ id: this.config.id, callId });
    if (output !== null) this.config.onEvent?.({ type: "answered-from-record", callId });
    return output;
  }

  /** One writer: calls the model made in parallel run one after the other. */
  private enqueue<T>(work: () => Promise<T>): Promise<T> {
    const next = this.queue.then(work);
    this.queue = next.catch(() => {});
    return next;
  }

  private change(params: {
    readonly callId: string;
    readonly script: string;
    readonly args: ReadonlyArray<string>;
    readonly stdin: Uint8Array;
    readonly signal?: AbortSignal;
  }): Promise<string> {
    const { id, epoch, store, redact, maxPatchBytes = DEFAULT_MAX_PATCH_BYTES } = this.config;
    const { callId, signal } = params;
    return this.enqueue(async () => {
      const recorded = await this.recorded(callId);
      if (recorded !== null) return recorded;
      signal?.throwIfAborted();
      return this.guard(async () => {
        const { baseCommit } = this.claimed ?? (await this.claim());
        if (!(await store.begin({ id, epoch, callId }))) throw new StaleWorkspaceError(id);
        const { output, patch } = await this.withSandbox({
          callId,
          run: async () => {
            const result = await this.interruptible({ signal, run: () => this.run(params) });
            const saved = await this.run({ script: DIFF, args: [baseCommit] });
            const problem =
              saved.code !== 0
                ? "it damaged the git repository"
                : saved.stdout.byteLength > maxPatchBytes
                  ? `the change would be ${saved.stdout.byteLength} bytes, over the limit of ${maxPatchBytes}`
                  : undefined;
            if (problem === undefined) {
              return { output: text(result.stdout), patch: saved.stdout };
            }
            await this.create();
            return this.undone(
              `${text(result.stdout)}\nEverything this call did was undone: ${problem}.`,
            );
          },
          gaveUp: () =>
            this.undone(
              `This call was undone: the sandbox was lost ${MAX_ATTEMPTS} times while it ran. ` +
                "It may need more memory or disk than the sandbox has.",
            ),
        });
        const shown = redact ? redact(output) : output;
        const checkpoint = await this.save(patch);
        if (!(await store.finish({ id, epoch, callId, output: shown, checkpoint }))) {
          throw new StaleWorkspaceError(id);
        }
        this.checkpoint = checkpoint;
        const patchBytes = patch?.byteLength ?? 0;
        this.config.onEvent?.({ type: "saved", callId, patchBytes });
        return shown;
      });
    });
  }

  /** `patch: undefined` keeps the checkpoint there is. */
  private undone(output: string): { output: string; patch: Uint8Array | undefined } {
    return { output, patch: undefined };
  }

  /** On abort, end what runs in the sandbox; the next `open` undoes what it changed. */
  private async interruptible<T>(params: {
    readonly signal: AbortSignal | undefined;
    readonly run: () => Promise<T>;
  }): Promise<T> {
    const { signal, run } = params;
    const { id, epoch, host } = this.config;
    const stop = () => {
      this.opened = false;
      host.attach({ id, epoch }).catch(() => {});
    };
    signal?.addEventListener("abort", stop, { once: true });
    try {
      const result = await run();
      signal?.throwIfAborted();
      return result;
    } catch (error) {
      signal?.throwIfAborted();
      throw error;
    } finally {
      signal?.removeEventListener("abort", stop);
    }
  }

  /** Run it, rebuilding a lost sandbox first and starting over. */
  private async withSandbox<T>(params: {
    readonly callId?: string;
    readonly run: () => Promise<T>;
    readonly gaveUp: () => T;
  }): Promise<T> {
    const { callId } = params;
    for (let attempt = 1; ; attempt++) {
      try {
        if (!this.opened) {
          await this.prepare();
          this.opened = true;
        }
        return await params.run();
      } catch (error) {
        if (!(error instanceof SandboxLostError)) throw error;
        this.opened = false;
        this.config.onEvent?.({
          type: "sandbox-lost",
          reason: error.message,
          ...(callId && { callId }),
        });
        if (attempt === MAX_ATTEMPTS) return params.gaveUp();
      }
    }
  }

  private async claim(): Promise<WorkspaceRecord> {
    const { id, epoch, store } = this.config;
    const record = await store.claim({ id, epoch });
    if (!record) throw new StaleWorkspaceError(id);
    this.checkpoint = record.checkpoint;
    this.claimed = record;
    return record;
  }

  private async prepare(): Promise<void> {
    const { id, epoch, host, onEvent } = this.config;
    const record = await this.claim();
    if (await host.attach({ id, epoch })) {
      const ready = await this.run({ script: `[ -f ${READY} ]` });
      if (ready.code === 0) {
        onEvent?.({ type: "sandbox-reused" });
        // Without an unfinished call the files are what the checkpoint says.
        if (record.inflight === null) return;
        if (await this.restore(record)) return;
      }
    }
    await this.create();
  }

  private async create(): Promise<void> {
    const { id, epoch, store, host, onEvent } = this.config;
    const record = await store.get({ id });
    if (record?.epoch !== epoch) throw new StaleWorkspaceError(id);
    const started = this.clock.currentTimeMs();
    await host.create({ id, epoch, image: record.image });
    if (this.config.setup !== undefined) {
      const script = `{ ${this.config.setup}\n} > /tmp/promin-setup.log 2>&1 || { tail -c 2000 /tmp/promin-setup.log; exit 1; }`;
      const result = await host.run({ id, epoch, script });
      if (result.code !== 0) {
        throw new Error(`Workspace ${id}: setup failed: ${text(result.stdout)}`);
      }
    }
    if (!(await this.restore(record))) {
      throw new Error(
        `Workspace ${id}: image ${record.image} has no usable repository at ` +
          `${this.directory} with commit ${record.baseCommit}.`,
      );
    }
    onEvent?.({ type: "sandbox-created", durationMs: this.clock.currentTimeMs() - started });
  }

  private async restore(record: WorkspaceRecord): Promise<boolean> {
    const patch = await this.load(record.checkpoint);
    const result = await this.run({
      script: `rm -f ${READY} .git/*.lock
git reset -q --hard "$1" && git clean -fdq && { [ "$2" -eq 0 ] || git apply --binary --whitespace=nowarn -; } && : > ${READY}`,
      args: [record.baseCommit, String(patch.byteLength)],
      stdin: patch,
    });
    if (result.code === 0) this.config.onEvent?.({ type: "restored" });
    return result.code === 0;
  }

  private async load(checkpoint: string | null): Promise<Uint8Array> {
    if (checkpoint === null) return new Uint8Array();
    const blob = await this.config.blobs.get({ ref: checkpoint });
    if (!blob) throw new Error(`Workspace ${this.config.id}: checkpoint ${checkpoint} is missing.`);
    return blob.data;
  }

  private async save(patch: Uint8Array | undefined): Promise<string | null> {
    if (patch === undefined) return this.checkpoint;
    if (patch.byteLength === 0) return null;
    return (await this.config.blobs.put({ data: patch, mediaType: PATCH_MEDIA_TYPE })).ref;
  }

  private run(params: {
    readonly script: string;
    readonly args?: ReadonlyArray<string>;
    readonly stdin?: Uint8Array;
  }) {
    const { id, epoch, host } = this.config;
    return host.run({
      id,
      epoch,
      ...(params.args && { args: params.args }),
      ...(params.stdin && { stdin: params.stdin }),
      script: `cd '${this.directory.replaceAll("'", "'\\''")}' || exit 45\n${params.script}`,
    });
  }

  private async guard<T>(work: () => Promise<T>): Promise<T> {
    try {
      return await work();
    } catch (error) {
      if (error instanceof StaleWorkspaceError) this.config.onStale?.(error);
      throw error;
    }
  }
}

/** All changes since the base commit `$1`, new and committed files too; the model's index stays as it is. */
const DIFF = `index=$(mktemp) && cp .git/index "$index" && export GIT_INDEX_FILE="$index" &&
git add -A && git diff --cached --binary --full-index "$1"
code=$?; rm -f "$index"; exit "$code"`;

const STATUS = `echo "changed files:"; { git diff --name-status "$1"; git ls-files -o --exclude-standard | sed 's/^/new  /'; } | head -100
echo "disk:"; df -h . | tail -1
[ ! -f /sys/fs/cgroup/memory.max ] || echo "memory: $(cat /sys/fs/cgroup/memory.current) of $(cat /sys/fs/cgroup/memory.max) bytes used"`;

function text(bytes: Uint8Array): string {
  return new TextDecoder().decode(bytes);
}
