import { posix } from "node:path";
import { SystemWallClock, type BlobStore, type WallClock } from "@promin/workflow";
import { FileTooLargeError, formatBytes, type AgentFiles } from "../files/agent-files.ts";
import type { AgentFile, FileThread } from "../files/types.ts";
import {
  SandboxLostError,
  StaleWorkspaceError,
  type KeptFile,
  type WorkspaceRecord,
  type WorkspaceSandboxHost,
  type WorkspaceStore,
} from "./types.ts";

const DEFAULT_DIRECTORY = "/workspace/repo";
const DEFAULT_COMMAND_TIMEOUT_MS = 5 * 60 * 1000;
const DEFAULT_MAX_OUTPUT_BYTES = 8_000;
const DEFAULT_MAX_PATCH_BYTES = 20 * 1024 * 1024;
const DEFAULT_LARGE_FILE_BYTES = 5 * 1024 * 1024;
const DEFAULT_MAX_READ_BYTES = 200_000;
const DEFAULT_MAX_EDIT_BYTES = 10 * 1024 * 1024;
const PIECE_BYTES = 8 * 1024 * 1024;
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

export interface WorkspaceConfig {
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
  /** Text `readFile` gives at once; the rest stays in the sandbox. Default 200,000. */
  readonly maxReadBytes?: number;
  /** `editFile` refuses a larger file. Default 10 MiB. */
  readonly maxEditBytes?: number;
  /** A call that makes the change larger than this is undone. Default 20 MiB. */
  readonly maxPatchBytes?: number;
  /**
   * New files larger than this stay out of the patch. They are lost with the
   * sandbox unless `importFile` or `exportFile` knows them. Default 5 MiB.
   */
  readonly largeFileBytes?: number;
  /** The files of the conversation, for `importFile` and `exportFile`. */
  readonly files?: { readonly store: AgentFiles; readonly thread: FileThread };
  /** Applied to every output before it is stored or shown, to mask secrets. */
  readonly redact?: (output: string) => string;
  /** Another worker took over: stop the turn. */
  readonly onStale?: (error: StaleWorkspaceError) => void;
  readonly onEvent?: (event: WorkspaceEvent) => void;
  readonly clock?: WallClock;
}

/**
 * A folder an agent works in, on a sandbox that may disappear: a repository,
 * or an empty one for data and media (see `scratchWorkspaceSetup`).
 *
 * After every call the output and a patch of all changes are saved together,
 * under the model's tool call id. So a call that is replayed after a crash is
 * answered from the record instead of running twice, and a lost sandbox is
 * rebuilt with exactly the changes the model was told about. Files ignored by
 * git are not part of the patch. Large files are not either, but those that
 * came from or went to the conversation's files are put back from there. A git
 * repository inside the folder is not kept, and the model is told.
 */
export class Workspace {
  private readonly config: WorkspaceConfig;
  private readonly directory: string;
  private readonly clock: WallClock;
  private queue: Promise<unknown> = Promise.resolve();
  private checkpoint: string | null = null;
  private kept: ReadonlyArray<KeptFile> = [];
  /** Files and folders the model was told about already, because they are not kept. */
  private warned = new Set<string>();
  private claimed: WorkspaceRecord | undefined;
  private opened = false;

  constructor(config: WorkspaceConfig) {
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
    return this.changeWith({
      callId: params.callId,
      ...(params.signal && { signal: params.signal }),
      stdin: Buffer.from(params.command),
      // The end of the id tells calls apart; file names have a limit.
      args: [params.callId.replace(/[^\w-]/g, "_").slice(-100)],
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

  /** Ends when every call made before it has ended and is saved. */
  async settled(): Promise<void> {
    await this.enqueue(async () => {});
  }

  /**
   * The file's text, or `null` when there is none: all of it, or `limit` lines
   * from line `offset` (counted from 1). What is over `maxReadBytes` never
   * leaves the sandbox, and a note says that it is missing.
   */
  async readFile(params: {
    readonly path: string;
    readonly offset?: number;
    readonly limit?: number;
  }): Promise<string | null> {
    const { path, offset = 1, limit } = params;
    const { maxReadBytes = DEFAULT_MAX_READ_BYTES, redact } = this.config;
    const part = offset > 1 || limit !== undefined;
    const lines = part
      ? `tail -n "+$2" -- "$1" | ${limit === undefined ? "" : 'head -n "$3" | '}`
      : 'cat -- "$1" | ';
    const { size, result } = await this.enqueue(() =>
      this.guard(() =>
        this.withSandbox({
          run: async () => {
            const size = await this.run({ script: SIZE, args: [path] });
            if (size.code !== 0) return { size, result: size };
            const script = `[ -r "$1" ] || { echo "no permission"; exit 1; }\n${lines}head -c ${maxReadBytes + 1}`;
            const args = [path, String(offset), String(limit ?? 0)];
            return { size, result: await this.run({ script, args }) };
          },
          gaveUp: () => {
            const lost = { code: 1, stdout: Buffer.from("the sandbox was lost repeatedly") };
            return { size: lost, result: lost };
          },
        }),
      ),
    );
    if (size.code === 44) return null;
    if (result.code !== 0) throw new Error(`Cannot read ${path}: ${text(result.stdout)}`);
    const { stdout } = result;
    const over = stdout.byteLength > maxReadBytes;
    // The cut may be in the middle of a character.
    const shown = new TextDecoder().decode(stdout.subarray(0, maxReadBytes), { stream: over });
    const note = over
      ? `\n[... cut after ${formatBytes(maxReadBytes)}. The file has ${formatBytes(Number(text(size.stdout)))}: read it in parts, or search it with a command ...]`
      : "";
    const content = (part && !over ? shown.replace(/\n$/, "") : shown) + note;
    return redact ? redact(content) : content;
  }

  writeFile(params: {
    readonly callId: string;
    readonly path: string;
    readonly content: string;
    readonly signal?: AbortSignal;
  }): Promise<string> {
    return this.changeWith({
      callId: params.callId,
      ...(params.signal && { signal: params.signal }),
      stdin: Buffer.from(params.content),
      args: [params.path],
      script: WRITE,
    });
  }

  /** Replace text that occurs exactly once in a file. */
  editFile(params: {
    readonly callId: string;
    readonly path: string;
    readonly oldText: string;
    readonly newText: string;
    readonly signal?: AbortSignal;
  }): Promise<string> {
    const { path, oldText, newText } = params;
    const { maxEditBytes = DEFAULT_MAX_EDIT_BYTES } = this.config;
    const refused = (reason: string) => ({ output: `Not changed: ${reason}` });
    return this.change({
      ...params,
      work: async () => {
        const size = await this.run({ script: SIZE, args: [path] });
        if (size.code !== 0) return refused(`${path} does not exist.`);
        if (Number(text(size.stdout)) > maxEditBytes) {
          return refused(`${path} is too large to edit. Change it with a command.`);
        }
        const { code, stdout } = await this.run({ script: 'cat -- "$1"', args: [path] });
        if (code !== 0) return refused(`${path} cannot be read.`);
        let content: string;
        try {
          // Anything lenient would write damaged bytes back, far from the edit.
          content = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(stdout);
        } catch {
          return refused(`${path} is not UTF-8 text. Change it with a command.`);
        }
        const parts = oldText === "" ? [] : content.split(oldText);
        if (parts.length !== 2) {
          const found = Math.max(0, parts.length - 1);
          return refused(`the old text occurs ${found} times in ${path}, not once.`);
        }
        const written = await this.run({
          script: WRITE,
          args: [path],
          stdin: Buffer.from(parts.join(newText)),
        });
        return { output: text(written.stdout) };
      },
    });
  }

  /** Copy a file of the conversation to `path`. */
  importFile(params: {
    readonly callId: string;
    readonly name: string;
    readonly path: string;
    readonly signal?: AbortSignal;
  }): Promise<string> {
    const { name, path } = params;
    const { store, thread } = this.conversationFiles();
    return this.change({
      ...params,
      work: async () => {
        const file = await store.get({ thread, name });
        if (!file) return { output: `There is no file ${name} in this conversation.` };
        const kept = await this.place({ path, file });
        return {
          output: `Copied ${name} (${formatBytes(file.size)}) to ${path}.`,
          ...(kept && { kept: { path, file } }),
        };
      },
    });
  }

  /** Copy the file at `path` to the conversation's files, replacing one with the same name. */
  exportFile(params: {
    readonly callId: string;
    readonly path: string;
    readonly name: string;
    readonly signal?: AbortSignal;
  }): Promise<string> {
    const { path, name, signal } = params;
    const { store, thread } = this.conversationFiles();
    return this.change({
      ...params,
      work: async () => {
        const found = await this.run({ script: SIZE, args: [path] });
        if (found.code !== 0) return { output: `Not saved: there is no file ${path}.` };
        const size = Number(text(found.stdout));
        let file: AgentFile;
        try {
          const content = this.pieces({ path, size });
          file = await store.save({ thread, name, content, ...(signal && { signal }) });
        } catch (error) {
          if (error instanceof FileTooLargeError || error instanceof FileChangedError) {
            return { output: `Not saved: ${error.message}` };
          }
          throw error;
        }
        const kept = await this.settle(path);
        return {
          output: `Saved ${path} as ${file.name} (${formatBytes(file.size)}).`,
          ...(kept && { kept: { path, file } }),
        };
      },
    });
  }

  /** Throw away every change and go back to the base commit. */
  reset(params: { readonly callId: string; readonly signal?: AbortSignal }): Promise<string> {
    return this.change({
      ...params,
      work: async () => {
        const { stdout } = await this.run({
          args: [this.claimed!.baseCommit],
          script: `{ git reset -q --hard "$1" && git clean -ffdq; } 2>&1 && echo "All changes are gone. The files are at commit $1."`,
        });
        return { output: text(stdout) };
      },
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
    const shown = `image: ${record.image}\nbase commit: ${record.baseCommit}\n${text(state.stdout)}`;
    return this.config.redact ? this.config.redact(shown) : shown;
  }

  /** Everything changed since the base commit, as a binary-safe git patch. */
  async patch(): Promise<Uint8Array> {
    return this.enqueue(() =>
      this.guard(async () => {
        const { checkpoint } = await this.claim();
        return this.load(checkpoint);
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

  private changeWith(params: {
    readonly callId: string;
    readonly script: string;
    readonly args: ReadonlyArray<string>;
    readonly stdin: Uint8Array;
    readonly signal?: AbortSignal;
  }): Promise<string> {
    const { callId, signal, ...command } = params;
    return this.change({
      callId,
      ...(signal && { signal }),
      work: async () => ({ output: text((await this.run(command)).stdout) }),
    });
  }

  private change(params: {
    readonly callId: string;
    readonly work: () => Promise<{ readonly output: string; readonly kept?: KeptFile }>;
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
        const { output, patch, files } = await this.withSandbox({
          callId,
          run: async () => {
            const { output, kept } = await this.interruptible({ signal, run: params.work });
            const large = await this.largeFiles(kept);
            const saved = await this.run({ script: DIFF, args: [baseCommit, ...large.paths] });
            const problem =
              saved.code !== 0
                ? "it damaged the git repository"
                : saved.stdout.byteLength > maxPatchBytes
                  ? `the change would be ${saved.stdout.byteLength} bytes, over the limit of ${maxPatchBytes}`
                  : undefined;
            if (problem === undefined) {
              return {
                output:
                  output + this.warning(large.lost) + this.repositoryWarning(large.repositories),
                patch: saved.stdout,
                files: large.kept,
              };
            }
            await this.create();
            return this.undone(`${output}\nEverything this call did was undone: ${problem}.`);
          },
          gaveUp: () =>
            this.undone(
              `This call was undone: the sandbox was lost ${MAX_ATTEMPTS} times while it ran. ` +
                "It may need more memory or disk than the sandbox has.",
            ),
        });
        const shown = redact ? redact(output) : output;
        const checkpoint = await this.save(patch);
        if (!(await store.finish({ id, epoch, callId, output: shown, checkpoint, files }))) {
          throw new StaleWorkspaceError(id);
        }
        this.checkpoint = checkpoint;
        this.kept = files;
        const patchBytes = patch?.byteLength ?? 0;
        this.config.onEvent?.({ type: "saved", callId, patchBytes });
        return shown;
      });
    });
  }

  /** `patch: undefined` keeps the checkpoint there is. */
  private undone(output: string): {
    output: string;
    patch: Uint8Array | undefined;
    files: ReadonlyArray<KeptFile>;
  } {
    return { output, patch: undefined, files: this.kept };
  }

  private conversationFiles() {
    if (!this.config.files)
      throw new Error(`Workspace ${this.config.id} has no conversation files.`);
    return this.config.files;
  }

  /** Write a stored file into the sandbox. Tells whether it must be kept outside the patch. */
  private async place({ path, file }: KeptFile): Promise<boolean> {
    const { store, thread } = this.conversationFiles();
    const step = async (params: { script: string; stdin?: Uint8Array }) => {
      const result = await this.run({ ...params, args: [path] });
      if (result.code !== 0) throw new Error(`Cannot write ${path}: ${text(result.stdout)}`);
    };
    await step({ script: '{ mkdir -p "$(dirname "$1")" && : > "$1.part"; } 2>&1' });
    for await (const piece of store.read({ namespaceId: thread.namespaceId, file })) {
      await step({ script: 'cat 2>&1 >> "$1.part"', stdin: piece });
    }
    await step({ script: 'mv -f "$1.part" "$1" 2>&1' });
    return this.settle(path);
  }

  /** Mark a file as equal to the stored one, when the patch will not hold it. */
  private async settle(path: string): Promise<boolean> {
    const { code } = await this.run({ script: SETTLE, args: [path, String(this.largeBytes)] });
    return code === 0;
  }

  /** The bytes of a file in the sandbox. */
  private async *pieces(params: { path: string; size: number }): AsyncGenerator<Uint8Array> {
    const { path, size } = params;
    for (let sent = 0, i = 0; sent < size; i++) {
      const { code, stdout } = await this.run({
        script: `dd if="$1" bs=${PIECE_BYTES} skip="$2" count=1 2>/dev/null`,
        args: [path, String(i)],
      });
      if (code !== 0 || stdout.byteLength !== Math.min(PIECE_BYTES, size - sent)) {
        throw new FileChangedError(path);
      }
      sent += stdout.byteLength;
      yield stdout;
    }
  }

  private get largeBytes(): number {
    return this.config.largeFileBytes ?? DEFAULT_LARGE_FILE_BYTES;
  }

  /** Which files the patch leaves out: those that are stored elsewhere, and those that are not. */
  private async largeFiles(added: KeptFile | undefined): Promise<{
    readonly paths: ReadonlyArray<string>;
    readonly kept: ReadonlyArray<KeptFile>;
    readonly lost: ReadonlyArray<{ readonly path: string; readonly size: number }>;
    /** Folders with a git repository of their own. */
    readonly repositories: ReadonlyArray<string>;
  }> {
    const known = new Map(this.kept.map((entry) => [entry.path, entry]));
    if (added) {
      const path = this.relative(added.path);
      known.set(path, { ...added, path });
    }
    const { stdout } = await this.run({
      script: LARGE_FILES,
      args: [String(this.largeBytes), ...known.keys()],
    });
    const found = { same: new Map<string, number>(), large: new Map<string, number>() };
    const repositories: string[] = [];
    for (const line of text(stdout).split("\n")) {
      const repository = /^repository (.+)\/$/.exec(line);
      if (repository) repositories.push(repository[1]!);
      const match = /^(same|large) (\d+) (?:\.\/)?(.+)$/.exec(line);
      if (match) found[match[1] as "same" | "large"].set(match[3]!, Number(match[2]));
    }
    const kept = [...known.values()].filter(({ path, file }) => found.same.get(path) === file.size);
    const stored = new Set(kept.map(({ path }) => path));
    const lost = [...found.large].flatMap(([path, size]) =>
      stored.has(path) ? [] : [{ path, size }],
    );
    const paths = [...stored, ...lost.map(({ path }) => path), ...repositories];
    return { kept, lost, repositories, paths };
  }

  /** The way git writes a path, whichever way the model wrote it. */
  private relative(path: string): string {
    const clean = posix.normalize(path);
    const root = `${posix.normalize(this.directory)}/`;
    return clean.startsWith(root) ? clean.slice(root.length) : clean;
  }

  private repositoryWarning(repositories: ReadonlyArray<string>): string {
    const news = repositories.filter((path) => !this.warned.has(path));
    if (news.length === 0) return "";
    for (const path of news) this.warned.add(path);
    return (
      `\nNot kept, because it has a git repository of its own: ${news.join(", ")}. ` +
      "It is lost when the sandbox ends with your turn. To keep the files, delete the .git folder in it."
    );
  }

  private warning(lost: ReadonlyArray<{ readonly path: string; readonly size: number }>): string {
    const news = lost.filter(({ path }) => !this.warned.has(path));
    if (news.length === 0) return "";
    for (const { path } of news) this.warned.add(path);
    const list = news.slice(0, 10).map(({ path, size }) => `${path} (${formatBytes(size)})`);
    const more = news.length > list.length ? ` and ${news.length - list.length} more` : "";
    return (
      `\nToo large to keep with the sandbox: ${list.join(", ")}${more}. ` +
      "The sandbox ends with your turn. Save what you still need as a file of the conversation."
    );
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
    this.kept = record.files;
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
git reset -q --hard "$1" && git clean -ffdq && { [ "$2" -eq 0 ] || git apply --binary --whitespace=nowarn -; }`,
      args: [record.baseCommit, String(patch.byteLength)],
      stdin: patch,
    });
    if (result.code !== 0) return false;
    this.warned.clear();
    for (const kept of record.files) await this.place(kept);
    await this.run({ script: `: > ${READY}` });
    this.config.onEvent?.({ type: "restored" });
    return true;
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

/** The file is not what it was when reading it began. */
class FileChangedError extends Error {
  constructor(path: string) {
    super(`${path} changed while it was read.`);
  }
}

const WRITE = `{ mkdir -p "$(dirname "$1")" && cat > "$1"; } 2>&1 && echo "Wrote $1."`;

const SIZE = `[ -f "$1" ] || exit 44; ls -lnd -- "$1" | awk '{ print $5 }'`;

/**
 * A stored file gets an old, fixed time, so that any later change shows. Only
 * files that the patch leaves out are marked: larger than `$2`, or ignored.
 */
const OLD = "200001010000";
const SETTLE = `git check-ignore -q -- "$1" || [ "$(ls -lnd -- "$1" | awk '{ print $5 }')" -gt "$2" ] || exit 1
touch -t ${OLD} -- "$1"`;

/**
 * `large SIZE PATH` for new files over `$1` bytes, `same SIZE PATH` for the other
 * arguments that did not change, and `repository PATH/` for each repository
 * inside this one: git lists it as a folder and does not look into it.
 */
const LARGE_FILES = `limit=$1; shift; touch -t ${OLD}.30 .git/promin-old
size() { ls -lnd -- "$1" | awk '{ print $5 }'; }
for f do [ -f "$f" ] && [ ! "$f" -nt .git/promin-old ] && echo "same $(size "$f") $f"; done
git ls-files -o -z --exclude-standard | tr '\\0' '\\n' | sed -n '/\\/$/s/^/repository /p'
git ls-files -o -z --exclude-standard | xargs -0 sh -c '[ $# -gt 0 ] || exit 0
for f do set -- "$@" "./$f"; shift; done
find "$@" -prune -type f -size +"$0"c' "$limit" | while IFS= read -r f; do echo "large $(size "$f") $f"; done`;

/**
 * All changes since the base commit `$1`, new and committed files too, but not
 * the files that follow it (git refuses to exclude one it ignores); the
 * model's index stays as it is. The copy keeps the time of the index: git
 * needs it to notice an edit made in the second the index was written.
 */
const DIFF = `index=$(mktemp) && cp -p .git/index "$index" && export GIT_INDEX_FILE="$index" &&
base=$1 && shift && for f do shift; git check-ignore -q -- "$f" || set -- "$@" ":(exclude,literal)$f"; done
git add -A -- . "$@" && git diff --cached --binary --full-index "$base"
code=$?; rm -f "$index"; exit "$code"`;

const STATUS = `echo "changed files:"; { git diff --name-status "$1"; git ls-files -o --exclude-standard | sed 's/^/new  /'; } | head -100
echo "disk:"; df -h . | tail -1
[ ! -f /sys/fs/cgroup/memory.max ] || echo "memory: $(cat /sys/fs/cgroup/memory.current) of $(cat /sys/fs/cgroup/memory.max) bytes used"`;

function text(bytes: Uint8Array): string {
  return new TextDecoder().decode(bytes);
}
