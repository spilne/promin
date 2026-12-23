/** What survives a lost worker and a lost sandbox. */
export interface WorkspaceRecord {
  readonly id: string;
  /** Image that holds the repository. Fixed when the workspace is created. */
  readonly image: string;
  /** Commit the checkpoint applies to; the image must contain it. */
  readonly baseCommit: string;
  /** The owner's fencing token. */
  readonly epoch: number;
  /** Blob with the patch of everything changed since `baseCommit`. */
  readonly checkpoint: string | null;
  /** A call that started and has no recorded output. */
  readonly inflight: string | null;
}

/**
 * Durable state of coding workspaces.
 *
 * Every write carries the owner's epoch and is refused (`false`) once a
 * higher epoch claimed the workspace, in the same statement that writes.
 */
export interface WorkspaceStore {
  /** Creates the workspace, or leaves an existing one as it is. */
  create(params: {
    readonly id: string;
    readonly image: string;
    readonly baseCommit: string;
  }): Promise<void>;
  get(params: { readonly id: string }): Promise<WorkspaceRecord | null>;
  /** Become the owner, unless a higher epoch already is. */
  claim(params: { readonly id: string; readonly epoch: number }): Promise<WorkspaceRecord | null>;
  /** The recorded output of a call, if it finished. */
  getOutput(params: { readonly id: string; readonly callId: string }): Promise<string | null>;
  /** Note that a call may be changing files. */
  begin(params: {
    readonly id: string;
    readonly epoch: number;
    readonly callId: string;
  }): Promise<boolean>;
  /** Save a call's output and the checkpoint after it, together. */
  finish(params: {
    readonly id: string;
    readonly epoch: number;
    readonly callId: string;
    readonly output: string;
    readonly checkpoint: string | null;
  }): Promise<boolean>;
  delete(params: { readonly id: string }): Promise<void>;
}

export interface SandboxCommand {
  readonly id: string;
  readonly epoch: number;
  /** POSIX shell script; `args` are its `$1`, `$2`, ... */
  readonly script: string;
  readonly args?: ReadonlyArray<string>;
  readonly stdin?: Uint8Array;
}

/**
 * Runs sandboxes, one per workspace id.
 *
 * `attach`, `create` and `run` throw `StaleWorkspaceError` when a higher epoch
 * owns the sandbox. That check happens in the sandbox itself, so a worker that
 * was paused and wakes up late cannot start anything.
 */
export interface WorkspaceSandboxHost {
  /** Take over a running sandbox and end everything still running in it. `false` when there is none. */
  attach(params: { readonly id: string; readonly epoch: number }): Promise<boolean>;
  /** Start a fresh sandbox, replacing any there is. */
  create(params: {
    readonly id: string;
    readonly epoch: number;
    readonly image: string;
  }): Promise<void>;
  /**
   * Run a script to its end. Both directions are complete or the call fails.
   * Throws `SandboxLostError` when the end was not seen; it may then still run.
   */
  run(command: SandboxCommand): Promise<{ readonly code: number; readonly stdout: Uint8Array }>;
  delete(params: { readonly id: string }): Promise<void>;
}

/** Another worker owns the workspace. This one must stop its turn. */
export class StaleWorkspaceError extends Error {
  override readonly name = "StaleWorkspaceError";
  constructor(readonly workspaceId: string) {
    super(`Workspace ${workspaceId} is owned by another worker now.`);
  }
}

/** The sandbox, or the connection to it, went away. */
export class SandboxLostError extends Error {
  override readonly name = "SandboxLostError";
}
