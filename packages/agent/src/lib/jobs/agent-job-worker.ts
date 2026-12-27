import { SystemWallClock, type WallClock } from "@promin/workflow";
import {
  JobFailedError,
  JobLostError,
  type AgentJob,
  type AgentJobHandler,
  type AgentJobStore,
} from "./types.ts";

const DEFAULT_LEASE_MS = 60_000;
const DEFAULT_POLL_MS = 1_000;
const DEFAULT_MAX_ATTEMPTS = 5;
/** Lets a tool that waits for a short job take its result first. */
const REPORT_AFTER_MS = 3_000;
const MAX_RETRY_DELAY_MS = 60_000;

export interface AgentJobWorkerConfig {
  readonly store: AgentJobStore;
  /** Runs the jobs of this namespace only: another agent's worker has other handlers. */
  readonly namespaceId: string;
  readonly handlers: ReadonlyArray<AgentJobHandler>;
  /**
   * Tell the thread that a job ended, usually by putting a message in its
   * inbox. Called again until it returns once, so make it idempotent per job.
   */
  readonly report: (job: AgentJob) => Promise<void>;
  /** Jobs this worker runs at the same time. Default 4. */
  readonly concurrency?: number;
  /** Another worker takes over this long after one died. Default 1 minute. */
  readonly leaseMs?: number;
  /** Starts of a job after which an error, or the loss of its worker, fails it. Default 5. */
  readonly maxAttempts?: number;
  readonly pollMs?: number;
  readonly onError?: (params: { readonly error: unknown; readonly job?: AgentJob }) => void;
  readonly clock?: WallClock;
}

/**
 * Runs background jobs. Any number of workers can share a store: each job
 * has one owner at a time, and a lost worker's job goes to another one.
 */
export class AgentJobWorker {
  private readonly config: AgentJobWorkerConfig;
  private readonly clock: WallClock;
  private readonly handlers: ReadonlyMap<string, AgentJobHandler>;
  private readonly running = new Map<Promise<void>, AbortController>();
  private stopped = true;
  private wake: () => void = () => {};
  private loop: Promise<void> = Promise.resolve();

  constructor(config: AgentJobWorkerConfig) {
    this.config = config;
    this.clock = config.clock ?? SystemWallClock;
    this.handlers = new Map(config.handlers.map((handler) => [handler.kind, handler]));
  }

  start(): void {
    if (!this.stopped) return;
    this.stopped = false;
    this.loop = this.poll();
  }

  /** Let go of the running jobs; other workers continue them from their saved state. */
  async stop(): Promise<void> {
    this.stopped = true;
    this.wake();
    await this.loop;
    for (const controller of this.running.values()) controller.abort(new WorkerStopped());
    await Promise.all(this.running.keys());
  }

  private async poll(): Promise<void> {
    const { store, namespaceId, concurrency = 4, leaseMs = DEFAULT_LEASE_MS } = this.config;
    const { pollMs = DEFAULT_POLL_MS, report } = this.config;
    const kinds = [...this.handlers.keys()];
    while (!this.stopped) {
      try {
        while (!this.stopped && this.running.size < concurrency) {
          const job = await store.claim({ namespaceId, kinds, leaseMs });
          if (!job) break;
          const controller = new AbortController();
          const work = this.work({ job, controller })
            .catch((error: unknown) => this.config.onError?.({ error, job }))
            .finally(() => {
              this.running.delete(work);
              this.wake();
            });
          this.running.set(work, controller);
        }
        const ended = { namespaceId, limit: 20, endedForMs: REPORT_AFTER_MS };
        for (const job of await store.unreported(ended)) {
          await report(job);
          await store.markReported({ id: job.id });
        }
      } catch (error) {
        this.config.onError?.({ error });
      }
      if (this.stopped) return;
      await new Promise<void>((resolve) => {
        const timer = this.clock.setTimeout(() => resolve(), pollMs);
        this.wake = () => {
          timer.clear();
          resolve();
        };
      });
    }
  }

  private async work(params: { job: AgentJob; controller: AbortController }): Promise<void> {
    const { job, controller } = params;
    const { store, leaseMs = DEFAULT_LEASE_MS, maxAttempts = DEFAULT_MAX_ATTEMPTS } = this.config;
    const { id, epoch } = job;
    let cancelled = job.cancelRequested;
    if (cancelled) controller.abort(new Error("The job was cancelled."));
    let renewed = this.clock.currentTimeMs();
    const renewal = this.clock.setInterval(
      () => {
        store.renew({ id, epoch, leaseMs }).then(
          (kept) => {
            renewed = this.clock.currentTimeMs();
            if (!kept) controller.abort(new JobLostError(id));
            else if (kept.cancelRequested) {
              cancelled = true;
              controller.abort(new Error("The job was cancelled."));
            }
          },
          (error: unknown) => {
            this.config.onError?.({ error, job });
            // The lease may be over: another worker can have the job by now.
            if (this.clock.currentTimeMs() - renewed >= leaseMs)
              controller.abort(new JobLostError(id));
          },
        );
      },
      Math.ceil(leaseMs / 4),
    );
    const saveState = async (state: unknown) => {
      if (!(await store.saveState({ id, epoch, state }))) {
        const lost = new JobLostError(id);
        controller.abort(lost);
        throw lost;
      }
    };
    try {
      if (job.attempts > maxAttempts) {
        const message = "It took its worker down each time it was started.";
        throw new JobFailedError({ message, costUsd: job.costUsd });
      }
      const { signal } = controller;
      const { result, costUsd = 0 } = await this.handlers
        .get(job.kind)!
        .run({ job, signal, saveState });
      await store.finish({ id, epoch, status: "done", result, costUsd });
    } catch (error) {
      const reason: unknown = controller.signal.reason;
      if (error instanceof JobLostError || reason instanceof JobLostError) return;
      const message = error instanceof Error ? error.message : String(error);
      // Without a word from the handler, assume the most it may have spent.
      const costUsd = error instanceof JobFailedError ? error.costUsd : job.costUsd;
      if (cancelled) {
        await store.finish({ id, epoch, status: "cancelled", result: "Cancelled.", costUsd });
      } else if (reason instanceof WorkerStopped) {
        await store.release({ id, epoch, delayMs: 0, uncounted: true });
      } else if (error instanceof JobFailedError || job.attempts >= maxAttempts) {
        await store.finish({ id, epoch, status: "failed", result: message, costUsd });
      } else {
        this.config.onError?.({ error, job });
        const delayMs = Math.min(MAX_RETRY_DELAY_MS, 1_000 * 2 ** job.attempts);
        await store.release({ id, epoch, delayMs });
      }
    } finally {
      renewal.clear();
    }
  }
}

class WorkerStopped extends Error {
  constructor() {
    super("The worker shuts down.");
  }
}
