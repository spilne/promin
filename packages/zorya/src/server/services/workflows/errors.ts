export class UnknownWorkflowError extends Error {
  override readonly name = "UnknownWorkflowError";
  constructor(public readonly workflowName: string) {
    super(`Unknown workflow "${workflowName}" — no layer in the chain accepted it`);
  }
}

/**
 * A trigger asked for a version of a workflow that no live worker (or
 * in-process definition) can run. Nothing was created.
 */
export class UnknownWorkflowVersionError extends Error {
  override readonly name = "UnknownWorkflowVersionError";
  readonly workflowName: string;
  readonly version: string;
  readonly available: readonly string[];
  constructor(params: { workflowName: string; version: string; available: readonly string[] }) {
    super(
      `Unknown version "${params.version}" of workflow "${params.workflowName}"` +
        (params.available.length > 0
          ? ` — available: ${params.available.join(", ")}`
          : " — no versioned definition is available"),
    );
    this.workflowName = params.workflowName;
    this.version = params.version;
    this.available = params.available;
  }
}

/**
 * A queued start no live worker has served for a while: no worker
 * advertises its workflow at its version (the last one left, or it was
 * never deployed). Reported by the maintenance sweep; the start stays
 * queued and runs once a serving worker appears.
 */
export class UnservedStartError extends Error {
  override readonly name = "UnservedStartError";
  readonly workflowName: string;
  readonly version?: string;
  constructor(params: { workflowName: string; version?: string; forMs: number }) {
    super(
      `No live worker serves workflow "${params.workflowName}"` +
        (params.version !== undefined ? ` version "${params.version}"` : "") +
        `; its start has waited ${Math.round(params.forMs / 1000)}s`,
    );
    this.workflowName = params.workflowName;
    if (params.version !== undefined) this.version = params.version;
  }
}

/**
 * Resume refused: the run was cancelled. A cancelled run stays cancelled;
 * start a fresh run (`rerun`) to run it again.
 */
export class RunCancelledError extends Error {
  override readonly name = "RunCancelledError";
  readonly workflowId: string;
  constructor(workflowId: string) {
    super(`Run "${workflowId}" was cancelled; rerun it to start it again`);
    this.workflowId = workflowId;
  }
}

/**
 * A trigger named a `workflowId` that already belongs to a run of a
 * different workflow. The existing run is left untouched.
 */
export class WorkflowIdConflictError extends Error {
  override readonly name = "WorkflowIdConflictError";
  readonly workflowId: string;
  readonly existingWorkflowName: string;
  readonly requestedWorkflowName: string;
  constructor(params: {
    workflowId: string;
    existingWorkflowName: string;
    requestedWorkflowName: string;
  }) {
    super(
      `Workflow id "${params.workflowId}" already belongs to a run of "${params.existingWorkflowName}", ` +
        `not "${params.requestedWorkflowName}"`,
    );
    this.workflowId = params.workflowId;
    this.existingWorkflowName = params.existingWorkflowName;
    this.requestedWorkflowName = params.requestedWorkflowName;
  }
}

/**
 * A worker asked to start a run of a workflow (or version) it does not
 * advertise: no worker could be relied on to resume it.
 */
export class WorkflowNotAdvertisedError extends Error {
  override readonly name = "WorkflowNotAdvertisedError";
  constructor(params: { workerId: string; workflowName: string; version?: string }) {
    super(
      `worker "${params.workerId}" does not advertise workflow "${params.workflowName}"` +
        (params.version !== undefined ? ` version "${params.version}"` : ""),
    );
  }
}

/** The security policy refused a run's starter. */
export class RunStartRefusedError extends Error {
  override readonly name = "RunStartRefusedError";
  constructor(workflowId: string) {
    super(`starting run "${workflowId}" was refused by the security policy`);
  }
}
