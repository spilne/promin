import type { KeptFile, WorkspaceRecord, WorkspaceStore } from "./types.ts";

/** Single-process store for tests and local runs. */
export class InMemoryWorkspaceStore implements WorkspaceStore {
  private readonly records = new Map<string, WorkspaceRecord>();
  private readonly outputs = new Map<string, Map<string, string>>();

  async create(params: {
    id: string;
    image: string;
    baseCommit: string;
    checkpoint?: string | null;
    files?: ReadonlyArray<KeptFile>;
  }): Promise<void> {
    if (this.records.has(params.id)) return;
    const { checkpoint = null, files = [] } = params;
    this.records.set(params.id, { ...params, checkpoint, files, epoch: 0, inflight: null });
    this.outputs.set(params.id, new Map());
  }

  async get(params: { id: string }): Promise<WorkspaceRecord | null> {
    return this.records.get(params.id) ?? null;
  }

  async claim(params: { id: string; epoch: number }): Promise<WorkspaceRecord | null> {
    const record = this.records.get(params.id);
    if (!record || record.epoch > params.epoch) return null;
    const claimed = { ...record, epoch: params.epoch };
    this.records.set(params.id, claimed);
    return claimed;
  }

  async getOutput(params: { id: string; callId: string }): Promise<string | null> {
    return this.outputs.get(params.id)?.get(params.callId) ?? null;
  }

  async begin(params: { id: string; epoch: number; callId: string }): Promise<boolean> {
    return this.update({ ...params, change: { inflight: params.callId } });
  }

  async finish(params: {
    id: string;
    epoch: number;
    callId: string;
    output: string;
    checkpoint: string | null;
    files: ReadonlyArray<KeptFile>;
  }): Promise<boolean> {
    const change = { inflight: null, checkpoint: params.checkpoint, files: params.files };
    if (!this.update({ ...params, change })) return false;
    this.outputs.get(params.id)?.set(params.callId, params.output);
    return true;
  }

  async delete(params: { id: string }): Promise<void> {
    this.records.delete(params.id);
    this.outputs.delete(params.id);
  }

  private update(params: { id: string; epoch: number; change: Partial<WorkspaceRecord> }): boolean {
    const record = this.records.get(params.id);
    if (!record || record.epoch !== params.epoch) return false;
    this.records.set(params.id, { ...record, ...params.change });
    return true;
  }
}
