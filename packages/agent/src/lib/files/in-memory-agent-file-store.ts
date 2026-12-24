import type { AgentFile, AgentFileStore, FileThread } from "./types.ts";

/** Single-process store for tests and local runs. */
export class InMemoryAgentFileStore implements AgentFileStore {
  private readonly threads = new Map<string, Map<string, AgentFile>>();

  async put(params: { thread: FileThread; file: AgentFile }): Promise<void> {
    const key = keyOf(params.thread);
    const files = this.threads.get(key) ?? new Map<string, AgentFile>();
    this.threads.set(key, files.set(params.file.name, params.file));
  }

  async get(params: { thread: FileThread; name: string }): Promise<AgentFile | null> {
    return this.threads.get(keyOf(params.thread))?.get(params.name) ?? null;
  }

  async list(params: { thread: FileThread }): Promise<ReadonlyArray<AgentFile>> {
    const files = [...(this.threads.get(keyOf(params.thread))?.values() ?? [])];
    return files.sort((a, b) => (a.name < b.name ? -1 : 1));
  }

  async deleteThread(params: { thread: FileThread }): Promise<void> {
    this.threads.delete(keyOf(params.thread));
  }
}

function keyOf(thread: FileThread): string {
  return JSON.stringify([thread.namespaceId, thread.threadId]);
}
