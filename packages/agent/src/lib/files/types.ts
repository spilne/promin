/** The conversation a file belongs to. */
export interface FileThread {
  readonly namespaceId: string;
  readonly threadId: string;
}

/** A file of a thread. Its bytes are blobs, in pieces, so a large one is never whole in memory. */
export interface AgentFile {
  /** Unique within the thread; how the model and people refer to it. */
  readonly name: string;
  readonly mediaType: string;
  /** Bytes. */
  readonly size: number;
  /** Refs of the pieces, in order, in the blob scope of the namespace. */
  readonly chunks: ReadonlyArray<string>;
}

/**
 * Which files a thread has. A thread sees only its own: a name that another
 * thread uses means nothing here.
 */
export interface AgentFileStore {
  /** Adds the file, or replaces the one with its name. */
  put(params: { readonly thread: FileThread; readonly file: AgentFile }): Promise<void>;
  get(params: { readonly thread: FileThread; readonly name: string }): Promise<AgentFile | null>;
  /** By name. */
  list(params: { readonly thread: FileThread }): Promise<ReadonlyArray<AgentFile>>;
  /** Forgets all files of a thread. Their blobs stay: others may hold the same bytes. */
  deleteThread(params: { readonly thread: FileThread }): Promise<void>;
}
