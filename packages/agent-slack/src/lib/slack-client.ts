import { SystemWallClock, type WallClock } from "@promin/workflow";

const DEFAULT_TIMEOUT_MS = 15_000;
const DEFAULT_MAX_RATE_LIMIT_WAITS = 3;
const FILE_TIMEOUT_MS = 10 * 60 * 1000;
/** Methods that do not read a JSON body. */
const FORM_ONLY = /^(conversations\.replies|files\.)/;

/** Slack answered, and refused the call. `code` is Slack's own error string. */
export class SlackApiError extends Error {
  override readonly name = "SlackApiError";
  constructor(
    readonly method: string,
    readonly code: string,
  ) {
    super(`Slack ${method} failed: ${code}`);
  }
}

export type SlackFetch = (url: string, init: RequestInit) => Promise<Response>;

export interface SlackClientConfig {
  /** Bot token (`xoxb-`), or an app-level token (`xapp-`) for `apps.connections.open`. */
  readonly token: string | (() => Promise<string>);
  readonly baseUrl?: string;
  readonly timeoutMs?: number;
  /** How often one call waits out a rate limit before it fails. Default 3. */
  readonly maxRateLimitWaits?: number;
  readonly fetch?: SlackFetch;
  readonly clock?: WallClock;
}

export type SlackBlock = Readonly<Record<string, unknown>> & { readonly type: string };

/** One conversation with the agent. */
export interface SlackThread {
  readonly channel: string;
  readonly threadTs: string;
}

/** `suspended` means the agent waits for a person: a question or an approval. */
export type SlackSessionStatus = "processing" | "active" | "suspended" | "closed";

/**
 * The few Slack Web API calls an agent needs.
 *
 * A call is repeated only after a rate limit, when Slack says it did not run.
 * After a lost connection it may have run, so repeating it is the caller's choice.
 */
export class SlackClient {
  private readonly config: SlackClientConfig;
  private readonly clock: WallClock;

  constructor(config: SlackClientConfig) {
    this.config = config;
    this.clock = config.clock ?? SystemWallClock;
  }

  async call(params: {
    readonly method: string;
    readonly body?: Readonly<Record<string, unknown>>;
  }): Promise<Readonly<Record<string, unknown>>> {
    const waits = this.config.maxRateLimitWaits ?? DEFAULT_MAX_RATE_LIMIT_WAITS;
    for (let attempt = 0; ; attempt++) {
      const response = await this.request(params);
      if (response.status === 429 && attempt < waits) {
        const seconds = Number(response.headers.get("retry-after") ?? "1");
        await this.sleep((Number.isFinite(seconds) ? Math.max(1, seconds) : 1) * 1000);
        continue;
      }
      if (!response.ok) throw new SlackApiError(params.method, `http_${response.status}`);
      const result: unknown = await response.json();
      if (!isRecord(result) || result["ok"] !== true) {
        const code = isRecord(result) ? result["error"] : undefined;
        throw new SlackApiError(params.method, typeof code === "string" ? code : "invalid_reply");
      }
      return result;
    }
  }

  async postMessage(params: {
    readonly thread: SlackThread;
    /** Shown in notifications, and where blocks cannot be drawn. */
    readonly text: string;
    readonly blocks?: ReadonlyArray<SlackBlock>;
  }): Promise<{ readonly ts: string }> {
    const result = await this.call({
      method: "chat.postMessage",
      body: {
        channel: params.thread.channel,
        thread_ts: params.thread.threadTs,
        text: params.text,
        ...(params.blocks && { blocks: params.blocks }),
      },
    });
    const ts = result["ts"];
    if (typeof ts !== "string") throw new SlackApiError("chat.postMessage", "missing_ts");
    return { ts };
  }

  async updateMessage(params: {
    readonly channel: string;
    readonly ts: string;
    readonly text: string;
    readonly blocks?: ReadonlyArray<SlackBlock>;
  }): Promise<void> {
    await this.call({ method: "chat.update", body: { ...params } });
  }

  /** While `processing`, Slack shows that the agent works, with a Stop button. */
  async setSessionStatus(params: {
    readonly thread: SlackThread;
    readonly status: SlackSessionStatus;
    /** Used only when this call creates the session. */
    readonly title?: string;
  }): Promise<void> {
    await this.call({
      method: "agents.sessions.setStatus",
      body: {
        channel_id: params.thread.channel,
        thread_ts: params.thread.threadTs,
        status: params.status,
        ...(params.title && { title: params.title.slice(0, 200) }),
      },
    });
  }

  /** The content of a file somebody shared (`url_private_download`). Needs `files:read`. */
  async downloadFile(params: {
    readonly url: string;
    readonly signal?: AbortSignal;
  }): Promise<AsyncIterable<Uint8Array>> {
    const { baseUrl = "https://slack.com/api" } = this.config;
    const { protocol, hostname, origin } = new URL(params.url);
    const slack = protocol === "https:" && /(^|\.)slack\.com$/.test(hostname);
    if (!slack && origin !== new URL(baseUrl).origin) {
      // The request carries the bot's token.
      throw new SlackApiError("file download", "not_a_slack_url");
    }
    const limit = AbortSignal.timeout(FILE_TIMEOUT_MS);
    const response = await (this.config.fetch ?? fetch)(params.url, {
      headers: { authorization: `Bearer ${await this.token()}` },
      redirect: "error",
      signal: params.signal ? AbortSignal.any([params.signal, limit]) : limit,
    });
    if (!response.ok) throw new SlackApiError("file download", `http_${response.status}`);
    // Without the scope Slack answers with its sign-in page.
    if (response.headers.get("x-slack-failure") || !response.body) {
      throw new SlackApiError("file download", "no_access");
    }
    return response.body as unknown as AsyncIterable<Uint8Array>;
  }

  /** Post a file into a thread. Needs `files:write`. */
  async uploadFile(params: {
    readonly thread: SlackThread;
    readonly name: string;
    readonly content: Blob;
    readonly comment?: string;
    readonly signal?: AbortSignal;
  }): Promise<void> {
    const { thread, name, content, comment, signal } = params;
    const started = await this.call({
      method: "files.getUploadURLExternal",
      body: { filename: name, length: content.size },
    });
    const { upload_url: url, file_id: id } = started;
    if (typeof url !== "string" || typeof id !== "string") {
      throw new SlackApiError("files.getUploadURLExternal", "invalid_reply");
    }
    const limit = AbortSignal.timeout(FILE_TIMEOUT_MS);
    const sent = await (this.config.fetch ?? fetch)(url, {
      method: "POST",
      body: content,
      signal: signal ? AbortSignal.any([signal, limit]) : limit,
    });
    if (!sent.ok) throw new SlackApiError("file upload", `http_${sent.status}`);
    await this.call({
      method: "files.completeUploadExternal",
      body: {
        files: [{ id, title: name }],
        channel_id: thread.channel,
        thread_ts: thread.threadTs,
        ...(comment && { initial_comment: comment }),
      },
    });
  }

  private async token(): Promise<string> {
    const { token } = this.config;
    return typeof token === "string" ? token : token();
  }

  private async request(params: {
    readonly method: string;
    readonly body?: Readonly<Record<string, unknown>>;
  }): Promise<Response> {
    const { baseUrl = "https://slack.com/api", timeoutMs = DEFAULT_TIMEOUT_MS } = this.config;
    const { method, body = {} } = params;
    const form = FORM_ONLY.test(method);
    const controller = new AbortController();
    const timer = this.clock.setTimeout(
      () => controller.abort(new Error(`Slack ${params.method} timed out after ${timeoutMs}ms`)),
      timeoutMs,
    );
    try {
      const response = await (this.config.fetch ?? fetch)(`${baseUrl}/${params.method}`, {
        method: "POST",
        headers: {
          authorization: `Bearer ${await this.token()}`,
          "content-type": form
            ? "application/x-www-form-urlencoded"
            : "application/json; charset=utf-8",
        },
        body: form ? encodeForm(body) : JSON.stringify(body),
        signal: controller.signal,
      });
      // Read it here, so the time limit covers the body too.
      return new Response(await response.text(), response);
    } finally {
      timer.clear();
    }
  }

  private sleep(ms: number): Promise<void> {
    return new Promise((resolve) => this.clock.setTimeout(() => resolve(), ms));
  }
}

function encodeForm(body: Readonly<Record<string, unknown>>): string {
  const fields = Object.entries(body).map(([key, value]): [string, string] => [
    key,
    typeof value === "object" ? JSON.stringify(value) : String(value),
  ]);
  return new URLSearchParams(fields).toString();
}

export function isRecord(value: unknown): value is Readonly<Record<string, unknown>> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}
