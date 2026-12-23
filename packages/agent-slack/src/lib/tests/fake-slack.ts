import type { WallClock } from "@promin/workflow";
import { SlackClient } from "../slack-client.ts";

export interface SlackCall {
  readonly method: string;
  readonly body: Record<string, unknown>;
}

/** A Slack that records calls; `reply` answers them, `{ ok: true, ts }` by default. */
export function fakeSlack(params: {
  readonly clock?: WallClock;
  readonly reply?: (call: SlackCall) => Response | Promise<Response> | undefined;
}) {
  const calls: SlackCall[] = [];
  const client = new SlackClient({
    token: "xoxb-test",
    ...(params.clock && { clock: params.clock }),
    fetch: async (url, init) => {
      const call = {
        method: url.split("/").at(-1)!,
        body: JSON.parse(String(init.body)) as Record<string, unknown>,
      };
      calls.push(call);
      return (await params.reply?.(call)) ?? Response.json({ ok: true, ts: `ts-${calls.length}` });
    },
  });
  const of = (method: string) => calls.filter((call) => call.method === method);
  return { client, calls, of };
}

/** Let pending promises run until `done`, without sleeping. */
export async function settle(done: () => boolean): Promise<void> {
  for (let i = 0; i < 1000 && !done(); i++) await new Promise((r) => setTimeout(r, 0));
  if (!done()) throw new Error("condition was never met");
}
