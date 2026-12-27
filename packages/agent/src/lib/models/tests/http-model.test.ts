import { afterEach, describe, expect, it } from "bun:test";
import { JobFailedError } from "../../jobs/types.ts";
import { createHttpModel, type HttpModelConfig } from "../http-model.ts";
import type { ModelOutput, ModelRunContext } from "../model-catalog.ts";

interface Seen {
  readonly path: string;
  readonly headers: Headers;
  readonly body: Record<string, unknown> | null;
}
const servers: Array<{ stop: (now: boolean) => unknown }> = [];
afterEach(() => void servers.splice(0).forEach((server) => server.stop(true)));

function serve(answer: (seen: Seen, base: string) => Response) {
  const seen: Seen[] = [];
  const server = Bun.serve({
    port: 0,
    hostname: "127.0.0.1",
    fetch: async (request) => {
      const { pathname, origin } = new URL(request.url);
      const text = await request.text();
      const body = text ? (JSON.parse(text) as Record<string, unknown>) : null;
      seen.push({ path: pathname, headers: request.headers, body });
      return answer(seen.at(-1)!, origin);
    },
  });
  servers.push(server);
  return { seen, base: `http://127.0.0.1:${server.port}` };
}

const context: ModelRunContext = {
  signal: new AbortController().signal,
  idempotencyKey: "job-1",
  readFile: async (name) => ({
    file: { name, mediaType: "image/png", size: 3, chunks: [] },
    content: (async function* () {
      yield Buffer.from("png");
    })(),
  }),
};

function model(base: string, change: Partial<HttpModelConfig> = {}, trusted = true) {
  return createHttpModel({
    config: {
      name: "clips",
      does: "Makes clips.",
      cost: { usd: 0.1, perUnit: { seconds: 0.5 } },
      input: {
        type: "object",
        properties: { image: { type: "string" }, seconds: { type: "number", maximum: 10 } },
        required: ["seconds"],
      },
      request: {
        url: `${base}/jobs`,
        secret: "KEY",
        body: { version: "v1" },
        inputField: "input",
        fileFields: ["image"],
      },
      poll: {
        url: `${base}/jobs/{id}`,
        status: "state",
        done: ["ok"],
        failed: ["bad"],
        error: "why",
      },
      output: { files: "out.url", fileName: "clip.mp4", costUsd: "cost" },
      ...change,
    },
    secret: async (name) => `secret-of-${name}`,
    ...(trusted && { outboundPolicy: { allowPrivateNetworks: true } }),
  });
}
const failure = (work: Promise<unknown>) => work.catch((error: unknown) => error);
async function bytesOf(output: ModelOutput) {
  const pieces = await Array.fromAsync(output.files![0]!.content);
  return Buffer.concat(pieces).toString();
}

describe("createHttpModel", () => {
  it("starts, polls and downloads, and sends the secret only to the API", async () => {
    let polls = 0;
    const { seen, base } = serve(({ path }, origin) => {
      if (path === "/jobs") return Response.json({ id: "a/b" });
      if (path === "/file") return new Response("video");
      const done = ++polls > 1;
      const reply = done
        ? { state: "ok", out: { url: `${origin}/file` }, cost: 0.7 }
        : { state: "" };
      return Response.json(reply);
    });
    const clips = model(base);
    const started = await clips.start({ seconds: 4, image: "cat.png" }, context);
    const { ticket } = started as { ticket: string };
    expect(await clips.check!(ticket, context)).toBeNull();
    const output = (await clips.check!(ticket, context))!;
    expect(output.costUsd).toBe(0.7);
    expect(await bytesOf(output)).toBe("video");
    expect(seen.map(({ path }) => path)).toEqual(["/jobs", "/jobs/a%2Fb", "/jobs/a%2Fb", "/file"]);
    expect(seen[0]!.body).toEqual({
      version: "v1",
      input: { seconds: 4, image: "data:image/png;base64,cG5n" },
    });
    expect(seen[1]!.headers.get("authorization")).toBe("Bearer secret-of-KEY");
    expect(seen[3]!.headers.get("authorization")).toBeNull();
  });

  it("checks the input and computes the most it may cost", () => {
    const clips = model("http://127.0.0.1:1");
    expect(clips.input.safeParse({ seconds: 11 }).success).toBe(false);
    const maxCost = clips.maxCostUsd as (input: unknown) => number;
    expect(maxCost({ seconds: 4 })).toBeCloseTo(2.1);
    for (const seconds of [undefined, "4", -1, Number.NaN]) {
      expect(() => maxCost({ seconds })).toThrow("needs a number in seconds");
    }
  });

  it("tells a refusal from an unknown end", async () => {
    let status = 422;
    const { base } = serve(() => new Response("no such size", { status }));
    const clips = model(base);
    const refused = await failure(clips.start({ seconds: 1 }, context));
    expect(refused).toBeInstanceOf(JobFailedError);
    expect(String(refused)).toContain("no such size");
    for (status of [408, 409, 502]) {
      const unknown = await failure(clips.start({ seconds: 1 }, context));
      expect(unknown).not.toBeInstanceOf(JobFailedError);
    }
  });

  it("reports a failed run", async () => {
    const { base } = serve(() => Response.json({ state: "bad", why: "unsafe prompt" }));
    const failed = await failure(model(base).check!(`${base}/jobs/1`, context));
    expect(failed).toBeInstanceOf(JobFailedError);
    expect(String(failed)).toContain("unsafe prompt");
  });

  it("reads an answer that comes at once", async () => {
    const file = Buffer.from("png").toString("base64");
    const { seen, base } = serve(() => Response.json({ data: [{ b64: file }], said: "here" }));
    const image = model(base, {
      request: { url: `${base}/images`, idempotencyHeader: "Idempotency-Key" },
      poll: undefined,
      output: { files: "data.0.b64", text: "said", fileName: "a.png" },
    });
    expect(image.repeatable).toBe(true);
    const started = await image.start({ seconds: 1 }, context);
    const { output } = started as { output: ModelOutput };
    expect(output.text).toBe("here");
    expect(await bytesOf(output)).toBe("png");
    expect(seen[0]!.headers.get("idempotency-key")).toBe("job-1");
    expect(seen[0]!.body).toEqual({ seconds: 1 });
  });

  it("does not follow a reply into the private network, or poll elsewhere", async () => {
    const { seen, base } = serve((_, origin) =>
      Response.json({ state: "ok", out: { url: `${origin}/metadata` } }),
    );
    await expect(model(base, {}, false).check!(`${base}/jobs/1`, context)).rejects.toThrow();
    expect(seen.map(({ path }) => path)).toEqual(["/jobs/1"]);
    const poll = { url: "https://evil.example/{id}", status: "s", done: ["d"], failed: ["f"] };
    expect(() => model(base, { poll })).toThrow("same host");
  });

  it("takes only the input it describes, and keeps what the operator fixed", async () => {
    const { seen, base } = serve(() => Response.json({ said: "ok" }));
    const request = { url: `${base}/images`, body: { n: 1, quality: "low" } };
    const image = model(base, { request, poll: undefined, output: { text: "said" } });
    expect(image.input.safeParse({ seconds: 2 }).success).toBe(true);
    expect(image.input.safeParse({ seconds: 2, n: 50 }).success).toBe(false);
    await image.start({ seconds: 2, n: 50 }, context);
    expect(seen[0]!.body).toMatchObject({ n: 1, quality: "low", seconds: 2 });
    const both = { ...request, body: { seconds: 1 } };
    expect(() => model(base, { request: both })).toThrow("seconds");
  });

  it("does not take a missing cost for a free run", async () => {
    let cost: unknown = null;
    const { base } = serve(() => Response.json({ said: "ok", cost }));
    const change = { poll: undefined, output: { text: "said", costUsd: "cost" } };
    const costOf = async () =>
      ((await model(base, change).start({ seconds: 1 }, context)) as { output: ModelOutput }).output
        .costUsd;
    for (cost of [null, "", " ", true, [], "free", -1]) expect(await costOf()).toBeUndefined();
    cost = "0.25";
    expect(await costOf()).toBe(0.25);
    cost = 0;
    expect(await costOf()).toBe(0);
  });
});
