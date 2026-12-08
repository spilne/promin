import { expect, test } from "bun:test";
import { createDataQualityHandler } from "./data-quality-server.ts";
import {
  createDataQualityAgent,
  createProfileTool,
  type CoordinatorFetch,
} from "./data-quality.ts";

test("the browser and agent start the same profile workflow", async () => {
  const starts: Array<{ url: string; body: { input?: unknown } }> = [];
  const coordinator: CoordinatorFetch = async (url, init) => {
    const body = JSON.parse(String(init?.body));
    if (url.endsWith("/api/agents/data-quality-agent/stream")) {
      const model = createDataQualityAgent();
      const profileTool = createProfileTool(coordinator);
      const decision = await model.chat({
        messages: [{ role: "user", content: body.task }],
        tools: [{ name: profileTool.name, description: profileTool.description, parameters: {} }],
      });
      const call = decision.toolCalls?.[0];
      expect(call?.name).toBe("profileDataset");
      await profileTool.execute(profileTool.parameters.parse(call?.input));
      return new Response('event: finish\ndata: {"text":"Profile queued."}\n\n', {
        headers: { "content-type": "text/event-stream" },
      });
    }
    starts.push({ url, body });
    return Response.json({ workflowId: body.workflowId }, { status: 202 });
  };
  const handler = createDataQualityHandler(coordinator);
  const profile = await handler(post("/api/profiles", { datasetId: "orders" }));
  expect(profile.status).toBe(202);
  const chat = await handler(
    post("/api/chat", { datasetId: "orders", question: "What’s wrong with this dataset?" }),
  );
  expect(chat.status).toBe(200);
  expect(chat.headers.get("content-type")).toContain("text/event-stream");
  expect(await chat.text()).toContain("Profile queued");
  expect(starts.map(({ url, body }) => ({ url, input: body.input }))).toEqual([
    { url: "/api/workflows/profile-dataset/runs", input: { datasetId: "orders" } },
    { url: "/api/workflows/profile-dataset/runs", input: { datasetId: "orders" } },
  ]);
  expect(((await profile.json()) as { workflowId: string }).workflowId).toMatch(
    /^dataset-profile-/,
  );
  expect(chat.headers.get("x-profile-run-id")).toMatch(/^dataset-profile-/);
});

test("invalid datasets and unrelated run IDs never reach the coordinator", async () => {
  const handler = createDataQualityHandler(async () => {
    throw new Error("Unexpected upstream request");
  });
  for (const path of ["/api/profiles", "/api/chat"]) {
    const response = await handler(
      post(path, { datasetId: "__proto__", question: "Profile this" }),
    );
    expect(response.status).toBe(400);
  }
  expect(
    (await handler(new Request("http://localhost/api/profiles/another-workflow"))).status,
  ).toBe(404);
});

function post(path: string, body: unknown): Request {
  return new Request(`http://localhost${path}`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(body),
  });
}

test("the scripted model streams reply text after its tool finishes", async () => {
  const model = createDataQualityAgent();
  const chunks = await Array.fromAsync(
    model.chatStream!({ messages: [{ role: "tool", content: "queued", toolCallId: "profile" }] }),
  );
  expect(chunks.filter(({ delta }) => delta.length > 0).length).toBeGreaterThan(1);
  expect(chunks.at(-1)?.finishReason).toBe("stop");
});
