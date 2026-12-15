import { agent, InMemoryMemoryStore, openai, tool } from "@promin/agent";
import { z } from "zod";

const apiKey = process.env.OPENAI_API_KEY;
if (!apiKey) throw new Error("Set OPENAI_API_KEY before running bun run demo:agent");

const currentTime = tool("currentTime")
  .description("Get the current UTC time.")
  .input(z.object({}))
  .execute(() => new Date().toISOString());

const assistant = agent("quickstart-agent")
  .model(openai(process.env.OPENAI_MODEL ?? "gpt-4o", { apiKey }))
  .instructions("Answer clearly. Use the currentTime tool when asked for the time.")
  .tools(currentTime)
  .build({ memory: new InMemoryMemoryStore(), namespaceId: "quickstart" });

const thread = await assistant.thread("first-conversation", { resourceId: "demo-user" });
const first = await thread.send("What time is it in UTC?");
console.log(await first.text);
const second = await thread.send("What did I ask you in my first message?");
console.log(await second.text);
