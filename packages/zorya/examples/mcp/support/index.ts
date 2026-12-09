// A folder endpoint: the id is the folder name ("support"), and every tool
// under ./tools is part of it and private to it. It also exposes the
// support-bot agent as one tool: a message (and an optional threadId) in,
// the agent's answer out, on a thread owned by the X-Zorya-Resource caller.
import { mcpEndpoint } from "@promin/agent";

export default mcpEndpoint({
  title: "Support desk",
  instructions:
    "Look up who you are acting for before answering account questions. Hand longer conversations to support-bot.",
  tools: ["currentTime", { agent: "support-bot" }],
  metadata: { description: "Tenant-scoped support tools", tags: ["demo"] },
});
