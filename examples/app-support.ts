import { agent, promin } from "@promin/agent";
import { scriptedLLM } from "@promin/agent/testing";
import { workflow } from "@promin/workflow";
import { z } from "zod";

export async function triageTicket() {
  const triage = workflow("triage")
    .input(z.object({ subject: z.string().min(1) }))
    .step("route", ({ input }) => (/invoice|refund/i.test(input.subject) ? "billing" : "support"))
    .build();

  // The scripted reply keeps this example offline. Supply a provider for live traffic.
  const model = scriptedLLM(["I sent your invoice question to billing."]);
  const app = promin()
    .model(model)
    .agents({ support: agent("support").instructions("Confirm the routing decision.") })
    .workflows({ triage })
    .build();

  const team = await app.workflow("triage").run({
    workflowId: "triage-42",
    input: { subject: "Where is my invoice?" },
  });
  const answer = await app.agent("support").stream(`Ticket 42 went to ${team}.`).text;
  model.assertDone();
  return { team, answer };
}

if (import.meta.main) console.log(await triageTicket());
