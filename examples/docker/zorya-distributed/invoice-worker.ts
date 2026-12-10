import { workflow } from "@promin/workflow";
import { ZoryaClient, ZoryaWorker } from "@promin/zorya-client";
import { z } from "zod";

const invoiceInput = z.object({ invoiceId: z.string().min(1) });
const invoiceRecords = z.record(
  z.string(),
  z.object({
    subtotalCents: z.number().int().nonnegative(),
    purchaseOrderCents: z.number().int().nonnegative(),
  }),
);
const records = new Map(
  Object.entries(invoiceRecords.parse(JSON.parse(process.env.INVOICE_RECORDS ?? "{}"))),
);

const reviewInvoice = workflow<z.infer<typeof invoiceInput>>({
  name: "review_invoice",
  version: "1",
})
  .step("review", ({ input }) => {
    const { invoiceId } = invoiceInput.parse(input);
    const invoice = records.get(invoiceId);
    if (!invoice) throw new Error("Invoice not found");

    const matched = invoice.subtotalCents === invoice.purchaseOrderCents;
    return { invoiceId, decision: matched ? "matched" : "needs_review" };
  })
  .build();

const url = process.env.ZORYA_URL;
const apiKey = process.env.ZORYA_WORKER_API_KEY;
if (!url || !apiKey) throw new Error("ZORYA_URL and ZORYA_WORKER_API_KEY are required");

const worker = ZoryaWorker.builder()
  .client(new ZoryaClient({ url, apiKey }))
  .workerId("invoice-worker")
  .workflow(reviewInvoice)
  .sampleInput(() => ({ invoiceId: "inv_123" }))
  .build();

worker.start();
await worker.ready();
console.log("[invoice-worker] registered review_invoice@1");

for (const signal of ["SIGINT", "SIGTERM"] as const) {
  process.once(signal, () => void worker.stop({ timeoutMs: 10_000 }));
}
