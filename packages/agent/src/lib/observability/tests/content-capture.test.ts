import { describe, expect, it } from "bun:test";
import { imagePart, textPart } from "../../content-text.ts";
import { GEN_AI_ATTRIBUTES } from "../gen-ai-conventions.ts";
import { ContentRecorder } from "../content-capture.ts";

describe("ContentRecorder", () => {
  it("records media parts of a user message as placeholders, never their bytes", () => {
    const data =
      "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==";
    const recorder = new ContentRecorder();
    const attrs = recorder.llmCallAttributes({
      step: 0,
      input: [
        { role: "system", content: "You describe images." },
        {
          role: "user",
          content: [
            textPart("What is in this picture?"),
            imagePart({ data, mediaType: "image/png", alt: "a dot" }),
          ],
        },
      ],
      output: { role: "assistant", content: "A single pixel." },
      finishReason: "stop",
    });

    const input = String(attrs[GEN_AI_ATTRIBUTES.inputMessages]);
    expect(input).toContain("What is in this picture?");
    expect(input).toContain("a dot");
    expect(input).not.toContain(data);
    expect(String(attrs[GEN_AI_ATTRIBUTES.systemInstructions])).toContain("You describe images.");
  });
});
