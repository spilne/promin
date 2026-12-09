// Shared output stringification for the text-based scorers.

import { describeContent, MessageContentSchema } from "@promin/agent";

/**
 * Render a value as a string: pass strings through, render a list of
 * message content parts as text with image / file placeholders (never
 * their bytes), JSON the rest.
 */
export function stringifyValue(value: unknown): string {
  if (value === undefined || value === null) return "";
  if (typeof value === "string") return value;
  if (Array.isArray(value)) {
    const content = MessageContentSchema.safeParse(value);
    if (content.success) return describeContent(content.data);
  }
  return JSON.stringify(value);
}
