import type { LLMResponse } from "../llm-provider.ts";
import type { Message } from "../message.ts";
import { mapGuardrailText, type TextGuardrailValue } from "./text-guardrail.ts";
import type { Guardrail, GuardrailErrorMode } from "./types.ts";

export type PiiCategory = "email" | "phone" | "ipv4" | "payment_card";
export type PiiGuardrailAction = "block" | "redact";

interface PiiGuardrailBaseOptions {
  id?: string;
  action?: PiiGuardrailAction;
  replacement?: string;
  categories?: ReadonlyArray<PiiCategory>;
  onError?: GuardrailErrorMode;
  recordAllows?: boolean;
}

export type PiiInputGuardrailOptions = PiiGuardrailBaseOptions & { stage?: "input" };
export type PiiStreamGuardrailOptions = PiiGuardrailBaseOptions & { stage: "stream" };
export type PiiOutputGuardrailOptions = PiiGuardrailBaseOptions & { stage: "output" };
export type PiiGuardrailOptions =
  | PiiInputGuardrailOptions
  | PiiStreamGuardrailOptions
  | PiiOutputGuardrailOptions;

export function piiGuardrail(options?: PiiInputGuardrailOptions): Guardrail<Message[]>;
export function piiGuardrail(options: PiiStreamGuardrailOptions): Guardrail<string>;
export function piiGuardrail(options: PiiOutputGuardrailOptions): Guardrail<LLMResponse>;
export function piiGuardrail(
  options: PiiGuardrailOptions = {},
): Guardrail<Message[]> | Guardrail<string> | Guardrail<LLMResponse> {
  const stage = options.stage ?? "input";
  const action = options.action ?? "block";
  const replacement = options.replacement ?? "[REDACTED]";
  const enabled = new Set<PiiCategory>(
    options.categories ?? ["email", "phone", "ipv4", "payment_card"],
  );

  return {
    id: options.id ?? "pii",
    stage,
    ...(options.onError !== undefined && { onError: options.onError }),
    ...(options.recordAllows !== undefined && { recordAllows: options.recordAllows }),
    evaluate: (value: Message[] | string | LLMResponse) => {
      const categories = new Set<PiiCategory>();
      let matchCount = 0;
      const transformed = mapGuardrailText(
        value as TextGuardrailValue<typeof stage>,
        stage,
        (text) => {
          const matches = piiMatches(text, enabled);
          for (const match of matches) categories.add(match.category);
          matchCount += matches.length;
          return action === "redact" ? redact(text, matches, replacement) : text;
        },
      );
      if (matchCount === 0) return { action: "allow" };
      const metadata = {
        categories: [...categories].sort().join(","),
        matchCount,
      };
      return action === "block"
        ? { action: "block", reason: "pii_detected", metadata }
        : {
            action: "transform",
            value: transformed,
            reason: "pii_redacted",
            metadata,
          };
    },
  } as Guardrail<Message[]> | Guardrail<string> | Guardrail<LLMResponse>;
}

interface PiiMatch {
  readonly start: number;
  readonly end: number;
  readonly category: PiiCategory;
}

const EMAIL = /\b[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,63}\b/giu;
const IPV4 = /\b(?:\d{1,3}\.){3}\d{1,3}\b/gu;
const PHONE = /(?:\+\d{1,3}[\s.-]?)?(?:\(\d{2,4}\)|\d{2,4})[\s.-]\d{3}[\s.-]\d{4}\b/gu;
const CARD = /\b(?:\d[ -]?){13,19}\b/gu;

function piiMatches(text: string, enabled: ReadonlySet<PiiCategory>): PiiMatch[] {
  const found: PiiMatch[] = [];
  if (enabled.has("payment_card")) {
    collect(text, CARD, "payment_card", found, (candidate) => luhn(candidate.replace(/\D/gu, "")));
  }
  if (enabled.has("email")) collect(text, EMAIL, "email", found);
  if (enabled.has("ipv4")) {
    collect(text, IPV4, "ipv4", found, (candidate) =>
      candidate.split(".").every((part) => Number(part) <= 255),
    );
  }
  if (enabled.has("phone")) collect(text, PHONE, "phone", found);

  found.sort((a, b) => a.start - b.start || b.end - b.start - (a.end - a.start));
  const nonOverlapping: PiiMatch[] = [];
  for (const match of found) {
    if (nonOverlapping.some((kept) => match.start < kept.end && match.end > kept.start)) continue;
    nonOverlapping.push(match);
  }
  return nonOverlapping.sort((a, b) => a.start - b.start);
}

function collect(
  text: string,
  pattern: RegExp,
  category: PiiCategory,
  into: PiiMatch[],
  accept: (candidate: string) => boolean = () => true,
): void {
  pattern.lastIndex = 0;
  for (const match of text.matchAll(pattern)) {
    if (match.index === undefined || !accept(match[0])) continue;
    into.push({ start: match.index, end: match.index + match[0].length, category });
  }
}

function redact(text: string, matches: ReadonlyArray<PiiMatch>, replacement: string): string {
  if (matches.length === 0) return text;
  let output = "";
  let cursor = 0;
  for (const match of matches) {
    output += text.slice(cursor, match.start) + replacement;
    cursor = match.end;
  }
  return output + text.slice(cursor);
}

function luhn(digits: string): boolean {
  if (digits.length < 13 || digits.length > 19 || /^0+$/u.test(digits)) return false;
  let sum = 0;
  let double = false;
  for (let index = digits.length - 1; index >= 0; index -= 1) {
    let digit = Number(digits[index]);
    if (double) {
      digit *= 2;
      if (digit > 9) digit -= 9;
    }
    sum += digit;
    double = !double;
  }
  return sum % 10 === 0;
}
