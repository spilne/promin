---
title: AI SDK providers
description: "Use any AI SDK language or embedding model provider as a promin agent LLM or embedding provider."
---

<!-- @embed packages/ai-sdk/README.md -->

# @promin/ai-sdk

Use any [AI SDK](https://ai-sdk.dev) model provider as a promin agent model. `aiSdkLLM` wraps a provider's language model (the `@ai-sdk/provider` **LanguageModelV4** specification, which every `@ai-sdk/*` provider package for AI SDK 7 implements) as a promin `LLMProvider`; `aiSdkEmbedding` wraps an embedding model (**EmbeddingModelV4**) as an `EmbeddingProvider`. Hosted APIs, gateways and local servers that have an AI SDK provider become available to agents without a hand-written promin adapter.

`@promin/agent` itself does not depend on the AI SDK; only this package does.

```bash
bun add @promin/ai-sdk @promin/agent @ai-sdk/openai
```

## Language models

```typescript
import { openai } from "@ai-sdk/openai";
import { anthropic } from "@ai-sdk/anthropic";
import { InMemoryMemoryStore, LocalAgent, resilientLLM } from "@promin/agent";
import { aiSdkLLM } from "@promin/ai-sdk";
import { createWorkflowRunner, InMemoryWorkflowStorage } from "@promin/workflow";

const llm = resilientLLM(aiSdkLLM(openai("gpt-5-mini")), {
  fallback: aiSdkLLM(anthropic("claude-sonnet-4-6")),
});

const agent = new LocalAgent({
  agent: { name: "assistant", llm, systemPrompt: "You are concise." },
  runner: createWorkflowRunner({ storage: new InMemoryWorkflowStorage() }),
  memory: new InMemoryMemoryStore(),
  namespaceId: "demo",
});
```

The bridge calls the model's `doGenerate` / `doStream` directly. The promin agent loop runs tools, retries and fails over, so the AI SDK's own loop and retries are not involved.

| promin                                       | AI SDK specification                                                                                                       |
| -------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------- |
| `chat` / `chatStream`                        | `doGenerate` / `doStream` (text and reasoning deltas stream through)                                                       |
| tool definitions (JSON schema)               | `function` tools (`inputSchema`); `toolChoice` maps to `auto` / `none` / `required` / `tool`                               |
| `ToolCall` / tool result messages            | `tool-call` parts / `tool-result` parts (`text`, or `error-text` when `isError`); provider-executed calls are not surfaced |
| user image and file parts                    | `file` parts with base64 data or a URL                                                                                     |
| `ThinkingBlock` (format `ai-sdk:<provider>`) | `reasoning` parts, with their provider metadata (signatures, encrypted reasoning) sent back to the same provider           |
| `LLMUsage`                                   | usage: uncached input as `inputTokens`, `cacheReadTokens`, `cacheWriteTokens`, `reasoningTokens`                           |
| `finishReason`                               | `tool-calls` → `tool_calls`, `length`, `error`, others → `stop`; `interrupted` throws `LLMStreamInterruptedError`          |
| `rateLimitHint`                              | `x-ratelimit-*` / `anthropic-ratelimit-*` response headers                                                                 |
| `signal`                                     | `abortSignal`                                                                                                              |
| `thinkingBudgetTokens`                       | `reasoning` effort (up to 2k: low, up to 8k: medium, above: high), unless `options.reasoning` sets one                     |

Options: `providerOptions` and `headers` are sent on every call; `reasoning` fixes the reasoning effort; `providerName` names the provider on errors and metrics (default: the model's `provider`); `clock` anchors rate-limit resets.

### Content parts

Image and file parts become spec `file` parts. By default every image and file is passed on, and URLs only when the model fetches them itself (its `supportedUrls`); any other URL fails with `UnsupportedContentError` before the call, because the bridge does not download on the model's behalf. Pass `contentSupport` to describe what the model reads (`{}` for a text-only model):

```typescript
import { createOpenAICompatible } from "@ai-sdk/openai-compatible";
import { aiSdkLLM } from "@promin/ai-sdk";

const local = createOpenAICompatible({ name: "local", baseURL: "http://localhost:8000/v1" });
const llm = aiSdkLLM(local("qwen3-8b"), { contentSupport: {} });
```

### Errors

Provider errors are mapped to promin's typed errors (`mapAiSdkError`), so `classifyLLMError` and with it `resilientLLM`, `routerLLM` and `rotatingLLM` behave as they do with native adapters:

- `APICallError` with a status becomes `LLMHttpError` (status, response body, `Retry-After`): 429 is a rate limit, 408/409/5xx (incl. 529 overloaded) transient, a context-length 4xx context overflow, other 4xx (auth, validation) permanent.
- `APICallError` without a status that the provider marks retryable (the request got no answer) becomes `LLMConnectionError` (transient).
- An error payload streamed as an `error` part becomes `LLMHttpError` with the status its type stands for (rate limit 429, overloaded 529, otherwise 500).
- Aborts, unsupported-functionality and missing-key errors pass through unchanged (permanent).

### Reasoning across turns

Reasoning parts are kept on the assistant message as `ThinkingBlock`s tagged `ai-sdk:<provider>` and sent back as `reasoning` parts on the following calls of the turn, with the metadata the provider attached (an Anthropic signature, an OpenAI reasoning item id and encrypted content). Blocks from another provider, including promin's native adapters, are left out, so a turn can fail over between providers.

## Embeddings

```typescript
import { openai } from "@ai-sdk/openai";
import { aiSdkEmbedding } from "@promin/ai-sdk";

const embedder = aiSdkEmbedding(openai.embedding("text-embedding-3-small"), { dimensions: 512 });
const vector = await embedder.embed("durable agents");
```

## Not covered

promin's `LLMProvider` has no structured-output (JSON schema response) call, so the bridge never sets `responseFormat`; use a tool with the schema you want filled. Provider-defined tools (web search, code execution) are not exposed.

## Testing

The tests run the bridge against the AI SDK's `MockLanguageModelV4` and `MockEmbeddingModelV4` (`ai/test`), with no network.

<!-- @end -->
