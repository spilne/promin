---
title: Attachments and blob storage
description: "Keep images and files sent to agents out of message rows and journals: content-addressed blob stores on disk, SQLite, Postgres or S3."
---

<!-- @embed packages/agent/attachments.md -->

# Attachments and blob storage

Images and files sent to an agent (`imagePart`, `filePart`) carry their
bytes inline as base64 unless something moves them out. Inline bytes are
stored wherever the message is: the thread's message row, the turn's
workflow input, and the input of every later turn whose loaded history
still holds the message. One 5 MB PDF early in a long thread is written
again on every turn.

A **blob store** keeps the bytes once, outside those rows. The message then
holds a `blob` source, `{ type: "blob", ref, mediaType, size }`, where `ref`
is the SHA-256 of the bytes (`sha256-<hex>`).

## Give the agent a store

```ts
import { FileSystemBlobStore } from "@promin/workflow";
import { LocalAgent, imagePart, textPart } from "@promin/agent";

const blobs = new FileSystemBlobStore({ root: "./data/blobs" });
const agent = new LocalAgent({ agent: { name: "support", llm }, runner, memory, blobs });

const thread = await agent.withScope({ namespaceId: "acme" }).thread("t-1");
await thread.send({
  task: [
    textPart("What does this receipt total?"),
    imagePart({ data: receiptPngBase64, mediaType: "image/png", alt: "receipt" }),
  ],
});
```

With `blobs` set, a `LocalAgent`:

1. **Moves inline media into the store before the turn starts.** Every
   inline image or file of at least `blobOffloadMinBytes` (default 8 KiB)
   in the task, or in its seed `messages`, is put in the store under the
   turn's namespace and replaced by a `blob` source. The thread's message
   row and the durable turn input hold only the ref. Refs are content
   hashes, so a retried turn that resends the same bytes still matches the
   input it started with.
2. **Reads blobs back just before each model call.** Blob sources become
   inline bytes again, so every adapter works unchanged. Reads go through a
   bounded cache shared by the agents over one store (64 MiB), because a
   turn sends the same history on every step. A blob that is gone is sent
   as a placeholder such as `[image unavailable: receipt]`, so a deleted
   attachment never breaks the rest of its thread.

Compaction, distillation, retrieval queries and traces already see media
only as placeholders (`describeContent`), so they never read blobs.
`resolveLocalAgent` takes the same `blobs` and `blobOffloadMinBytes` deps.

Clients that upload first can send a blob part directly:

```ts
const info = await blobs.put({ scope: "acme", data: pdfBytes, mediaType: "application/pdf" });
await thread.send({
  task: [textPart("Summarize this."), filePart({ blob: info, filename: "q3.pdf" })],
});
```

## Stores

| Store                 | Package            | Use                                                                    |
| --------------------- | ------------------ | ---------------------------------------------------------------------- |
| `InMemoryBlobStore`   | `@promin/workflow` | Tests and single-process demos.                                        |
| `FileSystemBlobStore` | `@promin/workflow` | Development and single-host deployments: a directory you own.          |
| `SqliteBlobStore`     | `@promin/sqlite`   | Single-host deployments that keep everything in one SQLite file.       |
| `PostgresBlobStore`   | `@promin/postgres` | Attachments in the database you already run (`wf_blob`, `bytea`).      |
| `S3BlobStore`         | `@promin/workflow` | S3, R2, MinIO or any S3-compatible bucket: large files, many replicas. |

`S3BlobStore` takes a client instead of credentials, and Bun's built-in
`S3Client` fits as is, so no SDK is added:

```ts
import { S3Client } from "bun";
import { S3BlobStore } from "@promin/workflow";

const blobs = new S3BlobStore({
  client: new S3Client({ bucket: "promin-blobs" }), // credentials from S3_* / AWS_* env
  prefix: "attachments/",
});
```

Every store passes the same conformance suite, `blobStoreTestSuite` from
`@promin/workflow/testing`; run it against your own implementation of the
`BlobStore` interface.

## Scopes, dedup and deletion

- **Scope.** Every blob lives in a scope, which the agent sets to the
  turn's namespace id. A ref resolves only in the scope it was put in, so
  one tenant cannot read another tenant's blob by guessing or copying a
  ref.
- **Dedup.** The same bytes put twice in one scope are stored once and get
  the same ref. The first put's media type and `createdAt` are kept.
- **Immutability.** Blobs never change. There is no update, only `put` and
  `delete`.
- **Deletion.** A ref is shared by every message in the scope that holds
  the same bytes, so deleting a thread does not delete its blobs.
  `list({ scope, createdBefore })` pages through a scope's blobs by ref for
  retention sweeps. Delete only what you know nothing references.

## On Zorya

A Zorya server given `blobs` serves `POST /api/blobs?namespaceId=<ns>`
(upload the raw bytes, get the blob's info back) and
`GET /api/blobs/:ref?namespaceId=<ns>`. The dashboard composer uploads
attachments there and sends blob parts, `ZoryaChatClient` has `uploadBlob`
and `fetchBlob`, and `promin dev` / `promin start` keep attachments in their
SQLite or Postgres database, or in S3 when `PROMIN_BLOB_S3_BUCKET` is set.
Give the server and `resolveLocalAgent` the same store. See the Zorya
README's _Chat attachments_ section for permissions and response headers.

## Without a LocalAgent

The two steps are plain functions in `@promin/agent`:

- `offloadInlineMedia({ content, blobs, scope, minBytes })` and
  `offloadMessagesMedia(...)` move inline parts into a store;
- `resolveBlobMedia({ messages, blobs, scope, cache })` turns blob parts
  back into inline bytes;
- `blobResolvingLLM({ llm, blobs, scope })` wraps any `LLMProvider` so its
  calls resolve blob parts first.

An adapter given an unresolved blob part throws `UnsupportedContentError`
before sending the request.

<!-- @end -->
