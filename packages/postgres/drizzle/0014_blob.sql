-- Content-addressed blobs (PostgresBlobStore): chat attachments and other
-- media kept out of message rows and workflow journals. ref is the SHA-256
-- of data, so a row never changes once written.
CREATE TABLE IF NOT EXISTS "wf_blob" (
  "scope" text NOT NULL,
  "ref" text NOT NULL,
  "media_type" text NOT NULL,
  "size" bigint NOT NULL,
  "data" bytea NOT NULL,
  "created_at" bigint NOT NULL,
  CONSTRAINT "wf_blob_pkey" PRIMARY KEY ("scope", "ref")
);
