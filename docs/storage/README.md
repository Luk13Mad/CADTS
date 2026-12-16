# S3-Compatible Payload Storage (`internal/storage`)

Mirrors [internal/storage](../../internal/storage).

## Overview

`S3Store` implements [workbench.PayloadStore](../../internal/workbench/payload.go) and `workbench.ListablePayloadStore` over S3-compatible HTTP object storage using pure Go stdlib AWS Signature V4 request signing.

- **Immutable create-if-absent** (`Put`): derives project-scoped keys via `workbench.PayloadKey` (optionally prefixed with `S3Config.Prefix`) and sends `If-None-Match: *`. If the key already exists (`412`/`409`), `Put` reads the existing blob and treats matching SHA-256 content as idempotent while returning `workbench.ErrConflict` on content mismatch.
- **Read integrity verification** (`Get`): verifies byte length, format version, and SHA-256 checksum via `workbench.VerifyPayload` before returning bytes.
- **Retention cleanup support** (`List` + `Delete`): paginates `ListObjectsV2` so `workbench.CleanupUnreferencedPayloads` can prune uncommitted orphan uploads older than the retention window.
- **Credential loading** (`LoadS3Credentials`): reads `{"accessKeyId","secretAccessKey","sessionToken"}` from a mounted secret file with fallback to `CADTS_STORAGE_ACCESS_KEY_ID`, `CADTS_STORAGE_SECRET_ACCESS_KEY`, and `CADTS_STORAGE_SESSION_TOKEN`.
