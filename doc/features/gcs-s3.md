# GCS through the S3 DFS

Use `dfs.backend = "s3"` and `dfs.s3-endpoint = "https://storage.googleapis.com"`.
An empty signing region becomes `auto`. Supply either static GCS HMAC credentials
through the existing S3 key fields, or both `dfs.gcs-project-id` and
`dfs.gcs-service-account-email` for service-account impersonation.

Token acquisition and impersonation retry with exponential backoff capped at
30 seconds. Once token preparation succeeds, HMAC creation is attempted only
once per process/target. A failed or lost create response remains terminal:
Google returns the secret only once, so repeating an ambiguous create can leak
keys. Existing per-process HMAC quota/rotation limitations still apply.

## Garbage reclamation

GCS lifecycle rules cannot filter the `deleted` custom metadata used by DFS.
Run the existing GC command periodically with an **explicit retention period**:

```sh
cse-ctl dfs-gc --config /path/to/cse.toml \
  --gc-lifetime 100d --start-time-safe-interval 1h --interval 3600 \
  --file-types-whitelist sst,blob,txn,schema,col,vec,ftspack,ftsded,encdict
```

`100d` is an example matching the archive lifecycle example, not a default.
Choose a period that covers the deployment's complete backup/restore retention
window. Both the lifetime and start-time safety interval must be at least
30 minutes. Existing GCS GC jobs must add `--gc-lifetime` when upgrading; the
command rejects an omitted lifetime instead of silently leaving garbage forever.
AWS/OSS and other provider lifecycle behavior is unchanged.

GC first gathers live file references from stores. It marks unused files and,
on later sweeps, considers marked objects older than the lifetime plus the
start-time safety margin. Before deletion it reads fresh metadata and checks the
marker and Last-Modified again. DELETE includes both
`x-goog-if-generation-match` and `x-goog-if-metageneration-match`. A concurrent
retain or rewrite makes the request fail with 412, which GC treats as a skip.
Missing metadata fails closed. Read-only mode rejects deletion, and the existing
unconditional `permanently_remove` API remains forbidden on GCS.

The GC identity needs object list/get/create/delete permissions. Bucket soft
delete, versioning, holds, and retention policies still control how long deleted
versions remain stored. Configure any required noncurrent/soft-deleted version
cleanup separately. Do not replace this protocol with an age-only rule covering
live SSTs.

References: [GCS lifecycle conditions](https://docs.cloud.google.com/storage/docs/lifecycle#conditions),
[conditional object deletion](https://docs.cloud.google.com/storage/docs/xml-api/delete-object),
[HMAC keys](https://docs.cloud.google.com/storage/docs/authentication/hmackeys).
