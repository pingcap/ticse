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
GC behaves the way it does on every other provider: it gathers live file
references from the stores, marks the unused files, and never deletes anything
itself. `permanently_remove` stays forbidden on GCS, and `--gc-lifetime` is not
set in production, exactly as on AWS and OSS.

Reclamation is the bucket's job. A GCS lifecycle rule cannot match custom
metadata - the conditions are age, creation and custom time, prefix and suffix,
storage class, size and version count, and nothing else - so the marker has to
carry a timestamp as well as the `deleted` metadata the engine reads. Marking
stamps `x-goog-custom-time`, and a `daysSinceCustomTime` rule deletes the object
once the retention window has passed. An object that was never marked has no
custom time, and that condition never matches it at any age, which is what keeps
a live SST safe.

Undoing a marker has to clear both halves, and clearing the timestamp is the
awkward one: a self-copy is an in-place metadata update on GCS and custom time
survives it, while a metadata update can neither remove nor decrease it. Pinning
`x-goog-copy-source-generation` turns the same request into a rewrite, which
does clear it, and fails rather than clobbering anything if the object changed
in between. Leaving the timestamp behind would not merely keep the rule armed:
the next mark would have to move custom time backwards, which GCS rejects
outright, so the file could never be marked again.

References: [GCS lifecycle conditions](https://docs.cloud.google.com/storage/docs/lifecycle#conditions),
[object metadata](https://docs.cloud.google.com/storage/docs/metadata).
