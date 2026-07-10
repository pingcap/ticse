# GCS backend runtime and rollout contract

GCS is opt-in. Set `DFS_BACKEND=gcs` only for new GCP pools. Existing AWS and
Alibaba pools omit the field or keep `s3`; their configuration, credential
lookup, request path, and lifecycle GC remain unchanged.

## Configuration and credentials

GCS deliberately reuses the existing DFS fields:

- `DFS_S3_BUCKET`: GCS bucket.
- `DFS_PREFIX`: object prefix.
- `DFS_S3_ENDPOINT`: optional emulator or proxy endpoint; leave empty for GCS.
- `DFS_BACKEND`: must be exactly `gcs`.

No GCS-specific field is required. The S3 key ID, secret, region, and HMAC
authentication are not used. `GcsFs` obtains cached OAuth tokens through the
installed ADC provider in this order: `GOOGLE_APPLICATION_CREDENTIALS`
service-account JSON, local gcloud ADC, then the GCP metadata server. Production
GKE must use Workload Identity through the metadata-server source. GCS startup
fails when ADC is unavailable.

The workload identity needs object get, list, create, delete, and update
permissions on the configured bucket. A bucket-scoped object-admin role is the
simple qualification baseline; reduce it only after every JSON rewrite,
metadata patch, and XML multipart operation has been exercised.

## Deletion invariant

GCS logical deletion uses the custom metadata key
`tikv-cloud-engine-deleted`. Mark and retain operations preserve all unrelated
metadata and PATCH with both generation and metageneration preconditions.
If marking races with a metadata change, marking stops and preserves the
object; retain may retry and is always the safety-dominant outcome.

`dfsgc` requires `gc_lifetime` for GCS. A permanent deletion does a fresh
metadata GET and proceeds only when the current marker is still `true` and its
current `updated` time is older than the grace cutoff. DELETE carries the same
generation and metageneration. Not found, retained, replaced, re-marked, or a
412 precondition failure means “not deleted”; the object remains for a later
scan. The GCS path never falls back to an unconditional file-ID deletion.

AWS and Alibaba continue to use the existing S3/OSS tag, storage-class, and
bucket-lifecycle behavior. They do not call the GCS GC methods.

Alert on GCS ADC startup failures, missing `gc_lifetime`, repeated logical-mark
failures, and conditional-delete errors. A 412 is a safety skip rather than a
data-loss event, but a sustained rate means retain/GC races or unexpected
metadata writers should be investigated.

## Rollout and rollback

Every TiKV, worker, Native BR, cse-ctl, and dfsgc image in a GCP pool must be
GCS-aware before the control plane emits `DFS_BACKEND=gcs`. Reject mixed
versions and downgrades below that minimum image.

Unknown backends historically fall back to `S3Fs`, so an old binary must never
be started against a populated GCS cluster. Roll back only to a known-good,
GCS-aware image while keeping `backend=gcs`; never switch populated data to
`s3`.

Before customer traffic, qualify on real GKE Workload Identity: token refresh,
write/read/range/list/rewrite, multipart completion and abort, logical remove,
retain, grace-period conditional GC, restart, and 412 race handling. Exotic
cross-provider copy and S3 endpoint overrides remain unsupported on GCS.
