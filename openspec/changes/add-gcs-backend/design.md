## Context

The DFS configuration defaults `backend` to `s3`. Both DFS factories route `azure` explicitly and route every other value to `S3Fs`. TiKV server startup adds another compatibility layer: non-Azure configurations may select builtin DFS or in-memory DFS before using the factory. Existing AWS and Alibaba deployments generally omit `DFS_BACKEND` and depend on these defaults.

`S3Fs` combines AWS SigV4 authentication, S3/OSS provider-specific headers and storage classes, S3 object tags for logical deletion, and multipart upload. Adding ADC branches inside that implementation would put mature AWS/Alibaba request and GC paths at risk.

The repository already contains `tame-gcs` and `tame-oauth`. The existing `components/cloud/gcp/GcsStorage` uses them for the smaller backup `BlobStorage` interface, but it does not implement the online `Dfs` contract and only accepts an explicit service-account credential. The new backend therefore needs its own DFS implementation while reusing the installed Google request and OAuth libraries.

The compatibility contract is asymmetric:

- AWS S3 and Alibaba OSS are existing production services. Their configuration, authentication, requests, GC, storage classes, metrics, and performance paths must not change.
- GCS is for new GCP services. A GCP deployment may opt in to new behavior and new operational requirements.

## Goals / Non-Goals

**Goals:**

- Implement the complete object operations needed by Cloud Storage Engine, including online reads and writes, generic tooling, same-bucket backup/restore, logical deletion, and multipart upload.
- Use ADC OAuth tokens, with GKE Workload Identity as the production credential source.
- Reuse the existing DFS configuration schema and installed dependencies.
- Keep GCS code, authentication initialization, metrics, retries, and GC behavior isolated from `S3Fs`.
- Make rollout safe despite old binaries interpreting an unknown `gcs` backend as S3.

**Non-Goals:**

- Detect GCS from `s3_endpoint`.
- Rename the existing `s3_*` fields or add a `[dfs.gcs]` block in this change.
- Refactor or replace `S3Fs`, its credential providers, object-tag lifecycle, or storage-class behavior.
- Use GCS HMAC keys or AWS SigV4 for GCS.
- Migrate existing objects between AWS, Alibaba, and GCP.
- Add cross-provider or exotic cross-account Native BR copy semantics in the first GCS release. Generic operations within the configured GCS access scope remain in scope.
- Change the explicitly S3-only `cse-ctl test` command into a provider-neutral permission checker.

## Decisions

### Reuse the existing backend selector without changing its default

Add an exact `gcs` branch to both DFS factories. Keep `Config::default().backend == "s3"`, and keep omitted, explicit `s3`, and historical unknown values on `S3Fs`. Add an exact GCS branch in TiKV server startup before the existing non-Azure builtin/memory/S3 branch so a GCS configuration cannot silently become builtin DFS.

Only new GCP deployments set `DFS_BACKEND=gcs`. Existing AWS and Alibaba manifests do not gain this environment variable and do not need an upgrade migration.

Alternatives rejected:

- Endpoint detection is ambiguous for proxies, emulators, and custom domains and would mix provider semantics into `S3Fs`.
- Making all backends explicit would force a migration on existing customers.
- Rejecting every unknown backend would change the current fallback behavior and is outside this change.

### Implement an isolated `GcsFs`

Add `components/kvengine/src/dfs/gcs.rs` implementing `Dfs` and `ObjectStorage`. The module owns Google request construction, token attachment, error mapping, retries, and metrics. `s3.rs` remains outside the GCS request path; any shared type exposure must be behavior-neutral.

`GcsFs` reuses the existing runtime, connection options, read-only flag, and read-throughput limiter patterns. It uses the configured bucket and prefix for key generation so file layout remains identical across providers.

Alternatives rejected:

- Extending the current backup `GcsStorage` directly would either create a dependency cycle with `kvengine` or require a broad shared-client refactor that risks an existing path.
- Adding ADC and GCS branches inside `S3Fs` would weaken the required isolation.

### Use ADC only inside the GCS constructor

Construct a cached `tame_oauth::gcp::TokenProviderWrapper` only when `backend=gcs`. Supported sources are the sources already implemented by the installed library: `GOOGLE_APPLICATION_CREDENTIALS` service-account JSON, local gcloud ADC, and the GCP metadata server. Production GKE uses Workload Identity through the metadata-server source; static service-account files are a development fallback, not the production recommendation.

The constructor fails before serving traffic when the bucket is empty, ADC cannot be resolved, or the endpoint is invalid. GCS requests use the `devstorage.read_write` scope and rely on IAM for least-privilege authorization. Token refresh and caching stay inside the provider. Other backends never construct the provider or probe Google credential sources.

### Use native Google APIs while preserving the existing multipart contract

Use the installed `tame-gcs` scope and API contracts with the existing Hyper stack for authenticated dispatch and optional endpoint replacement. Build the small local JSON request shapes directly where the installed `tame-gcs` version cannot represent required current-GCS fields such as `ARCHIVE` storage class and `startOffset`; keep URL encoding, response parsing, retry, and error handling centralized in `GcsFs`.

Use GCS XML multipart upload only for the `begin_upload`, `upload_part`, `complete_multipart_upload`, and `abort_multipart_upload` methods. OAuth Bearer authentication is used for these requests as well. XML multipart maps directly to the existing independently uploaded, numbered-part contract and avoids buffering a whole large object.

Alternatives rejected:

- GCS JSON resumable upload is sequential and does not match the existing parallel/out-of-order part interface without changing shared callers.
- Uploading temporary objects and composing them adds cleanup state and composition limits.
- Buffering all parts until completion violates the engine's large-file memory expectations.

### Reuse configuration fields with backend-specific interpretation

For `backend=gcs`:

- `s3_bucket` is the GCS bucket.
- `prefix` is the object prefix and keeps the existing default-prefix behavior.
- Empty `s3_endpoint` selects the standard Google API endpoints; a non-empty value is an explicit emulator/proxy override, not a backend signal.
- `conn_options`, `read_only`, and `max_read_throughput` keep their existing meanings.
- `s3_key_id`, `s3_secret_key`, and `s3_region` are not used for authentication or routing.

The field names are imperfect but avoiding a second source of truth and a fleet migration is more important. Provider-neutral names can be introduced later only with an aliasing and deprecation plan.

### Implement GCS logical deletion with metadata and active GCP GC

GCS has no equivalent of the S3 object-tag lifecycle used by the existing path. `GcsFs::remove` patches controlled custom metadata to mark an object deleted. `is_removed` reads that marker, and `retain_file` clears the logical state. Metadata updates use GCS generation/metageneration preconditions where applicable so concurrent retain/remove operations fail safely instead of silently overwriting newer state.

The existing `Dfs::remove` and `permanently_remove` signatures cannot safely drive production GCS GC: `remove` cannot report a failed mark, and `permanently_remove` cannot verify that the object observed by a previous list is still the same deletion candidate. Add two narrow trait methods with default unsupported implementations:

- `mark_for_gc` returns an error when logical marking fails.
- `permanently_remove_if_marked_before` returns whether it deleted an object and accepts a grace cutoff.

Only the GCS dfsgc path calls these methods. `GcsFs::mark_for_gc` reads current metadata, preserves unrelated metadata, sets the namespaced marker to `true`, and PATCHes with both generation and metageneration preconditions. A marking precondition failure preserves the object and returns an error instead of overwriting a concurrent retain. `GcsFs::retain_file` follows the same guarded pattern, sets the marker to `false`, and may refetch/retry because retain is the safety-dominant outcome.

`GcsFs::permanently_remove_if_marked_before` performs a fresh metadata GET immediately before deletion. It deletes only when the marker is still `true` and the current metadata `updated` time is older than the supplied cutoff. The DELETE includes both `ifGenerationMatch` and `ifMetagenerationMatch`. If the object was retained, replaced, or re-marked after listing, the method returns `false`; a concurrent metadata change that causes a precondition failure is also treated as not deleted and is reconsidered on a later scan.

For GCS, the existing dfsgc two-phase algorithm becomes the production deletion mechanism:

1. An unreferenced object is marked deleted.
2. A later scan permanently deletes it only if it is still unreferenced, its current metadata is still marked deleted, and its current metadata update time is older than the configured GCS GC lifetime.
3. If an object becomes referenced again, dfsgc clears the marker before permanent deletion.

Metadata updates change the object's `updated` time, which becomes the start of the deletion grace period. GCP deployments must run dfsgc with a non-zero lifetime and alert on scan failure or lag. The current production prohibition on active deletion and lifecycle behavior remains unchanged for S3/OSS; configuration validation is relaxed only when `backend=gcs`.

Alternatives rejected:

- GCS custom metadata cannot directly drive a bucket lifecycle condition.
- A lifecycle based only on object age or custom time cannot safely honor `retain_file`.
- Reusing S3 tags is unavailable with ADC-native GCS semantics.

### Preserve provider boundaries in runtime and tooling

- TiKV server adds only an exact GCS startup branch; builtin, memory, Azure, S3, and OSS selection remain byte-for-byte equivalent outside that branch.
- Cloud worker and most `cse-ctl`/Native BR paths already use the DFS factory and gain GCS through it.
- Generic tools that directly construct `S3Fs` switch to the factory when their operation is part of the GCS capability. Explicit S3 permission tests remain direct `S3Fs` users.
- The S3-specific dfsgc `removed_files_to_ia` downcast remains S3-only. GCS uses its metadata marker and active GC.
- Existing Native BR S3 override and exotic-source behavior are not reinterpreted for GCS. Same-bucket operations work through `Dfs`; unsupported cross-provider forms return a clear error.

### Keep retries, limits, and observability provider-local

GCS retries use the existing configured retry count and exponential delay for transport failures, HTTP 408/429, and 5xx responses. Authentication and validation failures are not retried as transient storage errors. Range reads and full reads honor `max_read_throughput`, and read-only mode rejects every mutating operation.

GCS emits the existing DFS operation families with a distinct `gcs` provider label or equivalent GCS-specific counters. Existing S3/OSS metric names and labels are not renamed. Tests verify that selecting a non-GCS backend does not initialize ADC or enter GCS dispatch.

## Risks / Trade-offs

- [Old binaries route `gcs` to `S3Fs`] → Ship and verify GCS-aware binaries before the GCP control plane can emit the value; enforce a minimum version and downgrade guard for GCP pools.
- [GCS production deletion depends on dfsgc health] → Require a non-zero grace period, monitor last successful scan and backlog age, and keep deletion two-phase and retainable.
- [A retain/remove race could otherwise delete a new object state] → Use a fresh metadata read plus generation, metageneration, marker, and grace-cutoff checks in the conditional DELETE path; never delete from stale list state alone.
- [The installed ADC library supports a narrower set than current Google client libraries] → Qualify GKE metadata-server Workload Identity, gcloud ADC, and service-account-file ADC explicitly; do not claim unsupported external-account file formats.
- [JSON and XML APIs have different endpoints and error bodies] → Keep protocol handling inside `gcs.rs`, share one auth/retry layer, and cover both protocols with a mock server plus a real-GCS qualification test.
- [Existing `s3_*` names are confusing on GCP] → Document the backend-specific interpretation and keep one configuration source of truth.
- [GCS storage classes do not exactly match S3 classes] → Map Standard/Default to STANDARD, InfrequentAccess to NEARLINE, and archive intent to ARCHIVE; reject an unmappable behavior rather than silently changing durability semantics.
- [Cross-account Native BR behavior is not complete in the first release] → Gate those workflows for GCS and add them as a separate capability when product requirements are defined.

## Migration Plan

Existing AWS and Alibaba clusters have no data or configuration migration. Their rendered manifests must remain unchanged, and upgrading the binary keeps them on `S3Fs`.

For a new GCP pool:

1. Release the GCS-aware binary to every TiKV server, worker, dfsgc, and administrative component that may read the pool's DFS configuration.
2. Enforce that minimum version in the GCP control plane and block downgrade below it.
3. Bind the Kubernetes service account to a Google service account with the required bucket object permissions through GKE Workload Identity.
4. Create the bucket and GCS dfsgc deployment, including grace-period configuration and health alerts.
5. Set only the existing fields: `DFS_BACKEND=gcs`, `DFS_S3_BUCKET`, `DFS_PREFIX`, and optionally `DFS_S3_ENDPOINT`; do not set HMAC credentials.
6. Run ADC, write/read/range/list/copy/multipart/logical-delete/retain/GC smoke tests before admitting customer traffic.
7. Enable new GCP clusters; do not retrofit existing AWS or Alibaba clusters.

If rollout fails before customer data is admitted, discard or recreate the new GCP cluster. After data is admitted, rollback must keep `backend=gcs` and use the last known-good GCS-aware binary; switching to `s3` or downgrading to an unaware binary is forbidden.

## Open Questions

None required for implementation readiness. Cross-provider Native BR is intentionally deferred to a separate proposal.
