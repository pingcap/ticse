## ADDED Requirements

### Requirement: GCS is selected only by an explicit backend value
The system SHALL construct the native GCS backend only when the existing DFS backend value equals `gcs`, case-insensitively.

#### Scenario: Explicit GCS selection
- **WHEN** a component loads DFS configuration with `backend=gcs`
- **THEN** it constructs `GcsFs` and does not construct `S3Fs`

#### Scenario: Existing default selection
- **WHEN** an existing deployment omits the backend or uses the default configuration
- **THEN** it follows the existing S3 selection path without any configuration migration

#### Scenario: Historical S3 fallback
- **WHEN** the backend is `s3` or a previously tolerated unknown value
- **THEN** the system continues to construct `S3Fs`

#### Scenario: Existing alternate backends
- **WHEN** the backend is `azure`, builtin DFS is selected by the existing empty S3 configuration, or the existing memory endpoint is selected
- **THEN** the pre-GCS backend selection behavior remains unchanged

### Requirement: Existing AWS and Alibaba behavior is isolated from GCS
The system MUST NOT change AWS S3 or Alibaba OSS configuration defaults, credential selection, request signing, provider headers, storage classes, logical deletion, lifecycle GC, retry behavior, metrics, or hot-path performance as a consequence of adding GCS.

#### Scenario: AWS upgrade
- **WHEN** an AWS cluster with its existing configuration upgrades to a GCS-aware binary
- **THEN** it uses the same `S3Fs` configuration and AWS credential path as before the upgrade

#### Scenario: Alibaba upgrade
- **WHEN** an Alibaba cluster with its existing OSS endpoint configuration upgrades to a GCS-aware binary
- **THEN** it uses the same `S3Fs` OSS provider, credential, request, storage-class, and GC paths as before the upgrade

#### Scenario: No Google credential probe on existing clusters
- **WHEN** any backend other than GCS is constructed
- **THEN** the process does not initialize ADC or probe Google credential sources

### Requirement: GCS reuses the existing DFS configuration schema
The GCS backend SHALL use the existing bucket, prefix, endpoint, connection, read-only, retry, and read-throughput fields without introducing a new required configuration field or block.

#### Scenario: Minimal GCP configuration
- **WHEN** a new GCP deployment sets `DFS_BACKEND=gcs`, `DFS_S3_BUCKET`, and `DFS_PREFIX` and leaves the endpoint empty
- **THEN** the backend uses the standard Google API endpoints and the configured bucket and prefix

#### Scenario: Explicit endpoint override
- **WHEN** a GCS deployment sets the existing endpoint field
- **THEN** the backend uses it as an explicit proxy or emulator override without using it to infer the backend

#### Scenario: S3 credential fields are present
- **WHEN** GCS configuration contains values in the existing S3 key, secret, or region fields
- **THEN** `GcsFs` does not use those values for GCS authentication or request signing

#### Scenario: Missing bucket
- **WHEN** `backend=gcs` is configured without a bucket
- **THEN** startup fails before the component serves storage traffic with an actionable configuration error

### Requirement: GCS authenticates with ADC
The GCS backend SHALL obtain cached OAuth access tokens through Application Default Credentials and SHALL use GKE Workload Identity through the metadata server as the production credential path.

#### Scenario: GKE Workload Identity
- **WHEN** a GCS component runs on GKE with a correctly bound Kubernetes service account
- **THEN** it obtains and refreshes OAuth tokens through the GCP metadata server without a static HMAC key

#### Scenario: Local ADC
- **WHEN** a developer has valid gcloud ADC or a supported `GOOGLE_APPLICATION_CREDENTIALS` service-account file
- **THEN** the GCS backend can authenticate using that supported ADC source

#### Scenario: ADC is unavailable
- **WHEN** no supported ADC source can be resolved for `backend=gcs`
- **THEN** startup fails with an authentication error instead of sending unauthenticated storage requests or falling back to S3

#### Scenario: IAM denies an operation
- **WHEN** ADC resolves but the identity lacks a required bucket object permission
- **THEN** the operation returns a permission error without logging credential material

### Requirement: GCS implements Cloud Storage Engine object semantics
The GCS backend SHALL implement the `Dfs` and `ObjectStorage` operations required by online engine IO, workers, generic administrative tools, and same-scope backup/restore.

#### Scenario: Create and full read
- **WHEN** the engine creates an object and then reads it through its file ID and type
- **THEN** GCS stores and returns the exact bytes at the standard prefixed DFS key

#### Scenario: Range read and known-size read
- **WHEN** a caller requests a byte range or supplies a full-size hint
- **THEN** the backend returns exactly the requested bytes and avoids an unnecessary metadata request when the size hint makes it safe

#### Scenario: Existence and size
- **WHEN** a caller checks an existing or missing object
- **THEN** existence and size map GCS metadata and not-found responses to the existing DFS result semantics

#### Scenario: Paginated listing
- **WHEN** more objects match a prefix than fit in one GCS response
- **THEN** the backend returns stable continuation information and eventually lists every matching prefixed object without duplicates

#### Scenario: Same-scope copy
- **WHEN** a caller copies an object within the buckets and projects accessible to the configured ADC identity
- **THEN** the backend completes the GCS rewrite protocol before reporting success

#### Scenario: Storage-class intent
- **WHEN** a caller requests Standard/Default, InfrequentAccess, or archive storage intent
- **THEN** the backend maps the intent to GCS STANDARD, NEARLINE, or ARCHIVE respectively, and does not reuse an AWS-only storage-class value

#### Scenario: Read-only configuration
- **WHEN** GCS is configured read-only
- **THEN** reads and listings remain available while every mutation is rejected before upload or metadata change

### Requirement: GCS supports bounded multipart upload
The GCS backend SHALL implement the existing multipart upload contract without buffering the completed object in process memory.

#### Scenario: Multipart success
- **WHEN** a caller begins an upload, sends independently numbered parts, and completes with the successful part metadata
- **THEN** GCS exposes one final object containing the parts in part-number order

#### Scenario: Parallel or out-of-order parts
- **WHEN** parts finish concurrently or out of order
- **THEN** completion orders them by part number and does not corrupt the final object

#### Scenario: Multipart failure
- **WHEN** a part fails permanently or completion references missing or invalid part metadata
- **THEN** the final object is not reported successful and the upload remains abortable

#### Scenario: Uploader abandonment
- **WHEN** an unfinished `MultiPartUploader` is dropped
- **THEN** the backend aborts the GCS multipart upload and does not leave a visible partial final object

### Requirement: GCS logical deletion is retainable and two-phase
The GCS backend SHALL represent logical deletion in controlled GCS object metadata, SHALL report logical-marking failures, SHALL support retaining a marked object, and SHALL permanently delete only through a conditional GCS GC grace-period workflow that verifies current object state.

#### Scenario: Logical remove
- **WHEN** an unreferenced GCS object is removed
- **THEN** it remains readable during the grace period and `is_removed` reports true

#### Scenario: Logical marking fails
- **WHEN** GCS rejects or cannot complete the metadata update that marks an unreferenced object
- **THEN** dfsgc reports the operation as failed and does not count the object as successfully removed

#### Scenario: Concurrent retain wins over logical marking
- **WHEN** the generation or metageneration changes while dfsgc is marking an object and the change may be a concurrent retain
- **THEN** the marking attempt stops with the object preserved instead of refetching and overwriting the retained state

#### Scenario: Retain before permanent deletion
- **WHEN** dfsgc discovers that a marked object is referenced again
- **THEN** it clears the logical deletion state and the object is not permanently deleted

#### Scenario: Permanent GCS deletion
- **WHEN** an object is unreferenced, its current metadata is still marked deleted, and its current metadata update time is older than the configured GCS GC lifetime
- **THEN** dfsgc deletes exactly the generation and metageneration it revalidated immediately before deletion

#### Scenario: Retain and re-remove after listing
- **WHEN** dfsgc listed an old deletion candidate but the object was retained or re-marked before permanent deletion
- **THEN** the current marker or update time prevents deletion and the object remains available for a later scan

#### Scenario: Object replaced during GC
- **WHEN** the object generation or metageneration changes between the final metadata read and DELETE
- **THEN** the preconditioned DELETE does not remove the newer object state

#### Scenario: GCS GC lifetime is absent
- **WHEN** a GCP deployment has no permanent-deletion lifetime configured
- **THEN** dfsgc never permanently deletes a logically removed GCS object and reports the operational misconfiguration

#### Scenario: Existing S3 and OSS production GC
- **WHEN** dfsgc runs for AWS S3 or Alibaba OSS
- **THEN** it does not call the GCS-specific fallible mark or conditional-delete operations and the existing production lifecycle rules remain unchanged

### Requirement: All generic DFS consumers honor the GCS backend
Every runtime or administrative path that is provider-neutral SHALL construct storage through the DFS factory so an explicit GCS configuration is not silently handled as S3.

#### Scenario: TiKV server startup
- **WHEN** TiKV server starts with `backend=gcs`, including an empty endpoint
- **THEN** it constructs `GcsFs` rather than builtin DFS, memory DFS, or `S3Fs`

#### Scenario: Worker and generic tools
- **WHEN** cloud worker, dfsgc, Native BR same-scope workflows, or a generic `cse-ctl` command receives GCS configuration
- **THEN** every storage client used by that workflow is GCS-backed

#### Scenario: Explicit S3-only permission test
- **WHEN** the explicitly S3-only `cse-ctl test` command runs
- **THEN** it remains an S3 test and is not presented as GCS validation

#### Scenario: Unsupported exotic copy
- **WHEN** a GCS workflow requests a cross-provider or unsupported exotic source form
- **THEN** it fails with a clear unsupported-operation error instead of reinterpreting S3 override fields

### Requirement: GCS uses provider-local reliability and observability
The GCS backend SHALL apply configured connection limits, timeouts, retries, read throughput, and provider-identifying metrics without renaming or changing existing S3/OSS metrics.

#### Scenario: Transient GCS failure
- **WHEN** GCS returns a transport failure, HTTP 408, HTTP 429, or a 5xx response
- **THEN** the backend retries within the configured retry budget and records GCS retry and latency metrics

#### Scenario: Permanent GCS failure
- **WHEN** GCS returns a validation, authentication, or non-retryable client error
- **THEN** the backend returns it without exhausting the transient retry budget

#### Scenario: Read throughput limit
- **WHEN** a GCS client has a non-zero DFS read-throughput limit
- **THEN** full and ranged body streaming share that client limit

#### Scenario: Existing provider metrics
- **WHEN** AWS or Alibaba operations run after the GCS change
- **THEN** their metric names, provider labels, and request counters remain unchanged

### Requirement: GCP rollout prevents unsupported binary use
The GCP control plane MUST emit `backend=gcs` only for components at or above the minimum GCS-aware version and MUST prevent downgrade to an unaware version after a cluster uses GCS.

#### Scenario: New GCP pool becomes eligible
- **WHEN** all TiKV, worker, dfsgc, and administrative images for a GCP pool satisfy the GCS version gate and ADC/bucket smoke tests pass
- **THEN** the control plane may create new clusters with `DFS_BACKEND=gcs`

#### Scenario: Mixed or old image set
- **WHEN** any target component would interpret unknown backends as S3
- **THEN** the control plane refuses to emit `backend=gcs`

#### Scenario: Rollback after data admission
- **WHEN** a GCS cluster must roll back after storing customer data
- **THEN** it keeps `backend=gcs` and rolls back only to a known-good GCS-aware image

#### Scenario: Existing customer rollout
- **WHEN** the same release reaches existing AWS and Alibaba pools
- **THEN** their rendered DFS environment remains unchanged
