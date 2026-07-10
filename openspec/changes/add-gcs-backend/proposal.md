## Why

Cloud Storage Engine currently relies on the S3-compatible path for AWS S3 and Alibaba OSS, but new GCP deployments need native Google Cloud Storage authentication and object operations. The change must add GCS without requiring configuration migration or changing runtime behavior for existing AWS and Alibaba customers.

## What Changes

- Add a native GCS implementation of the Cloud Storage Engine `Dfs` and `ObjectStorage` contracts, including reads, writes, range reads, listing, copy, logical deletion/retention, permanent deletion, and multipart upload.
- Select GCS only when the existing `dfs.backend` value is explicitly `gcs`; keep the current default, omitted, `s3`, and historical fallback behavior on the existing `S3Fs` path.
- Authenticate GCS requests with Application Default Credentials (ADC), using GKE Workload Identity in production and supported local ADC sources for development.
- Reuse the existing DFS bucket, prefix, endpoint, connection, retry, and throughput settings; do not add a new configuration block or require AWS/Alibaba deployment changes.
- Give GCS its own logical-delete and garbage-collection behavior while preserving the existing S3/OSS tagging, lifecycle, storage-class, request, and performance paths.
- Add narrow fallible GC operations so GCS marking failures are visible and permanent deletion is conditional on the current object generation, metageneration, marker, and grace cutoff; existing providers do not use these operations.
- Add GCS-specific tests plus regression gates for S3, OSS, Azure, builtin DFS, in-memory DFS, configuration rendering, and backend dispatch.
- Gate rollout so GCP control planes emit `backend=gcs` only after every target component runs a GCS-aware binary; block downgrade to binaries that would interpret `gcs` as S3.

## Capabilities

### New Capabilities

- `gcs-dfs-backend`: Native GCS storage, ADC authentication, DFS semantics, compatibility isolation, and safe rollout requirements.

### Modified Capabilities

- None.

## Impact

- DFS implementation and factory dispatch under `components/kvengine/src/dfs/`.
- TiKV server and worker startup paths that construct DFS clients, plus generic `cse-ctl` paths that currently bypass the DFS factory.
- GCS-specific garbage collection and operational deployment for new GCP clusters.
- Existing workspace dependencies `tame-gcs` and `tame-oauth`; no new external dependency is required.
- GCP control-plane manifests and version gates outside this runtime repository. Existing AWS and Alibaba manifests remain unchanged.
