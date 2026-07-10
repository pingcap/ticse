## 1. Lock Existing Backend Compatibility

- [x] 1.1 Add factory regression tests proving default, omitted, explicit `s3`, and historical unknown backends still construct `S3Fs`, while `azure` remains unchanged.
- [x] 1.2 Add TiKV startup regression tests for the existing builtin-DFS and memory-DFS selection rules before adding the GCS branch.
- [x] 1.3 Add configuration round-trip and environment-override tests proving existing AWS and Alibaba configurations require no new field and keep `backend=s3` by default.
- [ ] 1.4 Record representative AWS and Alibaba rendered DFS environments in the owning control-plane tests so the GCS rollout can assert they remain unchanged.

## 2. Add the Isolated GCS Client Foundation

- [x] 2.1 Add the already-workspace-managed `tame-gcs`, `tame-oauth`, and required HTTP compatibility dependencies to `kvengine`, updating generated workspace dependency metadata if required.
- [x] 2.2 Create `dfs/gcs.rs` with GCS configuration parsing, bucket/prefix validation, standard and overridden endpoints, runtime ownership, read-only state, and existing connection/read-limit settings.
- [x] 2.3 Initialize cached ADC only in `GcsFs`, support the installed metadata-server, gcloud ADC, and service-account-file sources, and fail GCS startup when ADC is unavailable.
- [x] 2.4 Implement one GCS-local authenticated dispatch, timeout, retry, response-body, and error-mapping path for JSON and XML requests without changing `S3Fs` dispatch.
- [x] 2.5 Add focused tests for endpoint replacement, missing bucket/ADC failures, token attachment and refresh, transient retry classification, permission errors, and credential-safe logs.

## 3. Implement GCS DFS and Object Operations

- [x] 3.1 Implement prefixed file keys plus metadata-based existence, size, and object-size operations with existing not-found semantics.
- [x] 3.2 Implement full reads, size-hinted reads, and ranged reads with existing memory accounting and per-client read-throughput limiting.
- [x] 3.3 Implement create, put, delete, and permanent-delete operations, including read-only rejection and GCS storage-class mapping.
- [x] 3.4 Implement paginated object and folder listing with stable continuation and conversion to the existing `ListObjectContent` contract.
- [x] 3.5 Implement GCS rewrite/copy to completion for supported same-scope sources and return an explicit unsupported error for unimplemented exotic forms.
- [x] 3.6 Implement the synchronous `ObjectStorage` methods by reusing the GCS async operations and runtime rather than duplicating request logic.
- [x] 3.7 Add mock-server tests for exact bytes, ranges, size hints, prefix layout, pagination, copy/rewrite continuation, storage classes, read-only mode, and non-retryable failures.

## 4. Implement Bounded GCS Multipart Upload

- [x] 4.1 Implement OAuth-authenticated GCS XML multipart begin, numbered part upload, completion, and abort operations behind the existing `Dfs` methods.
- [x] 4.2 Preserve returned ETags, validate and sort completion parts by part number, and reject missing, duplicate, or invalid part metadata without exposing a successful final object.
- [x] 4.3 Add `MultiPartUploader` tests covering parallel/out-of-order completion, a permanent part failure, explicit abort, and drop-triggered abort without assembling the whole object in memory.

## 5. Add GCS Logical Deletion and GC

- [x] 5.1 Add default-unsupported fallible GC mark and conditional-delete methods to `Dfs`, then implement GCS logical remove, `is_removed`, retain, and delete-if-marked-before using current metadata plus generation/metageneration preconditions.
- [x] 5.2 Make dfsgc permit configured permanent deletion only for `backend=gcs`, leaving the existing S3/OSS production validation and lifecycle behavior unchanged.
- [x] 5.3 Make GCS dfsgc report a missing permanent-deletion lifetime as an operational misconfiguration while preserving logically removed objects.
- [x] 5.4 Add two-pass GC tests for failed marking, grace period, retain-on-reference, retain/re-remove after listing, object replacement, conditional permanent delete, and unchanged S3/OSS behavior.

## 6. Wire Every Provider-Neutral Consumer

- [x] 6.1 Export `GcsFs` and add exact `gcs` branches to `new_dfs_from_config` and `new_object_storage_from_config` without changing the fallback branch.
- [x] 6.2 Add an exact GCS branch to TiKV server startup before the existing builtin/memory/S3 logic and test that an empty GCS endpoint still constructs `GcsFs`.
- [x] 6.3 Audit cloud worker, Native BR, dfsgc, and `cse-ctl` storage construction; switch only provider-neutral direct `S3Fs` uses to the factory and keep the explicit S3 permission test S3-only.
- [x] 6.4 Preserve Native BR S3 override behavior and add explicit GCS gating/errors for unsupported cross-provider or exotic-source operations.
- [ ] 6.5 Add component-level tests proving a GCS configuration stays GCS-backed through server, worker, generic tooling, same-scope backup/restore, and remote-cache wrappers.

## 7. Document and Gate the GCP Rollout

- [x] 7.1 Update affected maintainer guides with the GCS backend boundary, ADC sources, metadata GC invariant, and old-binary fallback risk.
- [x] 7.2 Document the GCP runtime contract: existing field mapping, Workload Identity/IAM permissions, dfsgc lifetime and health alerts, supported workflows, and unsupported exotic copy.
- [ ] 7.3 In the owning GCP control plane, emit `DFS_BACKEND=gcs` only for new GCP pools after every component satisfies the minimum-image gate; add a downgrade guard and mixed-version rejection test.
- [ ] 7.4 Add control-plane render tests proving GCP receives only the existing bucket/prefix/endpoint fields plus `DFS_BACKEND=gcs`, while AWS and Alibaba manifests remain byte-for-byte unchanged.
- [x] 7.5 Define rollback to a known-good GCS-aware image with `backend=gcs`; forbid switching a populated GCS cluster to `s3` or an unaware binary.

## 8. Qualify and Verify

- [ ] 8.1 Run focused `kvengine`, cloud-server, worker, Native BR, cse-ctl, dfsgc, multipart, and existing OSS/S3 tests sequentially, including the required `testexport` feature where applicable.
- [ ] 8.2 Run a real-GCS qualification on GKE Workload Identity covering ADC, write/read/range/list/copy, multipart, logical remove, retain, grace-period GC, restart, and token refresh.
- [ ] 8.3 Compare AWS and Alibaba request/config regression evidence and confirm no GCS code, ADC probe, metric-label change, or new background work appears on their paths.
- [x] 8.4 Run `make format`, then `make clippy`, and resolve every warning because the implementation touches Rust and Cargo files.
- [ ] 8.5 Run OpenSpec validation and record the minimum supported image version, GCS qualification result, remaining unsupported workflows, and rollout/rollback evidence before enabling customer traffic.
