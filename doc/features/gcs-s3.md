# GCS through the S3 DFS

Set `dfs.backend = "s3"` and `dfs.s3-endpoint = "https://storage.googleapis.com"`.
An empty signing region becomes `auto`, and requests use path-style addressing,
which GCS needs for domain-named buckets.

## Authentication

Set `DFS_GCS_AUTH_MODE=oauth`. Each process then sends its own Google access
token as `Authorization: Bearer`, taken from the ambient credentials - Workload
Identity on GKE - and signs nothing. No credential is stored in configuration.

A static key in `DFS_S3_KEY_ID` / `DFS_S3_SECRET_KEY` still takes precedence and
is signed with SigV4, so a deployment that needs to pin one can.

The bearer token is a credential in plain text, so an `http://` endpoint with
OAuth is refused rather than sent.

## Logical deletion

Deleting a file stamps `x-goog-custom-time` with the moment of deletion. That is
the whole marker: a `daysSinceCustomTime` rule on the bucket matches it, and the
engine reads the same stamp back to tell a deleted object from a live one.

It has to be a timestamp rather than a tag because a GCS lifecycle rule cannot
select on custom metadata. Its conditions are age, creation time, custom time,
prefix and suffix, storage class, size and version count, and nothing else.

Objects marked by a version that also wrote `x-goog-meta-deleted: true` are
still recognised by that metadata, so writers could stop setting it without a
flag day.

`cse-ctl dfs-gc` only marks, as on every other provider; `permanently_remove` is
forbidden on GCS and `--gc-lifetime` is not set in production. The bucket rule
does the deleting. An object that was never marked has no custom time, and that
condition never matches it at any age, which is what keeps a live SST safe.

Set the rule's window to cover the deployment's backup and restore retention.

## Undoing a deletion

Clearing the stamp takes a rewrite. On GCS a copy whose source and destination
name the same object is an in-place metadata update, which custom time survives,
and a metadata update can neither remove it nor move it backwards.

`retain_file` therefore pins `x-goog-copy-source-generation`, which makes the
same request a rewrite. That clears the timestamp, and fails with 404 instead of
clobbering the object if it changed since the generation was read.

A file left with a stale custom time would keep the lifecycle rule armed while
in use, and could never be marked again: the next deletion would have to move
custom time backwards.

## Refreshing lifecycle clocks

`refresh_object_timestamp` (used by rfengine lightweight-backup init when
`snapshot_refresh_interval` is set) must also pin `x-goog-copy-source-generation`.
Without it a same-key copy only advances XML `LastModified`; GCS lifecycle age
is measured from `timeCreated`, and any existing Custom-Time stays in place.
A generation-pinned rewrite creates a new generation so those clocks reset.

## Write integrity

Every object write carries a checksum that GCS recomputes and compares, so a
write corrupted in transit is rejected rather than stored. A mismatch fails the
request with `CrcMismatch` and the object does not appear.

GCS verifies CRC-32C (Castagnoli) under `x-goog-hash`, while AWS verifies CRC-32
(ISO-HDLC) under `x-amz-checksum-crc32`. Those are different numbers over the
same bytes, so `PutChecksum` carries the polynomial alongside the value and the
header follows from the variant. GCS ignores the AWS header outright: sending it
there returns 200 and checks nothing.

Multipart parts take the same path, and GCS checks each part as it is uploaded,
so the completion request repeats the checksum only for AWS.

References: [lifecycle conditions](https://docs.cloud.google.com/storage/docs/lifecycle#conditions),
[object metadata](https://docs.cloud.google.com/storage/docs/metadata).
