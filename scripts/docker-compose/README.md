# TiDB NextGen Local Docker Compose

This directory starts a local non-TLS TiDB NextGen cluster with one PD, three TiKV stores, one default `tikv-worker`, one coprocessor worker, one `SYSTEM` TiDB, one `local_normal` TiDB, and MinIO-backed DFS/S3.

## Start

```bash
cd scripts/docker-compose
docker compose up -d
```

## Resource Limits

PD, all three TiKV stores, both TiKV worker containers, and both TiDB containers are limited to `4.0` CPUs and `8G` memory in `docker-compose.yml`.

If the cluster is already running, recreate it so the runtime applies the new limits. This preserves named volumes and works with Docker Compose and Podman Compose:

```bash
docker compose down
docker compose up -d
```

Docker Engine and cgroups-v2/rootful Podman apply these limits. Rootless Podman on cgroups-v1 accepts the compose file but logs that resource limits are ignored.

## Test A Local TiKV Build

From the repository root, build debug `tikv-server` and `tikv-worker` binaries and place them into a local image based on the release NextGen TiKV image:

```bash
make build-compose-tikv-image
```

By default this builds:

```text
tikv:compose-debug
```

Run the compose cluster with that image:

```bash
cd scripts/docker-compose
export TIKV_COMPOSE_IMAGE=tikv:compose-debug
docker compose down
docker compose up -d
```

The local image replaces `/tikv-server` and `/tikv-worker`. It inherits the rest of the filesystem from `hub-zot.pingcap.net/mirrors/tidbx/tikv/tikv/image:release-nextgen-202603`.

Useful overrides:

```bash
TIKV_COMPOSE_IMAGE=my-tikv:test make build-compose-tikv-image
TIKV_COMPOSE_BASE_IMAGE=hub-zot.pingcap.net/mirrors/tidbx/tikv/tikv/image:release-nextgen-202603 make build-compose-tikv-image
```

## Classic Restore Prepare Smoke

The Classic Restore Prepare endpoint is disabled in the default worker config.
It shares the Worker's HTTP/TLS listener with compaction. The separate Compose
override opts in for an isolated local cluster and works with debug or release
images. Local source backends remain restricted to debug and test builds.

Build and verify an explicitly named debug image from the repository root:

```bash
export TIKV_COMPOSE_IMAGE="tikv:classic-restore-$(git rev-parse --short HEAD)"
make build-compose-tikv-image
docker image inspect "$TIKV_COMPOSE_IMAGE" --format '{{.Id}} {{.Created}}'
docker run --rm --entrypoint /bin/sh "$TIKV_COMPOSE_IMAGE" -ec \
  '/tikv-server --version; /tikv-worker --help >/dev/null'
```

Start or refresh the cluster with both Compose files. `down` preserves the
named PD, TiKV, worker, and MinIO volumes; do not add `-v` for this workflow.

```bash
cd scripts/docker-compose
docker compose \
  -f docker-compose.yml \
  -f docker-compose.classic-restore.yml \
  down
TIKV_COMPOSE_IMAGE="$TIKV_COMPOSE_IMAGE" docker compose \
  -f docker-compose.yml \
  -f docker-compose.classic-restore.yml \
  up -d
```

The override exposes only `127.0.0.1:${CLASSIC_RESTORE_WORKER_PORT:-19000}` and
mounts `configs/tikv-worker-classic-restore.toml`. Set `TIKV_COMPOSE_IMAGE` to the
image under test; the build command above produces a debug image, so use an
optimized release image when measuring performance. Remove the obsolete
`test-only-allow-unauthenticated-http` setting from older override configs.

Once the cluster is healthy, run the real MinIO source-to-target smoke test
from the repository root:

```bash
export TIKV_COMPOSE_IMAGE=tikv:classic-restore-$(git rev-parse --short HEAD)
./scripts/docker-compose/run-classic-restore-prepare-smoke.sh
```

The script does not build an image, recreate containers, or delete volumes. It
first confirms that all TiKV-side containers use `TIKV_COMPOSE_IMAGE`, obtains
the exact uint64 cluster ID from PD, and runs only the ignored integration test
`classic_restore_prepare::test_classic_restore_prepare_compose_smoke`. The test
uploads a unique Legacy SST fixture through the host MinIO endpoint, while the
Worker downloads it through the internal MinIO service name.

The source and target share the existing `tidbcloud-local-dfs` bucket but are
isolated by key prefix:

```text
source: classic-restore-smoke/<unique-run>/...
target: cse/...
```

The Classic Restore override replaces only `tikv-worker`'s ambient AWS
endpoint, credentials, and region with unusable sentinel values. The target DFS
continues to use the explicit settings in
`configs/tikv-worker-classic-restore.toml`, while source access must use the
valid S3 settings carried by the JSON request. The smoke script verifies the
sentinels are active before it sends the request, so a successful source
download cannot be explained by ambient AWS fallback.

The script waits for the one-shot MinIO bucket initializer, verifies that the
Worker leaves no non-directory entries under either importer staging
directory, and scans only the log lines appended during the request. It fails
without printing matching content if a credential, cipher, or source-object
marker appears.
Worker application logs are stored in
`/var/log/tikv-worker/tikv-worker.log`, not primarily in Compose stdout.

The following environment variables override transport or per-run values when
needed:

```text
CLASSIC_RESTORE_WORKER_PORT
CLASSIC_RESTORE_COMPOSE_MINIO_ENDPOINT
CLASSIC_RESTORE_COMPOSE_SOURCE_ENDPOINT
CLASSIC_RESTORE_COMPOSE_PREFIX
CLASSIC_RESTORE_COMPOSE_CIPHER_MARKER
```

The bucket, region, and MinIO access tuple are fixed by
`configs/tikv-worker-classic-restore.toml`. The smoke script rejects different
values rather than testing a source request against a mismatched target DFS.

This smoke path uses toy data and local static MinIO credentials. It verifies
the production S3 request shape and target DFS APIs, but it is not evidence of
production HTTP authentication, temporary-credential rotation, or encrypted
importer staging.

## RestoreRegion End-to-End Acceptance

The generated gRPC client acceptance requires the additional registration
profile. Build and verify the debug image as above, then refresh using all three
files (retain the existing named volumes):

```bash
cd scripts/docker-compose
docker compose -f docker-compose.yml -f docker-compose.classic-restore.yml \
  -f docker-compose.restore-region.yml down
TIKV_COMPOSE_IMAGE="$TIKV_COMPOSE_IMAGE" docker compose \
  -f docker-compose.yml -f docker-compose.classic-restore.yml \
  -f docker-compose.restore-region.yml up -d
```

This profile publishes TiKV gRPC ports on `127.0.0.1:20161..20163`, removes the
static compactor fallback from temporary TiKV configs, and enables registration
on the restore-enabled Worker. Its numeric listen address is resolved at startup
so it advertises an address reachable from TiKV. The coprocessor Worker remains
unregistered. No base configuration or named-volume data is rewritten.

From the repository root:

```bash
./scripts/docker-compose/run-classic-restore-region-smoke.sh
```

The runner verifies image identities and the registered Worker list on every
Store, compiles and discovers the ignored normal test, and runs exactly
`classic_restore_region::test_classic_restore_region_compose_normal_and_empty`
with a 20-minute execution deadline. This is the current normal-flow acceptance;
duplicate restore is a known issue deferred to later work. The test uploads
genuine write/default SSTs to a unique
MinIO source prefix and pre-splits unique keys inside the existing `local_normal`
transactional keyspace. The runner reads its actual nonzero ID and enabled state
from PD; the backup uses a distinct source keyspace prefix to exercise rewrite.
Restore operations use `ImportSstClient::restore_region`; the test
never calls Prepare, Download, or MultiIngest directly. It checks short/long
values, rewrite and half-open boundaries, transfers leadership to all three
peers and reads through each, and checks a zero-output Region. Logs identify each
verified Region and leader Store. Fixture objects
and restored test keys remain isolated for diagnostics; the runner does not
delete volumes, reset the cluster, or claim cleanup/GC protection is tested.

To run the normal test followed by the known-failing duplicate-restore regression:

```bash
./scripts/docker-compose/run-classic-restore-region-smoke.sh --include-known-issues
```

The retry regression remains available and its failure is propagated as a
nonzero exit status; it is not counted as a pass or suppressed. The default
runner excludes this deferred scenario. `--help` prints usage before environment
checks, and unknown or repeated options are rejected.

After exporting the same `CLASSIC_RESTORE_COMPOSE_*` environment as the runner,
each behavior can also be executed separately for diagnosis:

```bash
cargo test --package tests --test cloud_engine --features testexport \
  classic_restore_region::test_classic_restore_region_compose_normal_and_empty -- \
  --exact --ignored --nocapture --test-threads=1
cargo test --package tests --test cloud_engine --features testexport \
  classic_restore_region::test_classic_restore_region_compose_retry -- \
  --exact --ignored --nocapture --test-threads=1
```

The normal test covers three leaders and zero output independently of retry.
The retry test creates a separate fixture and repeats the same restore before
checking all rows. Its known failure remains recorded for a later fix; passing
the default runner establishes the normal flow, not duplicate-restore correctness.
The separate `test_classic_restore_legacy_redownload_compose` experiment remains
available to compare the old Download/MultiIngest behavior.

This is the real-chain part of R3 acceptance. The separately targeted
`classic_restore_region_errors` integration tests cover controlled failures and
Store concurrency; passing only this script is not the entire R3 acceptance.

## Stop And Clean

```bash
cd scripts/docker-compose
docker compose down
docker compose down -v
```

The first command stops containers but keeps volumes. The second command removes the persistent PD, TiKV, worker, and MinIO volumes.

## Connect

System keyspace TiDB:

```bash
mysql -h 127.0.0.1 -P 4000 -u root
```

Normal keyspace TiDB:

```bash
mysql -h 127.0.0.1 -P 4001 -u root
```

Smoke SQL for both:

```sql
SELECT VERSION();
SHOW DATABASES;
CREATE DATABASE IF NOT EXISTS compose_smoke_test;
USE compose_smoke_test;
CREATE TABLE IF NOT EXISTS t (id BIGINT PRIMARY KEY, v VARCHAR(64));
INSERT INTO t VALUES (1, 'ok') ON DUPLICATE KEY UPDATE v = VALUES(v);
SELECT * FROM t;
```

## Validation

```bash
docker compose ps
docker compose logs -f pd
docker compose logs -f tikv-1
docker compose logs -f tikv-worker
docker compose logs -f copr-worker
docker compose logs -f tidb-system
docker compose logs -f tidb-normal
```

## Log Files

The compose startup commands create log directories before launching each daemon. Main component logs are written to:

```text
pd:           /var/log/pd/pd.log
tikv-1:       /var/log/tikv/tikv.log
tikv-2:       /var/log/tikv/tikv.log
tikv-3:       /var/log/tikv/tikv.log
tikv-worker:  /var/log/tikv-worker/tikv-worker.log
copr-worker:  /var/log/tikv-worker/copr-worker.log
tidb-system:  /var/log/tidb/tidb.log
tidb-normal:  /var/log/auditlog/tidb.log
```

TiDB slow logs remain separate:

```text
tidb-system:  /var/log/tidb/slowlog
tidb-normal:  /var/log/auditlog/slowlog
```

Tail them from the running containers:

```bash
docker compose exec pd sh -lc 'tail -n 100 /var/log/pd/pd.log'
docker compose exec tikv-1 sh -lc 'tail -n 100 /var/log/tikv/tikv.log'
docker compose exec tikv-worker sh -lc 'tail -n 100 /var/log/tikv-worker/tikv-worker.log'
docker compose exec copr-worker sh -lc 'tail -n 100 /var/log/tikv-worker/copr-worker.log'
docker compose exec tidb-system sh -lc 'tail -n 100 /var/log/tidb/tidb.log'
docker compose exec tidb-normal sh -lc 'tail -n 100 /var/log/auditlog/tidb.log'
```

PD checks:

```bash
docker compose exec pd /pd-ctl -u http://pd:2379 member
docker compose exec pd /pd-ctl -u http://pd:2379 store
docker compose exec pd /pd-ctl -u http://pd:2379 keyspace list
```

MinIO bucket checks:

```bash
docker compose exec minio sh -lc 'ls -1 /data | sort'
docker compose exec minio sh -lc 'curl -fsS http://127.0.0.1:9000/minio/health/live'
```

Expected buckets:

```text
tidbcloud-local-dfs
tidbcloud-local-global-sort
tidbcloud-local-metering
```

## Keyspace Bootstrap

`create-keyspace` runs after PD is healthy and before `tidb-normal` starts. `tidb-normal` also waits for `tidb-system` to become healthy, because the normal-keyspace TiDB startup checks that the `SYSTEM` keyspace has completed TiDB bootstrap. The keyspace bootstrap service uses the branch-verified PD CLI syntax:

```bash
/pd-ctl -u http://pd:2379 keyspace create local_normal --config gc_management_type=keyspace_level
```

The script is idempotent. It first waits for `SYSTEM`, skips creation when `local_normal` already exists, then verifies both keyspaces are visible and that `gc_management_type=keyspace_level` appears in the keyspace list output.

## DFS And S3 Variables

The cloud-storage-engine branch reads DFS settings from `components/kvengine/src/dfs/config.rs`. The compose file sets these for TiKV, `tikv-worker`, `copr-worker`, and TiDB containers:

```text
DFS_BACKEND=s3
DFS_PREFIX=cse
DFS_S3_BUCKET=tidbcloud-local-dfs
DFS_S3_ENDPOINT=http://minio:9000
DFS_S3_KEY_ID=minioadmin
DFS_S3_SECRET_KEY=minioadmin
DFS_S3_REGION=us-west-2
DFS_REMOTE_COMPACTOR_ADDR=http://tikv-worker:19000/compact
DFS_ALLOW_FALLBACK_LOCAL=false
```

`DFS_S3_ENDPOINT`, `DFS_S3_KEY_ID`, and `DFS_S3_SECRET_KEY` are required for local MinIO because there is no AWS IAM role. The endpoint includes a port, so the TiKV S3 DFS client uses path-style-compatible addressing for MinIO. TiDB also gets AWS-compatible variables and its bootstrap SQL sets:

```sql
SET GLOBAL tidb_cloud_storage_uri = 's3://tidbcloud-local-global-sort/global-sort?access-key=minioadmin&secret-access-key=minioadmin&endpoint=http%3A%2F%2Fminio%3A9000&force-path-style=true&region=us-west-2';
```

TiDB source/tests on this branch accept `endpoint`, `access-key`, `secret-access-key`, `force-path-style`, and `region` URI parameters for S3-compatible storage.

MinIO is explicitly configured with `MINIO_REGION=us-west-2` and `MINIO_REGION_NAME=us-west-2`. Without that, MinIO reports the default bucket region as `us-east-1`, and TiDB rejects the `tidb_cloud_storage_uri` region check.

The compose file also clears inherited proxy variables and sets `NO_PROXY`/`no_proxy` for the local service names. This is required in proxy-enabled shells because PD and gRPC clients must not route `pd:2379`, `minio:9000`, or TiKV worker URLs through a host proxy.
