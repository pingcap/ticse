# Deploy Cloud Storage Engine locally

This document only covers the minimal local deployment path that has been
validated end to end:

1. build TiDB, PD, and Cloud Storage Engine
2. start MinIO as the object storage backend
3. prepare the TiDB, CSE, and PD config files
4. start a local cluster with `tiup playground`
5. verify TiDB SQL and MinIO object writes

The minimal cluster below needs only TiDB, PD, CSE, and MinIO. Sections 6 and 7
add an optional worker and Columnar TiFlash after the core cluster works.

## 1. Build the binaries

The examples below assume these three repositories are sibling directories:

```text
../tidb
../pd
../cloud-storage-engine
```

If your layout is different, adjust the binary paths in the later `tiup
playground` command. Use CSE `cloud-engine` with the 26.3 source line
(`release-nextgen-202603`) for TiDB and PD.

### TiDB

Build TiDB with NextGen enabled:

```bash
cd ../tidb
NEXT_GEN=1 make server
```

Expected binary:

```bash
../tidb/bin/tidb-server
```

### Cloud Storage Engine

Build the Cloud Storage Engine server from this repository:

```bash
# switch to the root directory of the cloud-storage-engine repo
cd ../cloud-storage-engine
make build RELEASE_VERSION=26.3.99
```

Expected binary:

```bash
target/debug/tikv-server
```

Notes:

- make sure `protoc` is installed and is not older than protobuf 3.x
- `RELEASE_VERSION=26.3.99` matches this source tree's Cargo version; adjust it for other release checkouts
- if you use `make release`, the binary is typically `target/release/tikv-server`

### PD

Build PD with NextGen enabled:

```bash
cd ../pd
DASHBOARD=0 NEXT_GEN=1 make pd-server
```

Expected binary:

```bash
../pd/bin/pd-server
```

Notes:

- `NEXT_GEN=1 make` may try to download TiDB Dashboard assets from GitHub
- `DASHBOARD=0` avoids that extra dependency and is sufficient for local deployment

## 2. Start MinIO

```bash
mkdir -p ~/tidbx_s3/cse-test
MINIO_REGION=local minio server ~/tidbx_s3
```

Use these local values in the examples below:

- endpoint: `http://127.0.0.1:9000`
- access key: `minioadmin`
- secret key: `minioadmin`
- bucket: `cse-test`

`~/tidbx_s3` is a local MinIO data directory, not the DFS object prefix. For an
existing deployment, keep its current data directory and TiUP tag. The DFS
prefix `tikv` below is unchanged.

## 3. Prepare the config files

### `tikv.toml`

```toml
[storage]
reserve-space = 0
api-version = 2
enable-ttl = true

[dfs]
prefix = "tikv"
s3-endpoint = "http://127.0.0.1:9000"
s3-key-id = "minioadmin"
s3-secret-key = "minioadmin"
s3-bucket = "cse-test"
s3-region = "local"

[kvengine]
build-columnar = true
build-fts-index = true
```

CSE enables both builds by default, but older versions default to `false`.
If CSE tracks any full-text indexes, explicitly set both options to `true` on
every TiKV store that can become a leader. Apply these settings before any
upgrade or rollback and keep them enabled for as long as CSE tracks the
indexes. If a leader stops indexing, compaction can cause full-text queries
to miss rows even after indexing resumes.

Only deployments without tracked full-text indexes can opt out. Set
`build-fts-index = false` to disable indexing alone. To disable columnar builds,
set both options to `false` because full-text indexing requires columnar tables.

### `pd.toml`

```toml
[keyspace]
pre-alloc = ["SYSTEM", "keyspace1", "keyspace2"]
```

### `tidb.toml`

Use a normal keyspace for SQL:

```toml
keyspace-name = "keyspace1"

[security]
enable-sem = false
```

### `tidb-system.toml`

A separate TiDB initializes and serves the internal SYSTEM keyspace, which is
required before a normal keyspace can start:

```toml
keyspace-name = "SYSTEM"

[security]
enable-sem = false
```

`tikv-worker-url` is omitted until a worker is added. Existing SYSTEM tables
remain in SYSTEM; selecting `keyspace1` does not migrate their data.

## 4. Start a local cluster with TiUP playground

Use the public TiUP playground dependency:

```bash
tiup install playground:v1.17.1
```

These examples pin the cluster version argument to `v26.3.99` and use local
binaries for every enabled component. Keep all `--*.binpath` flags; components
without one are resolved from the TiUP mirror.

`--mode tidb-x` starts both TiDB roles in one run. Prepare both config files
above; the `keyspace1` TiDB waits for SYSTEM bootstrap.

```bash
tiup playground:v1.17.1 v26.3.99 --tag tidbx \
  --mode tidb-x --db 1 --db.port 4000 --db.system 1 --db.system.port 4001 \
  --pd 1 --kv 1 \
  --tikv.worker 0 --tikv.columnar=false \
  --cse.s3_endpoint http://127.0.0.1:9000 --cse.bucket cse-test \
  --db.system.config ./tidb-system.toml \
  --db.config ./tidb.toml --db.binpath ../tidb/bin/tidb-server \
  --kv.config ./tikv.toml --kv.binpath ./target/debug/tikv-server \
  --pd.config ./pd.toml --pd.binpath ../pd/bin/pd-server \
  --tiflash 0 --tiflash.write 0 --tiflash.compute 0 \
  --without-monitor
```

Notes:

- SQL uses `keyspace1` on port 4000; port 4001 serves internal SYSTEM
- `--db.system.binpath` defaults to `--db.binpath`
- the minimal deployment has no worker or TiFlash
- press Ctrl+C to stop the playground; reuse the same tag to keep its data
- `--without-monitor` keeps the first run smaller and faster
- if you hit a transient `PD server timeout`, stop the playground and start it again

## 5. Verify the deployment

### Check that TiDB is up

TiUP normally assigns status port `10080` to SYSTEM and `10081` to `keyspace1`.
If those ports are occupied, use the port in the normal TiDB process's
`--status` argument.

```bash
curl http://127.0.0.1:10081/status
```

### Check basic SQL

```bash
mysql -h 127.0.0.1 -P 4000 -u root -e "select version(); show databases;"
```

### Check read/write

```bash
mysql -h 127.0.0.1 -P 4000 -u root -e "\
create database if not exists cse_deploy_test; \
use cse_deploy_test; \
create table if not exists t(a int primary key, b varchar(32)); \
insert into t values (1,'x') on duplicate key update b=values(b); \
select * from t;"
```

### Check that Cloud Storage Engine wrote objects to MinIO

```bash
find ~/tidbx_s3/cse-test -type f | sed -n '1,20p'
```

You should see SST objects created under the configured DFS prefix.

## 6. Add a worker

The worker handles ANALYZE and compaction; ordinary DAG queries stay on CSE.
This section does not require TiFlash. The CSE build in section 1 also produces
`target/debug/tikv-worker`.

### Prepare the config files

Keep the section 1–5 files for the minimal cluster. Create
`tikv-with-worker.toml` to enable worker routing:

```toml
[storage]
reserve-space = 0
api-version = 2
enable-ttl = true

[dfs]
prefix = "tikv"
s3-endpoint = "http://127.0.0.1:9000"
s3-key-id = "minioadmin"
s3-secret-key = "minioadmin"
s3-bucket = "cse-test"
s3-region = "local"
remote-compactor-addr = "http://127.0.0.1:19000/compact"

[kvengine]
build-columnar = true
build-fts-index = true
remote-worker-addr = "http://127.0.0.1:19000/coprocessor"
remote-coprocessor-addr = ""
```

To change the configured compactor on a running store, send
`{"dfs.remote-compactor-addr":"http://127.0.0.1:19000/compact"}` to its status
server with `POST /config`. Use an `http://` compactor URL when
`security.ca-path` is empty and `https://` when it is set. The URL must have a
host and any explicit port must be valid. An empty string clears the configured
URL in either mode.
Startup enforces the same URL and transport rules. Before upgrading a store
with an invalid `[dfs] remote-compactor-addr`, correct or clear it in the
store configuration file so the store can start.
`GET /config` shows that setting; `GET /kvengine/compactor` also includes
independently registered workers. Successful updates persist to the writable
store config file and are read from it on restart.

Create `tidb-with-worker.toml`:

```toml
keyspace-name = "keyspace1"
tikv-worker-url = "127.0.0.1:19000"

[security]
enable-sem = false
```

### Start the cluster with a worker

Stop the minimal playground with Ctrl+C, then run this from the CSE repository
root. Reuse the same tag, bucket, and PD config to preserve the existing data.
TiUP supplies the worker's PD and S3 settings.

```bash
tiup playground:v1.17.1 v26.3.99 --tag tidbx \
  --mode tidb-x --db 1 --db.port 4000 --db.system 1 --db.system.port 4001 \
  --pd 1 --kv 1 \
  --tikv.worker 1 --tikv.columnar=false \
  --cse.s3_endpoint http://127.0.0.1:9000 --cse.bucket cse-test \
  --db.system.config ./tidb-system.toml \
  --db.config ./tidb-with-worker.toml --db.binpath ../tidb/bin/tidb-server \
  --kv.config ./tikv-with-worker.toml --kv.binpath ./target/debug/tikv-server \
  --pd.config ./pd.toml --pd.binpath ../pd/bin/pd-server \
  --tikv.worker.binpath ./target/debug/tikv-worker \
  --tiflash 0 --tiflash.write 0 --tiflash.compute 0 --without-monitor
```

### Check the worker

```bash
curl -fsS http://127.0.0.1:19000/metrics >/dev/null
```

Rerun the section 5 SQL checks after adding the worker.

## 7. Add Columnar TiFlash

Columnar needs the worker for schema management and compaction. Start from the
working worker deployment in section 6; this section adds one TiFlash compute
node and keeps the existing cluster data.

### Build TiFlash

Place the public [`pingcap/tiflash`](https://github.com/pingcap/tiflash)
repository next to the CSE repository:

```text
parent/
  cloud-storage-engine/
  tiflash/
```

Use the CSE source tree built in section 1 with public TiFlash
[`ab0175b144`](https://github.com/pingcap/tiflash/commit/ab0175b144b82cb713983cc1c87947084c0d121c)
from `release-nextgen-202603`.

In a fresh TiFlash checkout, link the supplied complete CSE source tree and
skip both private CSE submodules:

```bash
cd ../tiflash
git checkout ab0175b144b82cb713983cc1c87947084c0d121c
git config submodule.contrib/cloud-storage-engine.update none
git config submodule.contrib/tiflash-proxy-next-gen.update none
ln -s "$(realpath ../cloud-storage-engine)" contrib/cloud-storage-engine
git submodule update --init --recursive
```

If `contrib/cloud-storage-engine` already exists, keep a backup before replacing
it with the local source link. Columnar's Cargo path patches use that directory.
Keep the supplied CSE `Cargo.lock`.

This TiFlash commit has compatibility issues with this CSE source tree;
apply the following temporary workaround before building:

```bash
cd contrib/tiflash-columnar-hub
sed -i 's/rev = "107095f"/rev = "d80b6c5e7821b55f78092caead501ab0f00102da"/' Cargo.toml
sed -i '/^[[:space:]]*read_columnar: true,$/a\                    prepare_on_caller: false,' hub-runtime/src/cloud_helper.rs
cargo update -p tantivy --precise ee0e1088d2326ac65ba12d2a90134e9f530a95f6
cd ../..
```

Use LLVM 17, libc++, CMake, Ninja, and the repository's Rust toolchains. Build
Columnar mode with its internal proxy:

```bash
CC=clang CXX=clang++ cmake -S . -B build-columnar -GNinja \
  -DCMAKE_BUILD_TYPE=Release -DENABLE_TESTS=OFF \
  -DENABLE_NEXT_GEN=ON -DENABLE_NEXT_GEN_COLUMNAR=ON \
  -DUSE_INTERNAL_TIFLASH_PROXY=ON -DUSE_LIBCXX=ON
cmake --build build-columnar --target dtpb -j 12
cmake --build build-columnar --target tiflash -j 12
cmake --install build-columnar --component=tiflash-release \
  --prefix "$PWD/build-columnar/artifacts"
```

Expected binary:

```bash
../tiflash/build-columnar/artifacts/tiflash
```

Keep the installed binary with its adjacent shared libraries.

### Prepare the config files

Reuse `pd.toml` and `tikv-with-worker.toml` from section 6 with
`build-columnar = true`. Create `tidb-columnar.toml`:

```toml
keyspace-name = "keyspace1"
tikv-worker-url = "127.0.0.1:19000"
split-table = false

[cse]
columnar-store-type = "columnar"

[security]
enable-sem = false
```

Create `tikv-worker-columnar.toml` to enable schema management:

```toml
[schema-manager]
enabled = true
keyspace-refresh-interval = "3s"
```

Create `tiflash.toml` from the CSE repository root. The proxy reuses the CSE
config for the same DFS prefix and S3 settings:

```bash
cat > tiflash.toml <<EOF
[storage]
api_version = 2

[storage.remote.cache]
capacity = 1073741824

[flash]
use_columnar = true

[flash.proxy]
config = "$PWD/tikv-with-worker.toml"
EOF
```

### Start the cluster with Columnar TiFlash

Stop the worker playground with Ctrl+C, then run this from the CSE repository
root. Keep the same tag and S3 bucket:

```bash
tiup playground:v1.17.1 v26.3.99 --tag tidbx \
  --mode tidb-x --db 1 --db.port 4000 --db.system 1 --db.system.port 4001 \
  --pd 1 --kv 1 \
  --tikv.worker 1 --tikv.columnar \
  --cse.s3_endpoint http://127.0.0.1:9000 --cse.bucket cse-test \
  --db.system.config ./tidb-system.toml \
  --db.config ./tidb-columnar.toml --db.binpath ../tidb/bin/tidb-server \
  --kv.config ./tikv-with-worker.toml --kv.binpath ./target/debug/tikv-server \
  --pd.config ./pd.toml --pd.binpath ../pd/bin/pd-server \
  --tikv.worker.config ./tikv-worker-columnar.toml \
  --tikv.worker.binpath ./target/debug/tikv-worker \
  --tiflash.write 0 --tiflash.compute 1 \
  --tiflash.compute.config ./tiflash.toml \
  --tiflash.compute.binpath ../tiflash/build-columnar/artifacts/tiflash \
  --without-monitor
```

### Verify TiFlash MPP

Enable a TiFlash replica for the section 5 test table:

```bash
mysql -h 127.0.0.1 -P 4000 -u root -e "ALTER TABLE cse_deploy_test.t SET TIFLASH REPLICA 1; SELECT TABLE_NAME, AVAILABLE FROM information_schema.tiflash_replica WHERE TABLE_SCHEMA='cse_deploy_test';"
```

Wait until `AVAILABLE=1`, then force a TiFlash MPP query:

```bash
mysql -h 127.0.0.1 -P 4000 -u root <<'SQL'
SET SESSION tidb_allow_mpp=ON;
SET SESSION tidb_enforce_mpp=ON;
SET SESSION tidb_isolation_read_engines='tiflash';
EXPLAIN SELECT COUNT(*) FROM cse_deploy_test.t;
SELECT COUNT(*) FROM cse_deploy_test.t;
SQL
```

Expected: the plan contains `mpp[tiflash]` and the count is `1`. Restart the same
tagged playground and rerun the MPP block to check that data is preserved.
