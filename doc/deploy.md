# Deploy Cloud Storage Engine Locally

This is a minimal local deployment guide for Cloud Storage Engine (CSE). The
recommended path is:

1. build TiDB, PD, and CSE TiKV
2. start MinIO as the object storage backend
3. prepare `tidb.toml`, `tikv.toml`, and `pd.toml`
4. start a local cluster with `tiup playground`
5. optionally add `tikv-worker` and TiFlash

## 1. Build the binaries

### TiDB

Build TiDB with NextGen enabled:

```bash
NEXT_GEN=1 make server
```

Expected binary:

```bash
tidb/bin/tidb-server
```

### CSE TiKV

Build TiKV from this repository:

```bash
make build
```

Expected binary:

```bash
target/debug/tikv-server
```

Notes:
- make sure `protoc` is installed and is not older than protobuf 3.x
- if you use `make release`, the binary is typically `target/release/tikv-server`

### PD

Build PD with the same NextGen switch style:

```bash
NEXT_GEN=1 make
```

### TiFlash (optional)

```bash
git submodule update --init --recursive
mkdir -p cmake-build-Debug
cd cmake-build-Debug
cmake .. -GNinja -DCMAKE_BUILD_TYPE=DEBUG -DENABLE_NEXT_GEN=1
ninja tiflash
```

Expected binary:

```bash
tiflash-cse/cmake-build-Debug/dbms/src/Server/tiflash
```

## 2. Start MinIO

```bash
mkdir -p ~/serverless_s3/cse-test
minio server ~/serverless_s3
```

Use these local values in the examples below:

- endpoint: `http://127.0.0.1:9000`
- access key: `minioadmin`
- secret key: `minioadmin`
- bucket: `cse-test`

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
```

### `pd.toml`

```toml
[keyspace]
pre-alloc = ["keyspace1", "keyspace2"]
```

### `tidb.toml`

For a simple local setup, start the first TiDB on `SYSTEM` keyspace:

```toml
keyspace-name = "SYSTEM"
tikv-worker-url = "http://127.0.0.1:19000"

[instance]
tidb_service_scope = "dxf_service"

[ratelimit]
full-speed = 1048576000
full-speed-capacity = 1048576000
low-speed-watermark = 1048576000000
block-write-watermark = 1048576000000

[security]
enable-sem = false
```

### `tikv-worker.toml` (optional)

```toml
[dfs]
prefix = "tikv"
s3-endpoint = "http://127.0.0.1:9000"
s3-key-id = "minioadmin"
s3-secret-key = "minioadmin"
s3-bucket = "cse-test"
s3-region = "local"

[ia]
mem-cap = "5GB"
disk-cap = "20GB"
```

### `tiflash.toml` (optional)

```toml
[flash.proxy]
config = "/data/deploy/tiflash-9000/conf/tiflash-learner.toml"

[storage]
api-version = 2
```

### `tiflash-learner.toml` (optional)

```toml
[raftstore]
apply-pool-size = 2
store-pool-size = 2

[dfs]
prefix = "tikv"
s3-endpoint = "http://127.0.0.1:9000"
s3-key-id = "minioadmin"
s3-secret-key = "minioadmin"
s3-bucket = "cse-test"
s3-region = "local"

[storage]
api-version = 2
enable-ttl = true
```

## 4. Start a local cluster with TiUP playground

### Minimal cluster: TiDB + PD + CSE TiKV

```bash
tiup playground v7.3.0 --tag serverless \
  --db.config ./tidb.toml --db.binpath ../tidb/bin/tidb-server \
  --kv.config ./tikv.toml --kv.binpath ../cloud-storage-engine/target/debug/tikv-server \
  --pd.config ./pd.toml --pd.binpath ../pd/bin/pd-server
```

### With TiFlash

```bash
tiup playground v7.3.0 --tag serverless \
  --db.config ./tidb.toml --db.binpath ../tidb/bin/tidb-server \
  --kv.config ./tikv.toml --kv.binpath ../cloud-storage-engine/target/debug/tikv-server \
  --pd.config ./pd.toml --pd.binpath ../pd/bin/pd-server \
  --tiflash.config ./tiflash.toml \
  --tiflash.binpath ../tiflash-cse/cmake-build-Debug/dbms/src/Server/tiflash
```

If you hit a transient `PD server timeout`, stop the playground and start it
again.

## 5. Start `tikv-worker` (optional)

If you want remote coprocessor or worker-side flows:

```bash
./target/debug/tikv-worker
```

Then add this to `tikv.toml`:

```toml
[kvengine]
remote-coprocessor-addr = "http://127.0.0.1:20001/coprocessor"
remote-coprocessor-min-blocks-size = 32768
```

If you also want IA, add:

```toml
[ia]
enabled = true
```

and keep `mem-cap` / `disk-cap` in `tikv-worker.toml`.

## 6. TiUP cluster deployment shape

For a TiUP cluster instead of a single-node playground, the important server
configs look like this:

```yaml
server_configs:
  tikv:
    storage.api-version: 2
    storage.enable-ttl: true
    dfs.prefix: "tikv"
    dfs.s3-endpoint: "http://127.0.0.1:9000"
    dfs.s3-key-id: "minioadmin"
    dfs.s3-secret-key: "minioadmin"
    dfs.s3-bucket: "cse-test"
    dfs.s3-region: "local"
  pd:
    keyspace.pre-alloc: ["cse-dedicated"]
  tidb:
    keyspace-name: "cse-dedicated"
  tiflash:
    storage.api-version: 2
  tiflash-learner:
    storage.api-version: 2
    storage.enable-ttl: true
    dfs.prefix: "tikv"
    dfs.s3-endpoint: "http://127.0.0.1:9000"
    dfs.s3-key-id: "minioadmin"
    dfs.s3-secret-key: "minioadmin"
    dfs.s3-bucket: "cse-test"
    dfs.s3-region: "local"
```

Typical workflow:

```bash
tiup cluster deploy dedicated-test v8.5.0 ./cluster.yml --ignore-config-check

tiup cluster patch dedicated-test ./tidb-server.tar.gz -R tidb --offline
tiup cluster patch dedicated-test ./tikv-server.tar.gz -R tikv --offline
tiup cluster patch dedicated-test ./tiflash-server.tar.gz -R tiflash --offline

tiup cluster start dedicated-test
```

## 7. Recommended first run

If this is your first local deployment, keep it simple:

1. start MinIO
2. build TiDB, PD, and CSE TiKV
3. start a playground without TiFlash and without `tikv-worker`
4. confirm TiDB/PD/TiKV boot successfully
5. add `tikv-worker`, IA, or TiFlash one by one only after the minimal cluster works
