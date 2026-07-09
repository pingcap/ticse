#!/usr/bin/env bash
# ─── Start cluster (MinIO + tiup playground) for chaos testing ───
#
# Starts a full CSE cluster: MinIO → PD → TiKV×2 → TiDB → Prometheus → Grafana.
# Configures 2F1A witness placement rules via PD API.
# Blocks until Ctrl+C; prints PD_ADDR for attaching chaos-test.
#
# Usage:
#   bash start-cluster.sh              # foreground until Ctrl+C
#
# Environment variables:
#   MINIO_BIN     Path to minio binary           (required)
#   MC_BIN        Path to mc (MinIO Client)      (required)
#   TIKV_BIN      Path to tikv-server            (default: ../../target/debug/tikv-server)
#   PD_BINPATH    Path to pd-server              (default: let tiup resolve)
#   PD_PORT       PD port                        (default: pick free port)
#
# After starting, attach chaos-test in another terminal:
#   sudo ./chaos-test --pd-endpoints <PD_ADDR> --nemesis partition ...

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"

# ─── Validate required binaries ───
MINIO_BIN="${MINIO_BIN:-}"
MC_BIN="${MC_BIN:-}"
TIKV_BIN="${TIKV_BIN:-$REPO_ROOT/target/debug/tikv-server}"
PD_BINPATH="${PD_BINPATH:-}"

if [ -z "$MINIO_BIN" ] || [ ! -x "$MINIO_BIN" ]; then
    echo "ERROR: MINIO_BIN not set or not executable: ${MINIO_BIN:-<empty>}"
    echo "  export MINIO_BIN=/path/to/minio"
    exit 2
fi
if [ -z "$MC_BIN" ] || [ ! -x "$MC_BIN" ]; then
    echo "ERROR: MC_BIN not set or not executable: ${MC_BIN:-<empty>}"
    echo "  export MC_BIN=/path/to/mc"
    exit 2
fi
if [ ! -x "$TIKV_BIN" ]; then
    echo "ERROR: TIKV_BIN not executable: $TIKV_BIN"
    echo "  Build: cd $REPO_ROOT && make build"
    exit 2
fi

# ─── Config ───
TAG="chaos-manual-$$"
DATA_DIR="/tmp/$TAG"
MINIO_DATA="$DATA_DIR/minio-data"
TIKV_CONF="$DATA_DIR/tikv-cse.toml"
mkdir -p "$MINIO_DATA"

cleanup() {
    echo ""
    echo "[cluster] Stopping ..."
    [ -n "${TIUP_PID:-}" ] && kill -- -"$TIUP_PID" 2>/dev/null || true
    [ -n "${MINIO_PID:-}" ] && kill "$MINIO_PID" 2>/dev/null || true
    rm -rf "$DATA_DIR"
    echo "[cluster] Stopped"
}
trap cleanup SIGINT SIGTERM EXIT

# ─── Helper: find a free TCP port ───
free_port() {
    python3 -c "import socket; s=socket.socket(); s.bind(('',0)); print(s.getsockname()[1]); s.close()"
}

# ─── Step 1: Start MinIO ───
MINIO_PORT=$(free_port)
echo "[cluster] Starting MinIO on port $MINIO_PORT ..."
$MINIO_BIN server --address "127.0.0.1:$MINIO_PORT" "$MINIO_DATA" &> "$DATA_DIR/minio.log" &
MINIO_PID=$!

for i in $(seq 1 30); do
    if curl -sf "http://127.0.0.1:$MINIO_PORT/minio/health/live" &>/dev/null; then
        break
    fi
    sleep 1
done
echo "[cluster] MinIO ready (PID=$MINIO_PID)"

# ─── Step 2: Create S3 bucket ───
export MC_HOST_chaos="http://minioadmin:minioadmin@127.0.0.1:$MINIO_PORT"
$MC_BIN mb "chaos/chaos-test" 2>/dev/null || echo "[cluster] Bucket already exists"

# ─── Step 3: Generate TiKV config ───
PD_PORT="${PD_PORT:-$(free_port)}"
echo "[cluster] Using PD port $PD_PORT"

cat > "$TIKV_CONF" <<EOF
[storage]
api-version = 2
enable-ttl = true

[rocksdb]
write-buffer-size = "256MiB"
max-write-buffer-number = 8
target-file-size-base = "256MiB"

[raftstore]
apply-pool-size = 2
store-pool-size = 2
hibernate-regions = false
split-region-check-tick-interval = "10s"
region-split-check-diff = "32MiB"
raft-base-tick-interval = "1s"
raft-election-timeout-ticks = 5
raft-store-max-leader-lease = "3s"

[dfs]
backend = "s3"
prefix = "tikv"
s3-endpoint = "http://127.0.0.1:$MINIO_PORT"
s3-key-id = "minioadmin"
s3-secret-key = "minioadmin"
s3-bucket = "chaos-test"
s3-region = "local"

[pessimistic-txn]
wait-for-lock-timeout = "1s"
wake-up-delay-duration = "20ms"
EOF

# ─── Step 4: Start tiup playground (PD + TiKV×2 + TiDB + Prometheus + Grafana) ───
echo "[cluster] Starting tiup playground (tag=$TAG) ..."
tiup playground \
    --mode tidb-cse \
    --tiflash 0 \
    --kv 2 \
    --kv.binpath "$TIKV_BIN" \
    --kv.config "$TIKV_CONF" \
    --pd.port "$PD_PORT" \
            --cse.s3_endpoint "http://127.0.0.1:$MINIO_PORT" \
    --cse.bucket "chaos-test" \
    --cse.access_key "minioadmin" \
    --cse.secret_key "minioadmin" \
    ${PD_BINPATH:+--pd.binpath "$PD_BINPATH"} \
    --tag "$TAG" \
    &> "$DATA_DIR/tiup.log" &
TIUP_PID=$!

# ─── Step 5: Wait for PD ───
PD_ADDR="127.0.0.1:$PD_PORT"
echo "[cluster] Waiting for PD at $PD_ADDR ..."
for i in $(seq 1 90); do
    if curl -sf "http://$PD_ADDR/pd/api/v1/health" &>/dev/null; then
        echo "[cluster] PD healthy"
        break
    fi
    if ! kill -0 "$TIUP_PID" 2>/dev/null; then
        echo "[FAIL] tiup playground died. Last 20 lines:"
        tail -20 "$DATA_DIR/tiup.log"
        exit 1
    fi
    sleep 2
done

# ─── Step 6: Wait for TiKV stores ───
echo "[cluster] Waiting for TiKV stores to be Up ..."
for i in $(seq 1 30); do
    STORES=$(curl -sf "http://$PD_ADDR/pd/api/v1/stores" 2>/dev/null || echo '{"stores":[]}')
    if echo "$STORES" | python3 -c "
import json,sys
stores = json.load(sys.stdin)['stores']
up = sum(1 for s in stores if s['store']['state_name'] == 'Up')
sys.exit(0 if up >= 2 else 1)" 2>/dev/null; then
        echo "[cluster] All TiKV stores Up"
        break
    fi
    sleep 2
done

# ─── Step 7: Show registered stores ───
echo "[cluster] Registered stores:"
curl -sf "http://$PD_ADDR/pd/api/v1/stores" | python3 -c "
import json,sys
stores = json.load(sys.stdin)['stores']
for s in stores:
    print(f'  Store {s[\"store\"][\"id\"]}: {s[\"store\"][\"address\"]} (state={s[\"store\"][\"state_name\"]})')
"

# ─── Step 8: Disable fair locking ───
echo "[cluster] Waiting for TiDB to be ready before disabling fair locking ..."
for i in $(seq 1 60); do
    if mysql -h 127.0.0.1 -P 4000 -u root -e "SELECT 1" &>/dev/null; then
        break
    fi
    sleep 1
done
echo "[cluster] Disabling pessimistic_txn_fair_locking ..."
if mysql -h 127.0.0.1 -P 4000 -u root -e \
    "SET GLOBAL tidb_pessimistic_txn_fair_locking = OFF" 2>/dev/null; then
    echo "[cluster]  ✓ fair locking disabled"
else
    echo "[cluster]  - fair locking already OFF or TiDB not available"
fi

# ─── Step 9: Configure 2F1A witness ───
echo "[cluster] Configuring 2F1A witness ..."

curl -sf -X POST "http://$PD_ADDR/pd/api/v1/config/schedule" \
  -H "Content-Type: application/json" \
  -d '{"enable-witness": "true"}' > /dev/null 2>&1 && \
  echo "[cluster]  ✓ enable-witness enabled" || \
  echo "[cluster]  ✗ enable-witness failed"

curl -sf -X POST "http://$PD_ADDR/pd/api/v1/config/rule" \
  -H "Content-Type: application/json" \
  -d '{
    "group_id": "pd",
    "id": "default",
    "start_key": "",
    "end_key": "",
    "role": "voter",
    "count": 2
  }' > /dev/null 2>&1 && \
  echo "[cluster]  ✓ default rule updated (count=2)" || \
  echo "[cluster]  ✗ default rule update failed"

curl -sf -X POST "http://$PD_ADDR/pd/api/v1/config/rule" \
  -H "Content-Type: application/json" \
  -d '{
    "group_id": "pd",
    "id": "witness",
    "index": 100,
    "start_key": "",
    "end_key": "",
    "role": "witness",
    "count": 1
  }' > /dev/null 2>&1 && \
  echo "[cluster]  ✓ witness rule added" || \
  echo "[cluster]  ✗ witness rule failed"

# ─── Step 10: Wait for witness peers ───
echo "[cluster] Waiting for witness peers on all regions ..."
for i in $(seq 1 60); do
    REGIONS=$(curl -sf "http://$PD_ADDR/pd/api/v1/regions" 2>/dev/null || echo '{"regions":[]}')
    if echo "$REGIONS" | python3 -c "
import json,sys
rs = json.load(sys.stdin)['regions']
if not rs: sys.exit(1)
ok = all(any(p.get('is_witness') for p in r.get('peers',[])) for r in rs)
sys.exit(0 if ok else 1)" 2>/dev/null; then
        echo "[cluster]  ✓ All regions have witness peers"
        break
    fi
    sleep 2
done

# ─── Step 11: Verify Prometheus is scraping TiKV ───
echo "[cluster] Verifying Prometheus targets (port 9090) ..."
PROM_ADDR="127.0.0.1:9090"
for i in $(seq 1 15); do
    TARGETS=$(curl -sf "http://$PROM_ADDR/api/v1/targets" 2>/dev/null || echo "")
    if [ -n "$TARGETS" ]; then
        TIKV_UP=$(echo "$TARGETS" | python3 -c "
import json,sys
d=json.load(sys.stdin)
targets=[t for t in d['data']['activeTargets'] if t['labels'].get('job')=='tikv']
print(sum(1 for t in targets if t['health']=='up'))" 2>/dev/null || echo 0)
        if [ "$TIKV_UP" -ge 2 ]; then
            echo "[cluster]  ✓ Prometheus scraping $TIKV_UP TiKV targets"
            break
        elif [ "$i" -ge 10 ]; then
            echo "[cluster]  - Prometheus not scraping TiKV yet (${TIKV_UP}/2 Up), will retry ..."
        fi
    fi
    sleep 2
done

# ─── Build chaos-test binary if missing ───
CHAOS_BIN="$SCRIPT_DIR/chaos-test"
if [ ! -x "$CHAOS_BIN" ]; then
    echo "[cluster] Building chaos-test binary ..."
    (cd "$SCRIPT_DIR" && go build -o chaos-test .) || echo "[cluster]  - build failed (try: cd tests/chaos && go build)"
fi

# ─── Done ───
echo ""
echo "╔══════════════════════════════════════════════════════════╗"
echo "║  Cluster ready at PD_ADDR=$PD_ADDR"
echo "║                                                         ║"
echo "║  In another terminal:                                   ║"
echo "║    sudo $CHAOS_BIN --pd-endpoints $PD_ADDR"
echo "║                                                         ║"
echo "║  Or via run.sh:                                         ║"
echo "║    bash tests/chaos/run.sh attach                       ║"
echo "║    bash tests/chaos/run.sh attach -- --nemesis cascade --workload bank --time-limit 5m"
echo "║                                                         ║"
echo "║  Grafana: http://127.0.0.1:3000                         ║"
echo "║  Prometheus: http://127.0.0.1:9090                      ║"
echo "║  Press Ctrl+C to stop the cluster.                      ║"
echo "╚══════════════════════════════════════════════════════════╝"

export PD_ADDR

# Block until Ctrl+C
wait "$TIUP_PID" 2>/dev/null || true