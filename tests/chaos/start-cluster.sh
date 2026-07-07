#!/usr/bin/env bash
# ─── Step 1: Start cluster (MinIO + tiup playground) ───
# Splits chaos testing into two phases:
#   Step 1 (this script): start cluster, print PD_ADDR for attach mode.
#   Step 2 (separate terminal): chaos-test --pd-endpoints <PD_ADDR>
#
# Usage:
#   bash start-cluster.sh              # runs until Ctrl+C, prints PD_ADDR
#   source start-cluster.sh            # also exports PD_ADDR in current shell

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"

MINIO_BIN="${MINIO_BIN:-/home/genius/project/origin-tidb/bin/minio}"
MC_BIN="${MC_BIN:-/home/genius/project/origin-tidb/bin/mc}"
TIKV_BIN="${TIKV_BIN:-$REPO_ROOT/target/debug/tikv-server}"
PD_BINPATH="${PD_BINPATH:-/home/genius/project/pd-cse/bin/pd-server}"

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
    echo "[cluster] Stopped"
    rm -rf "$DATA_DIR"
}
trap cleanup SIGINT SIGTERM EXIT

# ─── Helper: find a free TCP port ───
free_port() {
    python3 -c "import socket; s=socket.socket(); s.bind(('',0)); print(s.getsockname()[1]); s.close()"
}

# ─── Start MinIO ───
MINIO_PORT=$(free_port)
echo "[cluster] Starting MinIO on port $MINIO_PORT ..."
$MINIO_BIN server --address "127.0.0.1:$MINIO_PORT" "$MINIO_DATA" &> "$DATA_DIR/minio.log" &
MINIO_PID=$!
echo "[cluster] MinIO PID=$MINIO_PID"

# Wait for MinIO to be ready.
for i in $(seq 1 30); do
    if curl -sf "http://127.0.0.1:$MINIO_PORT/minio/health/live" &>/dev/null; then
        break
    fi
    sleep 1
done
echo "[cluster] MinIO ready"

# ─── Create S3 bucket ───
export MC_HOST_chaos="http://minioadmin:minioadmin@127.0.0.1:$MINIO_PORT"
$MC_BIN mb "chaos/chaos-test" 2>/dev/null || echo "[cluster] Bucket already exists"

# ─── Find a free PD port ───
PD_PORT=$(free_port)
echo "[cluster] Using PD port $PD_PORT"

# ─── Generate TiKV config ───
cat > "$TIKV_CONF" <<EOF
[server]
addr = "127.0.0.1:0"
status-addr = "127.0.0.1:0"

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

# ─── Start tiup playground ───
echo "[cluster] Starting tiup playground (tag=$TAG) ..."
tiup playground \
    --mode tidb \
    --tiflash 0 \
    --kv 2 \
    --kv.binpath "$TIKV_BIN" \
    --kv.config "$TIKV_CONF" \
    --pd.port "$PD_PORT" \
    --pd.binpath "$PD_BINPATH" \
    --tag "$TAG" \
    &> "$DATA_DIR/tiup.log" &
TIUP_PID=$!

# ─── Wait for PD ───
PD_ADDR="127.0.0.1:$PD_PORT"
echo "[cluster] Waiting for PD at $PD_ADDR ..."
for i in $(seq 1 90); do
    if curl -sf "http://$PD_ADDR/pd/api/v1/health" &>/dev/null; then
        echo "[cluster] PD healthy"
        break
    fi
    if ! kill -0 $TIUP_PID 2>/dev/null; then
        echo "[FAIL] tiup playground died. Last 20 lines of log:"
        tail -20 "$DATA_DIR/tiup.log"
        exit 1
    fi
    sleep 2
done

# ─── Wait for TiKV stores ───
echo "[cluster] Waiting for TiKV stores to be Up ..."
for i in $(seq 1 30); do
    STORES=$(curl -sf "http://$PD_ADDR/pd/api/v1/stores" 2>/dev/null || echo '{"stores":[]}')
    if echo "$STORES" | python3 -c "
import json,sys
try:
    stores = json.load(sys.stdin)['stores']
    up = sum(1 for s in stores if s['store']['state_name'] == 'Up')
    sys.exit(0 if up >= 2 else 1)
except: sys.exit(1)
" 2>/dev/null; then
        echo "[cluster] All TiKV stores Up"
        break
    fi
    sleep 2
done

# ─── Show registered stores ───
echo "[cluster] Registered stores:"
curl -sf "http://$PD_ADDR/pd/api/v1/stores" | python3 -c "
import json,sys
stores = json.load(sys.stdin)['stores']
for s in stores:
    print(f'  Store {s[\"store\"][\"id\"]}: {s[\"store\"][\"address\"]} (state={s[\"store\"][\"state_name\"]})')
"

# ─── Disable fair locking (avoids allow_lock_with_conflict) ───
echo "[cluster] Disabling pessimistic_txn_fair_locking ..."
mysql -h 127.0.0.1 -P 4000 -u root -e \
  "SET GLOBAL tidb_pessimistic_txn_fair_locking = OFF" 2>/dev/null && \
  echo "[cluster]  ✓ fair locking disabled" || \
  echo "[cluster]  - fair locking already OFF or mysql not available"

# ─── Configure 2F1A (witness) ───
echo "[cluster] Configuring 2F1A witness ..."

# Step 1: Enable witness in schedule config
curl -sf -X POST "http://$PD_ADDR/pd/api/v1/config/schedule" \
  -H "Content-Type: application/json" \
  -d '{"enable-witness": "true"}' > /dev/null 2>&1 && \
  echo "[cluster]  ✓ enable-witness enabled" || \
  echo "[cluster]  ✗ enable-witness failed (PD might not support it)"

# Step 2: Update default rule for 2 voters (2F1A needs 2 voters + 1 witness)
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

# Step 3: Add Extended Raft witness rule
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

# Step 4: Wait for witness peers
echo "[cluster] Waiting for witness peers on all regions ..."
for i in $(seq 1 60); do
    REGIONS=$(curl -sf "http://$PD_ADDR/pd/api/v1/regions" 2>/dev/null || echo '{"regions":[]}')
    ALL_WITNESS=$(echo "$REGIONS" | python3 -c "
import json,sys
try:
    regions = json.load(sys.stdin)['regions']
    if not regions:
        sys.exit(1)
    for r in regions:
        has_witness = any(p.get('is_witness', False) for p in r.get('peers', []))
        if not has_witness:
            sys.exit(1)
    sys.exit(0)
except: sys.exit(1)
" 2>/dev/null) && {
    echo "[cluster]  ✓ All regions have witness peers"
    break
}
    sleep 2
done

# ─── Build chaos-test binary if missing ───
CHAOS_BIN="$SCRIPT_DIR/chaos-test"
if [ ! -x "$CHAOS_BIN" ]; then
    echo "[cluster] Building chaos-test binary ..."
    cd "$SCRIPT_DIR" && go build -o chaos-test . && cd "$REPO_ROOT"
fi

echo ""
echo "╔══════════════════════════════════════════════════════════╗"
echo "║  Cluster ready at PD_ADDR=$PD_ADDR"
echo "║                                                         ║"
echo "║  In another terminal, inject chaos:                     ║"
echo "║                                                         ║"
echo "║    $CHAOS_BIN --pd-endpoints $PD_ADDR"
echo "║                                                         ║"
echo "║  For custom workloads/nemesis:                          ║"
echo "║    $CHAOS_BIN --pd-endpoints $PD_ADDR \\"
echo "║      --workload counter,bank                            \\"
echo "║      --nemesis kill,partition                           \\"
echo "║      --time-limit 300s                                  \\"
echo "║      --concurrency 4                                    \\"
echo "║      --output /tmp/chaos-report.json                    \\"
echo "║                                                         ║"
echo "║  Press Ctrl+C to stop the cluster.                      ║"
echo "╚══════════════════════════════════════════════════════════╝"

# Export for sourcing
export PD_ADDR

# Block until Ctrl+C
wait $TIUP_PID 2>/dev/null || true