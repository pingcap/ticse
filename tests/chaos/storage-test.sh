#!/bin/bash
# Storage & correctness test for 2F1A witness topology.
#   bash tests/chaos/storage-test.sh [target_mb] [batch_size]
#   default: 500MB, batch=100

set -euo pipefail

TARGET_MB="${1:-500}"
BATCH_SIZE="${2:-100}"
TIDB_HOST="${TIDB_HOST:-127.0.0.1}"
TIDB_PORT="${TIDB_PORT:-4000}"
PD_ADDR="${PD_ADDR:-127.0.0.1:54015}"
ROW_SIZE="${ROW_SIZE:-200}"
DB_NAME="storage_test"
TABLE_NAME="sbtest"
DATA_DIR_BASE="${DATA_DIR_BASE:-/home/genius/.tiup/data}"

now() { date '+%H:%M:%S'; }
banner() { echo ""; echo "=== [$(now)] $* ==="; }

# ─── Step 1: Schema ───
banner "Creating test schema"
mysql -h "$TIDB_HOST" -P "$TIDB_PORT" -u root --batch --skip-column-names -e "
DROP DATABASE IF EXISTS ${DB_NAME};
CREATE DATABASE ${DB_NAME};
CREATE TABLE ${DB_NAME}.${TABLE_NAME} (
    id       BIGINT AUTO_INCREMENT PRIMARY KEY,
    k        BIGINT NOT NULL DEFAULT 0,
    c        CHAR(120) NOT NULL DEFAULT '',
    pad      CHAR(60) NOT NULL DEFAULT '',
    payload  TEXT NOT NULL
);
" 2>&1 | grep -v '^$' || true
echo "[$(now)] Schema ready (row_size ~${ROW_SIZE} bytes)"

# ─── Step 2: Bulk insert ───
ROWS_PER_MB=$((1024 * 1024 / ROW_SIZE))
TOTAL_ROWS=$((TARGET_MB * ROWS_PER_MB))
BATCHES=$((TOTAL_ROWS / BATCH_SIZE))

banner "Inserting ~${TARGET_MB}MB (${TOTAL_ROWS} rows, ${BATCHES} batches of ${BATCH_SIZE})"

PAYLOAD=$(python3 -c "import base64,os; print(base64.b64encode(os.urandom(150)).decode()[:200])")

# Build one row template
ROW_VAL="(FLOOR(RAND()*1000000), REPEAT('c',120), REPEAT('p',60), '${PAYLOAD}')"

START_TS=$(date +%s)
ROWS_DONE=0
LAST_REPORT=$START_TS

# Generate batch insert SQL using a temp file to avoid huge command lines
SQL_FILE="/tmp/storage_test_batch.sql"

for ((b = 1; b <= BATCHES; b++)); do
    # Build VALUES list
    {
        printf "INSERT INTO ${DB_NAME}.${TABLE_NAME} (k, c, pad, payload) VALUES\n"
        for ((r = 1; r <= BATCH_SIZE; r++)); do
            [ $r -gt 1 ] && printf ",\n"
            printf "  %s" "$ROW_VAL"
        done
        printf ";\n"
    } > "$SQL_FILE"

    mysql -h "$TIDB_HOST" -P "$TIDB_PORT" -u root --batch --skip-column-names < "$SQL_FILE" 2>&1 || {
        echo "[FAIL] Batch $b failed"
        tail -5 "$SQL_FILE"
        exit 1
    }

    ROWS_DONE=$((ROWS_DONE + BATCH_SIZE))

    NOW=$(date +%s)
    if [ $((NOW - LAST_REPORT)) -ge 10 ]; then
        ELAPSED=$((NOW - START_TS))
        MB_DONE=$((ROWS_DONE / ROWS_PER_MB))
        SPEED=$((MB_DONE * 60 / (ELAPSED + 1)))
        PCT=$((MB_DONE * 100 / TARGET_MB))
        echo "[$(now)] ${MB_DONE}/${TARGET_MB}MB (${PCT}%)  ~${SPEED}MB/min  rows=${ROWS_DONE}"
        LAST_REPORT=$NOW
    fi
done
rm -f "$SQL_FILE"

ELAPSED=$(($(date +%s) - START_TS))
echo "[$(now)] Insert complete: ${TOTAL_ROWS} rows in ${ELAPSED}s"

# ─── Step 3: Verify ───
banner "Data integrity check"

read ACTUAL_ROWS <<< $(mysql -h "$TIDB_HOST" -P "$TIDB_PORT" -u root --batch --skip-column-names -e "SELECT COUNT(*) FROM ${DB_NAME}.${TABLE_NAME};" 2>/dev/null)
echo "[$(now)] Row count: expected=${TOTAL_ROWS} actual=${ACTUAL_ROWS}"
[ "$ACTUAL_ROWS" = "$TOTAL_ROWS" ] && echo "PASS: row count matches" || echo "FAIL: row count mismatch!"

read CHECKSUM <<< $(mysql -h "$TIDB_HOST" -P "$TIDB_PORT" -u root --batch --skip-column-names -e "SELECT SUM(id) FROM ${DB_NAME}.${TABLE_NAME};" 2>/dev/null)
EXPECTED_SUM=$((TOTAL_ROWS * (TOTAL_ROWS + 1) / 2))
echo "[$(now)] Checksum (SUM(id)): expected=${EXPECTED_SUM} actual=${CHECKSUM}"
[ "$CHECKSUM" = "$EXPECTED_SUM" ] && echo "PASS: checksum matches" || echo "FAIL: checksum mismatch!"

# ─── Step 4: Region stats ───
banner "Region statistics"
REGION_COUNT=$(curl -sf "http://${PD_ADDR}/pd/api/v1/stats/region" | python3 -c "import json,sys; print(json.load(sys.stdin).get('count','?'))")
echo "[$(now)] Total regions: ${REGION_COUNT}"

# ─── Step 5: Storage comparison ───
banner "Storage usage per store (2F1A — 2 voters + witness)"

echo ""
echo "  --- PD API (used_size / db_size) ---"
curl -sf "http://${PD_ADDR}/pd/api/v1/stores" | python3 -c "
import json,sys
d=json.load(sys.stdin)
stores=[]
for s in d['stores']:
    st=s['store']
    sid=st['id']
    addr=st['address']
    state=st['state_name']
    # Try different size fields
    used=st.get('used_size',0) or st.get('db_size',0) or 0
    cap=st.get('capacity',0) or 0
    used_mb = int(used) / 1024 / 1024 if used else 0
    cap_mb = int(cap) / 1024 / 1024 if cap else 0
    stores.append((sid,addr,state,used_mb,cap_mb))
    print(f'  store_id={sid} addr={addr:25s} state={state:4s} used={used_mb:8.1f}MB cap={cap_mb:8.0f}MB')

if stores:
    total = sum(s[3] for s in stores)
    print(f'')
    print(f'  TOTAL (all stores):            {total:8.1f} MB')
    print(f'  Estimated 3-replica total:     {total * 3 / 2:8.1f} MB (3 full replicas)')
    print(f'  Estimated storage saved:       {total / 2:8.1f} MB (~33% vs 3-replica)')
"

echo ""
echo "  --- On-disk data directories ---"
for tag_dir in $(ls -dt "${DATA_DIR_BASE}"/chaos-manual-* 2>/dev/null | head -1); do
    for tikv_dir in "${tag_dir}"/tikv-*; do
        [ -d "$tikv_dir" ] || continue
        size=$(du -sh "$tikv_dir" 2>/dev/null | cut -f1)
        store_id=$(grep -oP 'store_id=\K\d+' "${tikv_dir}/tikv.log" 2>/dev/null | tail -1 || echo "?")
        echo "  ${tikv_dir}  size=${size}  store_id=${store_id}"
    done
done

banner "Done"
echo ""
echo "=== Summary ==="
echo "  Data inserted:    ${TARGET_MB} MB (${TOTAL_ROWS} rows)"
echo "  Row count check:  ${ACTUAL_ROWS} / ${TOTAL_ROWS}"
echo "  Checksum check:   ${CHECKSUM} / ${EXPECTED_SUM}"
echo "  Total regions:    ${REGION_COUNT}"
echo ""
echo "  To compare with 3-replica:"
echo "    1. Note the storage sizes above"
echo "    2. Restart cluster with 3 voters (count=3, no witness rule)"
echo "    3. Re-run: bash tests/chaos/storage-test.sh ${TARGET_MB}"
echo "    4. 2F1A should be ~2/3 the total storage of 3-replica"