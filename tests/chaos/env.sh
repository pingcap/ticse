# ─── CSE Chaos Test Environment (genius 本机) ───
#   source tests/chaos/env.sh
#   bash tests/chaos/run.sh start-cluster    # 终端1
#   bash tests/chaos/run.sh attach           # 终端2

# ─── Binaries ───
export MINIO_BIN="/home/genius/Downloads/minio"
export MC_BIN="/home/genius/Downloads/mc"
export PD_BINPATH="/home/genius/project/pd-cse/bin/pd-server"

# ─── Auto-detected (不用改) ───
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
export TIKV_BIN="${TIKV_BIN:-$REPO_ROOT/target/debug/tikv-server}"

# ─── tiup + go PATH ───
export PATH="${HOME}/.tiup/bin:${HOME}/project/go/bin:${PATH:-}"

# ─── Chaos test defaults ───
export CHAOS_TIME="${CHAOS_TIME:-2m}"
export CHAOS_WORKLOAD="${CHAOS_WORKLOAD:-bank}"
export CHAOS_NEMESIS="${CHAOS_NEMESIS:-kill}"
export CHAOS_KILL_TARGET="${CHAOS_KILL_TARGET:-random}"
export CHAOS_CONCURRENCY="${CHAOS_CONCURRENCY:-4}"
export CHAOS_OUTPUT="${CHAOS_OUTPUT:-report.json}"