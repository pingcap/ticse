#!/usr/bin/env bash
# Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
# Modifications Copyright 2026 PingCAP, Inc.

set -euo pipefail

usage() {
    printf '%s\n' \
        'Usage: run-classic-restore-region-smoke.sh [--include-known-issues]' \
        '' \
        'Default: verify normal restore, rewrite/bounds, three leaders and zero output.' \
        '--include-known-issues  Also run the known-failing duplicate-restore regression.' \
        '                        Its nonzero exit status is propagated unchanged.' \
        '-h, --help              Show this help without checking the environment.'
}

include_known_issues=0
for argument in "$@"; do
    case "$argument" in
        -h|--help)
            usage
            exit 0
            ;;
        --include-known-issues)
            if ((include_known_issues)); then
                echo 'duplicate option: --include-known-issues' >&2
                usage >&2
                exit 2
            fi
            include_known_issues=1
            ;;
        *)
            echo "unknown argument: $argument" >&2
            usage >&2
            exit 2
            ;;
    esac
done

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd -- "$script_dir/../.." && pwd)"
: "${TIKV_COMPOSE_IMAGE:?set TIKV_COMPOSE_IMAGE to the running local debug image}"

for tool in cargo curl docker python3 timeout; do
    command -v "$tool" >/dev/null || { echo "missing command: $tool" >&2; exit 1; }
done

compose() {
    docker compose -f "$script_dir/docker-compose.yml" \
        -f "$script_dir/docker-compose.classic-restore.yml" \
        -f "$script_dir/docker-compose.restore-region.yml" \
        --project-directory "$script_dir" "$@"
}

# This runner never creates/restarts containers or removes data. Require the
# caller to start the three-overlay stack with the intended image first.
image_id="$(docker image inspect "$TIKV_COMPOSE_IMAGE" --format '{{.Id}}')"
for service in tikv-1 tikv-2 tikv-3 tikv-worker copr-worker; do
    container="$(compose ps -q "$service")"
    [[ -n "$container" ]] || { echo "not running: $service" >&2; exit 1; }
    [[ "$(docker inspect "$container" --format '{{.Image}}')" == "$image_id" ]] || {
        echo "wrong image: $service" >&2; exit 1;
    }
done
for service in tikv-1 tikv-2 tikv-3; do
    compose exec -T "$service" sh -ec '
        test -z "$DFS_REMOTE_COMPACTOR_ADDR"
        test -f /tmp/restore-region-tikv.toml
        ! grep -q "^remote-compactor-addr" /tmp/restore-region-tikv.toml
    '
done
compose exec -T copr-worker sh -ec 'grep -q "^register = false" /etc/tikv-worker/config.toml'
compose exec -T tikv-worker sh -ec '
    grep -q "^register = true" /tmp/restore-region-worker.toml
    ! grep -q "^addr = \"0.0.0.0:" /tmp/restore-region-worker.toml
'
worker_ip="$(compose exec -T tikv-worker hostname -i)"
worker_ip="${worker_ip%% *}"
export CLASSIC_RESTORE_COMPOSE_PD_ADDR="${CLASSIC_RESTORE_COMPOSE_PD_ADDR:-127.0.0.1:2379}"
export CLASSIC_RESTORE_COMPOSE_PD_URL="${CLASSIC_RESTORE_COMPOSE_PD_URL:-http://127.0.0.1:2379}"
export CLASSIC_RESTORE_COMPOSE_MINIO_ENDPOINT="${CLASSIC_RESTORE_COMPOSE_MINIO_ENDPOINT:-http://127.0.0.1:9000}"
export CLASSIC_RESTORE_COMPOSE_SOURCE_ENDPOINT="${CLASSIC_RESTORE_COMPOSE_SOURCE_ENDPOINT:-http://minio:9000}"
export CLASSIC_RESTORE_COMPOSE_BUCKET="${CLASSIC_RESTORE_COMPOSE_BUCKET:-tidbcloud-local-dfs}"
export CLASSIC_RESTORE_COMPOSE_REGION="${CLASSIC_RESTORE_COMPOSE_REGION:-us-west-2}"
export CLASSIC_RESTORE_COMPOSE_ACCESS_KEY="${CLASSIC_RESTORE_COMPOSE_ACCESS_KEY:-minioadmin}"
export CLASSIC_RESTORE_COMPOSE_SECRET_KEY="${CLASSIC_RESTORE_COMPOSE_SECRET_KEY:-minioadmin}"
export CLASSIC_RESTORE_COMPOSE_PREFIX="${CLASSIC_RESTORE_COMPOSE_PREFIX:-classic-restore-region}"
[[ "$CLASSIC_RESTORE_COMPOSE_PREFIX" != cse && "$CLASSIC_RESTORE_COMPOSE_PREFIX" != cse/* ]] || {
    echo 'source prefix must not overlap target DFS prefix cse' >&2; exit 1;
}
CLASSIC_RESTORE_COMPOSE_CLUSTER_ID="$(curl -fsS --max-time 10 "$CLASSIC_RESTORE_COMPOSE_PD_URL/pd/api/v1/members" |
    python3 -c 'import json,sys; print(json.load(sys.stdin)["header"]["cluster_id"])')"
export CLASSIC_RESTORE_COMPOSE_CLUSTER_ID
CLASSIC_RESTORE_COMPOSE_KEYSPACE_ID="$(curl -fsS --max-time 10 "$CLASSIC_RESTORE_COMPOSE_PD_URL/pd/api/v2/keyspaces/local_normal" |
    python3 -c 'import json,sys; keyspace=json.load(sys.stdin); assert keyspace["state"] == "ENABLED"; keyspace_id=int(keyspace["id"]); assert 0 < keyspace_id <= 0xffffff; print(keyspace_id)')"
export CLASSIC_RESTORE_COMPOSE_KEYSPACE_ID
curl -fsS --max-time 10 "$CLASSIC_RESTORE_COMPOSE_MINIO_ENDPOINT/minio/health/live" >/dev/null

# Verify all Stores see exactly the one real, restore-enabled registered Worker.
# Waiting on the registry avoids an arbitrary startup sleep or static fallback.
for port in 20181 20182 20183; do
    ready=0
    for _ in {1..120}; do
        if curl -fsS --max-time 2 "http://127.0.0.1:$port/kvengine/compactor" |
            python3 -c 'import json,sys; assert json.load(sys.stdin) == [sys.argv[1]]' "http://$worker_ip:19000/compact" 2>/dev/null; then
            ready=1
            break
        fi
        sleep 1
    done
    ((ready == 1)) || { echo "Worker registration missing/unexpected on status port $port" >&2; exit 1; }
done

cd "$repo_root"
test_prefix=classic_restore_region::test_classic_restore_region_compose_
scenarios=(normal_and_empty)
if ((include_known_issues)); then
    scenarios+=(retry)
    echo 'Including known-failing duplicate restore; failures will return nonzero.' >&2
fi
# Compile separately so the execution deadline does not include a cold build.
cargo test --package tests --test cloud_engine --features testexport --no-run
for scenario in "${scenarios[@]}"; do
    test_name="$test_prefix$scenario"
    listing="$(cargo test --package tests --test cloud_engine --features testexport "$test_name" -- --list --exact --ignored)"
    [[ "$listing" == *"$test_name: test"* ]] || {
        echo "RestoreRegion $scenario test was not discovered" >&2; exit 1;
    }
    timeout --signal=TERM --kill-after=30s 20m \
        cargo test --package tests --test cloud_engine --features testexport "$test_name" -- \
            --exact --ignored --nocapture --test-threads=1
done
