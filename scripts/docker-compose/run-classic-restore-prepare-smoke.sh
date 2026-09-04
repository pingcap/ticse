#!/usr/bin/env bash

set -euo pipefail
export LC_ALL=C

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd -- "$script_dir/../.." && pwd)"

die() {
    echo "classic restore compose smoke: $*" >&2
    exit 1
}

: "${TIKV_COMPOSE_IMAGE:?set TIKV_COMPOSE_IMAGE to the local debug image used by the running compose cluster}"

CLASSIC_RESTORE_WORKER_PORT="${CLASSIC_RESTORE_WORKER_PORT:-19000}"
CLASSIC_RESTORE_COMPOSE_MINIO_ENDPOINT="${CLASSIC_RESTORE_COMPOSE_MINIO_ENDPOINT:-http://127.0.0.1:9000}"
CLASSIC_RESTORE_COMPOSE_SOURCE_ENDPOINT="${CLASSIC_RESTORE_COMPOSE_SOURCE_ENDPOINT:-http://minio:9000}"
CLASSIC_RESTORE_COMPOSE_BUCKET="${CLASSIC_RESTORE_COMPOSE_BUCKET:-tidbcloud-local-dfs}"
CLASSIC_RESTORE_COMPOSE_REGION="${CLASSIC_RESTORE_COMPOSE_REGION:-us-west-2}"
CLASSIC_RESTORE_COMPOSE_ACCESS_KEY="${CLASSIC_RESTORE_COMPOSE_ACCESS_KEY:-minioadmin}"
CLASSIC_RESTORE_COMPOSE_SECRET_KEY="${CLASSIC_RESTORE_COMPOSE_SECRET_KEY:-minioadmin}"
CLASSIC_RESTORE_COMPOSE_CIPHER_MARKER="${CLASSIC_RESTORE_COMPOSE_CIPHER_MARKER:-compose-cipher-marker-0123456789}"

# The Worker target DFS is trusted static configuration, not request input.
# Keep the request fixture bound to that exact local namespace and access tuple.
[[ "$CLASSIC_RESTORE_COMPOSE_BUCKET" == "tidbcloud-local-dfs" ]] ||
    die "CLASSIC_RESTORE_COMPOSE_BUCKET must match the local Worker target config"
[[ "$CLASSIC_RESTORE_COMPOSE_REGION" == "us-west-2" ]] ||
    die "CLASSIC_RESTORE_COMPOSE_REGION must match the local Worker target config"
[[ "$CLASSIC_RESTORE_COMPOSE_ACCESS_KEY" == "minioadmin" ]] ||
    die "CLASSIC_RESTORE_COMPOSE_ACCESS_KEY must match the local Worker target config"
[[ "$CLASSIC_RESTORE_COMPOSE_SECRET_KEY" == "minioadmin" ]] ||
    die "CLASSIC_RESTORE_COMPOSE_SECRET_KEY must match the local Worker target config"

if [[ ! "$CLASSIC_RESTORE_WORKER_PORT" =~ ^[0-9]+$ ]]; then
    die "CLASSIC_RESTORE_WORKER_PORT must be a decimal port"
fi
worker_port_number=$((10#$CLASSIC_RESTORE_WORKER_PORT))
if ((worker_port_number < 1 || worker_port_number > 65535)); then
    die "CLASSIC_RESTORE_WORKER_PORT is outside the valid range"
fi
if [[ -z "$CLASSIC_RESTORE_COMPOSE_ACCESS_KEY" || -z "$CLASSIC_RESTORE_COMPOSE_SECRET_KEY" ]]; then
    die "the local MinIO access key and secret key must be nonempty"
fi
if [[ ${#CLASSIC_RESTORE_COMPOSE_CIPHER_MARKER} -ne 32 ]]; then
    die "CLASSIC_RESTORE_COMPOSE_CIPHER_MARKER must be exactly 32 ASCII bytes"
fi

for command_name in cargo curl docker grep sed; do
    command -v "$command_name" >/dev/null 2>&1 || die "required command is unavailable: $command_name"
done
docker compose version >/dev/null 2>&1 || die "docker compose is unavailable"

compose_test_source="$repo_root/tests/cloud_engine/classic_restore_prepare.rs"
if [[ ! -f "$compose_test_source" ]]; then
    die "compose smoke test source is unavailable: tests/cloud_engine/classic_restore_prepare.rs"
fi
if ! grep -Eq 'fn[[:space:]]+test_classic_restore_prepare_compose_smoke' "$compose_test_source"; then
    die "compose smoke test function is unavailable"
fi
if ! grep -Eq '^[[:space:]]*mod[[:space:]]+classic_restore_prepare[[:space:]]*;' \
    "$repo_root/tests/cloud_engine/mod.rs"; then
    die "compose smoke test module is not registered"
fi

compose() {
    docker compose \
        -f "$script_dir/docker-compose.yml" \
        -f "$script_dir/docker-compose.classic-restore.yml" \
        --project-directory "$script_dir" \
        "$@"
}

target_image_id="$(docker image inspect "$TIKV_COMPOSE_IMAGE" --format '{{.Id}}')" ||
    die "cannot inspect TIKV_COMPOSE_IMAGE"
if [[ -z "$target_image_id" ]]; then
    die "TIKV_COMPOSE_IMAGE resolved to an empty image ID"
fi

for service in tikv-1 tikv-2 tikv-3 tikv-worker copr-worker; do
    container_id="$(compose ps -q "$service")"
    if [[ -z "$container_id" ]]; then
        die "compose service is not running: $service"
    fi
    running_image_id="$(docker inspect "$container_id" --format '{{.Image}}')"
    if [[ "$running_image_id" != "$target_image_id" ]]; then
        die "compose service is not using TIKV_COMPOSE_IMAGE: $service"
    fi
done

if ! compose exec -T tikv-worker sh -ec '
    test "$AWS_ACCESS_KEY_ID" = ambient-must-not-be-used
    test "$AWS_SECRET_ACCESS_KEY" = ambient-must-not-be-used
    test "$AWS_ENDPOINT_URL" = http://127.0.0.1:1
    test "$AWS_REGION" = invalid-region-1
    test "$AWS_DEFAULT_REGION" = invalid-region-1
'; then
    die "tikv-worker ambient AWS sentinels are not active; recreate the Classic Restore stack"
fi

worker_url="http://127.0.0.1:${CLASSIC_RESTORE_WORKER_PORT}"
curl -fsS "$worker_url/metrics" >/dev/null || die "tikv-worker metrics endpoint is unavailable"
curl -fsS "$CLASSIC_RESTORE_COMPOSE_MINIO_ENDPOINT/minio/health/live" >/dev/null ||
    die "MinIO endpoint is unavailable"

minio_init_id="$(compose ps -a -q minio-init)"
if [[ -z "$minio_init_id" ]]; then
    die "MinIO bucket initializer container is unavailable"
fi
minio_init_ready=0
for _ in {1..60}; do
    minio_init_state="$(docker inspect "$minio_init_id" --format '{{.State.Status}}')" ||
        die "cannot inspect the MinIO bucket initializer"
    if [[ "$minio_init_state" == "exited" ]]; then
        minio_init_exit_code="$(docker inspect "$minio_init_id" --format '{{.State.ExitCode}}')" ||
            die "cannot inspect the MinIO bucket initializer exit code"
        if [[ "$minio_init_exit_code" != "0" ]]; then
            die "MinIO bucket initialization failed"
        fi
        minio_init_ready=1
        break
    fi
    if [[ "$minio_init_state" != "created" && "$minio_init_state" != "running" ]]; then
        die "MinIO bucket initializer entered an unexpected state"
    fi
    sleep 1
done
if ((minio_init_ready == 0)); then
    die "timed out waiting for MinIO bucket initialization"
fi

pd_members="$(compose exec -T pd /pd-ctl -u http://pd:2379 member)" ||
    die "cannot query PD members"
# Do not use jq for this uint64: jq's number representation can round a large
# cluster ID before it reaches the JSON request fixture.
cluster_id="$(
    printf '%s\n' "$pd_members" |
        sed -nE '/"cluster_id"[[:space:]]*:/ {
            s/.*"cluster_id"[[:space:]]*:[[:space:]]*([0-9]+).*/\1/
            p
            q
        }'
)"
if [[ ! "$cluster_id" =~ ^[1-9][0-9]*$ ]]; then
    die "PD returned an invalid cluster ID"
fi

run_id="$(date -u +%Y%m%dT%H%M%SZ)-$$"
CLASSIC_RESTORE_COMPOSE_PREFIX="${CLASSIC_RESTORE_COMPOSE_PREFIX:-classic-restore-smoke/$run_id}"
if [[ -z "$CLASSIC_RESTORE_COMPOSE_PREFIX" ]]; then
    die "CLASSIC_RESTORE_COMPOSE_PREFIX must be nonempty"
fi
if [[ "$CLASSIC_RESTORE_COMPOSE_PREFIX" == "cse" || "$CLASSIC_RESTORE_COMPOSE_PREFIX" == cse/* ]]; then
    die "CLASSIC_RESTORE_COMPOSE_PREFIX must not overlap the Worker target prefix"
fi

worker_log=/var/log/tikv-worker/tikv-worker.log
worker_log_line_count() {
    local count
    if ! count="$(
        compose exec -T tikv-worker sh -ec \
            'if [ -f /var/log/tikv-worker/tikv-worker.log ]; then wc -l < /var/log/tikv-worker/tikv-worker.log; else printf "0\n"; fi' |
            tr -d '[:space:]'
    )"; then
        die "cannot query the tikv-worker log position"
    fi
    if [[ ! "$count" =~ ^[0-9]+$ ]]; then
        die "cannot determine the tikv-worker log position"
    fi
    printf '%s\n' "$count"
}

log_line_before="$(worker_log_line_count)"
smoke_tmp="$(mktemp -d)"
trap 'rm -rf -- "$smoke_tmp"' EXIT

test_status=0
(
    cd "$repo_root"
    env \
        CLASSIC_RESTORE_COMPOSE_CLUSTER_ID="$cluster_id" \
        CLASSIC_RESTORE_COMPOSE_WORKER_URL="$worker_url" \
        CLASSIC_RESTORE_COMPOSE_MINIO_ENDPOINT="$CLASSIC_RESTORE_COMPOSE_MINIO_ENDPOINT" \
        CLASSIC_RESTORE_COMPOSE_SOURCE_ENDPOINT="$CLASSIC_RESTORE_COMPOSE_SOURCE_ENDPOINT" \
        CLASSIC_RESTORE_COMPOSE_BUCKET="$CLASSIC_RESTORE_COMPOSE_BUCKET" \
        CLASSIC_RESTORE_COMPOSE_PREFIX="$CLASSIC_RESTORE_COMPOSE_PREFIX" \
        CLASSIC_RESTORE_COMPOSE_REGION="$CLASSIC_RESTORE_COMPOSE_REGION" \
        CLASSIC_RESTORE_COMPOSE_ACCESS_KEY="$CLASSIC_RESTORE_COMPOSE_ACCESS_KEY" \
        CLASSIC_RESTORE_COMPOSE_SECRET_KEY="$CLASSIC_RESTORE_COMPOSE_SECRET_KEY" \
        CLASSIC_RESTORE_COMPOSE_CIPHER_MARKER="$CLASSIC_RESTORE_COMPOSE_CIPHER_MARKER" \
        cargo test --package tests --test cloud_engine --features testexport \
        classic_restore_prepare::test_classic_restore_prepare_compose_smoke -- \
        --exact --ignored --nocapture --test-threads=1
) || test_status=$?

staging_scan_status=0
if ! compose exec -T tikv-worker sh -ec '
    root=/var/lib/tikv-worker/classic-restore
    test -d "$root/v1"
    test -d "$root/v2"
    first_residue="$(find "$root/v1" "$root/v2" -mindepth 1 ! -type d -print -quit)"
    test -z "$first_residue"
'; then
    echo "classic restore compose smoke: importer staging retained a non-directory entry" >&2
    staging_scan_status=1
fi

log_line_after="$(worker_log_line_count)"
log_scan_status=0
if ((log_line_after < log_line_before)); then
    echo "classic restore compose smoke: tikv-worker log rotated; cannot prove the marker scan" >&2
    log_scan_status=1
else
    first_new_log_line=$((log_line_before + 1))
    if ! compose exec -T tikv-worker sh -ec \
        "test -f '$worker_log' && tail -n '+$first_new_log_line' '$worker_log'" \
        >"$smoke_tmp/tikv-worker.log.delta"; then
        echo "classic restore compose smoke: cannot read the tikv-worker log delta" >&2
        log_scan_status=1
    else
        marker_leaked=0
        for marker in \
            "$CLASSIC_RESTORE_COMPOSE_ACCESS_KEY" \
            "$CLASSIC_RESTORE_COMPOSE_SECRET_KEY" \
            "$CLASSIC_RESTORE_COMPOSE_CIPHER_MARKER" \
            "$CLASSIC_RESTORE_COMPOSE_PREFIX"; do
            if grep -aFq -- "$marker" "$smoke_tmp/tikv-worker.log.delta"; then
                marker_leaked=1
            fi
        done
        if ((marker_leaked != 0)); then
            # Do not print the matching line or marker: doing so would repeat
            # the credential or key material this check is meant to contain.
            echo "classic restore compose smoke: sensitive marker appeared in the request log delta" >&2
            log_scan_status=1
        fi
    fi
fi

if ((test_status != 0)); then
    echo "classic restore compose smoke: integration test failed" >&2
fi
if ((test_status != 0 || staging_scan_status != 0 || log_scan_status != 0)); then
    exit 1
fi

echo "classic restore compose smoke passed"
