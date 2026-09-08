---
name: iterate-tikv-compose
description: Edit-compile-debug workflow for this branch's local TiDB NextGen Docker Compose cluster. Use when changing TiKV or TiKV worker code and validating it with scripts/docker-compose, building the local debug TiKV image, refreshing tikv-1/tikv-2/tikv-3/tikv-worker/copr-worker containers, debugging failed compose startup, checking logs, or handling Podman Compose image-refresh issues.
---

# TiKV Compose Iteration

## Scope

Use the repository-local compose stack under `scripts/docker-compose`. It runs PD, three TiKV stores, `tikv-worker`, `copr-worker`, system-keyspace TiDB, normal-keyspace TiDB, and MinIO.

Keep the loop focused on TiKV and worker changes. Do not modify product source or compose files unless the user asks for that change. Do not run multiple cargo builds/tests concurrently.

## Preflight

From the repo root:

```bash
git status --short
test -f scripts/docker-compose/docker-compose.yml
test -f scripts/docker-compose/README.md
docker compose version || docker --version
compose_ref=$(git symbolic-ref --quiet --short HEAD || git rev-parse --short HEAD)
compose_ref=$(printf '%s' "$compose_ref" | tr '[:upper:]' '[:lower:]' | sed 's/[^a-z0-9_-]/-/g' | cut -c1-80)
export COMPOSE_PROJECT_NAME="tikv-$(id -u)-${compose_ref}"
```

Keep this project name set for all compose commands. It stays stable as commits advance on the same branch. The stack publishes no host ports; run clients inside its network.

If `docker compose` is backed by rootless Podman, expect possible cgroups-v1 warnings and stricter container-name conflicts during partial recreates. Treat resource-limit warnings as runtime-enforcement warnings, not compose syntax failures.

## Fast Build

Build debug `tikv-server` and `tikv-worker`, then place both into a local image based on `release-nextgen-202603`:

```bash
export TIKV_COMPOSE_IMAGE="${TIKV_COMPOSE_IMAGE:-tikv:${COMPOSE_PROJECT_NAME:?}-debug}"
make build-compose-tikv-image
```

Use a custom tag when comparing multiple builds:

```bash
export TIKV_COMPOSE_IMAGE="tikv:${COMPOSE_PROJECT_NAME:?}-debug-$(git rev-parse --short HEAD)"
make build-compose-tikv-image
```

Verify the image exists before touching the cluster:

```bash
docker image inspect "$TIKV_COMPOSE_IMAGE" --format '{{.Id}} {{.Created}}'
docker run --rm --entrypoint /bin/sh "$TIKV_COMPOSE_IMAGE" -ec '/tikv-server --version; /tikv-worker --help >/dev/null'
```

## Refresh The Cluster

Prefer the reliable path when the user needs correctness over speed, when Podman Compose reports `container already exists`, or when dependencies were recreated unexpectedly:

```bash
cd scripts/docker-compose
: "${TIKV_COMPOSE_IMAGE:=tikv:${COMPOSE_PROJECT_NAME:?}-debug}"
docker compose down
TIKV_COMPOSE_IMAGE="$TIKV_COMPOSE_IMAGE" docker compose up -d
```

`docker compose down` preserves named volumes. Use `docker compose down -v` only when the user explicitly wants a clean PD/TiKV/MinIO state.

For a faster TiKV-only refresh on an already healthy cluster, avoid dependency recreation:

```bash
cd scripts/docker-compose
: "${TIKV_COMPOSE_IMAGE:=tikv:${COMPOSE_PROJECT_NAME:?}-debug}"
docker compose stop tidb-normal tidb-system tikv-1 tikv-2 tikv-3 tikv-worker copr-worker
docker compose rm -f tidb-normal tidb-system tikv-1 tikv-2 tikv-3 tikv-worker copr-worker
TIKV_COMPOSE_IMAGE="$TIKV_COMPOSE_IMAGE" docker compose up -d --no-deps tikv-1 tikv-2 tikv-3 tikv-worker copr-worker
TIKV_COMPOSE_IMAGE="$TIKV_COMPOSE_IMAGE" docker compose up -d --no-deps tidb-system tidb-normal
```

If PD or MinIO is not already running and healthy, use the reliable full `down` then `up -d` path instead of `--no-deps`.

## Confirm The New Image Is Running

Always pass `TIKV_COMPOSE_IMAGE` on compose commands that create or recreate TiKV-side containers. Then compare the running container image IDs with the target image:

```bash
cd scripts/docker-compose
: "${TIKV_COMPOSE_IMAGE:=tikv:${COMPOSE_PROJECT_NAME:?}-debug}"
target=$(docker image inspect "$TIKV_COMPOSE_IMAGE" --format '{{.Id}}')
echo "target ${target}"
for service in tikv-1 tikv-2 tikv-3 tikv-worker copr-worker; do
  cid=$(docker compose ps -q "$service")
  docker inspect "$cid" --format "$service {{.Image}} {{.Config.Image}}"
done
```

If any TiKV-side container still points at the old image, recreate it after removing the old container. With Podman Compose, do not rely on `docker compose up -d --force-recreate tikv-1 ...` without `--no-deps`; it can attempt to recreate dependencies and fail on existing dependent containers.

## Health And Smoke Checks

Check service health:

```bash
cd scripts/docker-compose
docker compose ps
docker compose exec pd /pd-ctl -u http://pd:2379 member
docker compose exec pd /pd-ctl -u http://pd:2379 store
docker compose exec pd /pd-ctl -u http://pd:2379 keyspace list
docker compose exec minio sh -lc 'ls -1 /data | sort'
```

Check both TiDB frontends with a temporary MySQL client on the project network:

```bash
for service in tidb-system tidb-normal; do
  docker run --rm --network "${COMPOSE_PROJECT_NAME:?}_default" --entrypoint mysql mysql:8.0 \
    -h "$service" -P 4000 -u root -e 'SELECT VERSION(); SHOW DATABASES;'
done
```

Run a write smoke test on both keyspaces when validating storage behavior:

```bash
for service in tidb-system tidb-normal; do
  docker run --rm --network "${COMPOSE_PROJECT_NAME:?}_default" --entrypoint mysql mysql:8.0 \
    -h "$service" -P 4000 -u root -e "CREATE DATABASE IF NOT EXISTS compose_smoke_test; USE compose_smoke_test; CREATE TABLE IF NOT EXISTS t (id BIGINT PRIMARY KEY, v VARCHAR(64)); INSERT INTO t VALUES (1, 'ok') ON DUPLICATE KEY UPDATE v = VALUES(v); SELECT * FROM t;"
done
```

## Debug Logs

Start with compose logs:

```bash
cd scripts/docker-compose
docker compose logs --tail=200 pd
docker compose logs --tail=200 tikv-1
docker compose logs --tail=200 tikv-worker
docker compose logs --tail=200 copr-worker
docker compose logs --tail=200 tidb-system
docker compose logs --tail=200 tidb-normal
```

Then inspect file logs when the process starts but health checks fail:

```bash
docker compose exec pd sh -lc 'tail -n 200 /var/log/pd/pd.log'
docker compose exec tikv-1 sh -lc 'tail -n 200 /var/log/tikv/tikv.log'
docker compose exec tikv-worker sh -lc 'tail -n 200 /var/log/tikv-worker/tikv-worker.log'
docker compose exec copr-worker sh -lc 'tail -n 200 /var/log/tikv-worker/copr-worker.log'
docker compose exec tidb-system sh -lc 'tail -n 200 /var/log/tidb/tidb.log'
docker compose exec tidb-normal sh -lc 'tail -n 200 /var/log/auditlog/tidb.log'
```

For startup hangs, collect in this order: PD health and keyspaces, TiKV store registration, worker `/metrics`, TiDB status endpoint, then MySQL smoke SQL. Preserve the first failing log line and avoid masking it with a full clean restart unless the user asks for reset.

## Validation Discipline

For quick inner-loop TiKV changes, use the compose smoke checks above plus the most relevant targeted Rust test. For cloud engine integration tests, prefer:

```bash
cargo test --package tests --test cloud_engine --features testexport <test_name>
```

Before reporting Rust changes as finished, run:

```bash
make format
make clippy
```

Skip `make clippy` only when no Rust, Cargo, or workspace files were changed. Treat clippy warnings as failures.

## Invariants

- Keep `COMPOSE_PROJECT_NAME` and `TIKV_COMPOSE_IMAGE` set consistently across build, recreate, and verification commands.
- Do not use `docker compose down -v` as a debugging shortcut unless volume loss is intended.
- Do not discard user changes while debugging a failed build or compose run.
