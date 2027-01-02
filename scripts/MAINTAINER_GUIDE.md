# Scripts Maintainer Guide

This guide covers the design, operation, and maintenance of the build, test,
and operational scripts under `scripts/`.

It focuses on cross-cutting patterns, CI integration, and the architectural
boundaries between the two script subsystems. See `scripts/docker-random/README.md` for operator details.

## Contents

1. Purpose and scope
2. Architecture overview
3. CI and build integration
4. File layout
5. Operational procedures
6. Change management guidance
7. Failure modes and recovery

## 1. Purpose and scope

The `scripts/` directory is a single toolkit for build orchestration, test
dispatch, quality gates, and long-running random tests.

Goals:
- Provide thin, single-purpose wrappers that keep the Makefile and CI YAML small.
- Enforce consistent shell patterns (fail-fast, env validation, atomic ops).
- Isolate long-running Docker random tests from the main build path.

Non-goals:
- Replacing `cargo`, `make`, or GitHub Actions native features.
- Hosting business logic; scripts are pure orchestration.
- Supporting non-Linux/non-Docker environments for the random-test harness.

## 2. Architecture overview

```
+---------------+      +-------------------+      +------------------+
| GitHub Actions|----->| Makefile          |----->| scripts/         |
| (workflows)   |      | (build/test/ci    |      | (wrappers,       |
|               |      |  dispatch layer)  |      |  checkers,       |
+---------------+      +-------------------+      |  harnesses)      |
                                                  +------------------+
```

### Two subsystems

1. **Build / test / quality gates**
   - `scripts/test`, `scripts/test-all` — cargo test wrappers.
   - `scripts/clippy`, `scripts/clippy-all` — cargo clippy wrappers.
   - `scripts/check-*` — standalone lint/check scripts invoked by `make clippy`.
   - `scripts/run-cargo.sh` — Makefile-driven cargo profile helper for dist builds.

2. **Random testing**
   - `scripts/docker-random/*` — Docker harness for long-running random tests
     (all, TiDB, replication, CDC, upgrade scenarios).
   - `scripts/random-all.sh`, `scripts/random-tidb.sh` — ad hoc local random loops.
   - `scripts/merge-test.sh`, `scripts/br-test.sh` — legacy focused stress loops.
   - `scripts/random-test-report/*` — cron-facing Feishu delivery for immutable
     random-test fatal reports. Hostname is transient card metadata; the Summary
     and each Test Case are separate, hard delivery boundaries. See
     `scripts/random-test-report/README.md` for operation and recovery details.

### Key design patterns

- **Thin wrappers**: Top-level scripts are orchestration only. Heavy logic lives
  in cargo, Python, or Docker.
- **Fail-fast shells**: All shell scripts use `set -euo pipefail`.
- **Env-driven config**: Required variables are validated with `:${VAR:?}`.
  No hardcoded credentials.

## 3. CI and build integration

### Makefile as the primary dispatch layer

The top-level `Makefile` hides script details from CI and local developers.
Most workflows invoke `make` targets rather than scripts directly.

Key target → script mappings:

| Make target | Script(s) invoked |
|-------------|-------------------|
| `make test` | `scripts/test-all -- --nocapture` |
| `make test_with_nextest` | `scripts/test-all` |
| `make clippy` | `scripts/check-redact-log`, `scripts/check-docker-build`, `scripts/check-license`, `scripts/check-workspace-hack`, `scripts/clippy-all` |
| `make dist_release` | `python scripts/check-bins.py --check-release` |
| `make x-build-dist` / `x-build-dist-debug` | `bash scripts/run-cargo.sh` |
| `make dev` | `make format` + `make clippy` + `make test` |

### Workflow touchpoints

- `ci.yml` — fast PR gate: `make check-protobuf`, `make clippy`
- `unit-test.yml` — `make test-cloud-engine`
- `integrations.yml` — `make test-cloud-engine-integration`
- `random-test.yml` — `cargo nextest` directly (no scripts/ wrapper)

### Dependency chains

```
Makefile test -> scripts/test-all -> scripts/test -> cargo test
Makefile clippy -> scripts/clippy-all -> scripts/clippy -> cargo clippy
Makefile dist_release -> build -> scripts/check-bins.py --check-release
scripts/test-all -> scripts/check-bins.py --check-tests
scripts/docker-random/all.sh -> make-bin.sh -> docker-run-random.sh
  -> run-random.sh
scripts/random-test-report/cron-report.sh -> one hostname capture + generate_report.sh
  -> immutable skill generator -> per-Test-Case payload builder -> send_to_feishu.sh
  -> response validator
```

## 4. File layout

```
scripts/
├── br-test.sh                 # Legacy BR random stress loop
├── check-bins.py              # Binary sanity checks (jemalloc, SSE4.2)
├── check-build-opts.py        # Standalone feature-combination checker
├── check-dashboards           # Dashboard validation (currently disabled in Makefile)
├── check-docker-build         # Verify cargo targets have explicit `path =`
├── check-license              # License-header checker
├── check-redact-log           # Log-redaction lint
├── check-workspace-hack       # Hakari / workspace-hack verifier
├── clippy                     # cargo clippy wrapper
├── clippy-all                 # clippy driver with broader targets/features
├── docker-random/             # Docker harness for long-running random tests
│   ├── all.sh                 # Cron entry: "all" scenario
│   ├── tidb.sh                # Cron entry: TiDB scenario
│   ├── replication.sh         # Cron entry: replication scenario
│   ├── upgrade.sh             # Cron entry: upgrade scenario
│   ├── cdc.sh                 # Cron entry: multi-tenant CDC scenario
│   ├── docker-run-random.sh   # Container launcher / orchestrator
│   ├── docker-stop-random.sh  # Stop matching containers
│   ├── make-bin.sh            # Build / copy random test binary
│   ├── run-random.sh          # In-container random test worker loop
│   ├── Dockerfile.tidb        # TiDB/PD/TiFlash/TiCDC test image
│   ├── Dockerfile.upgrade     # Upgrade test image
│   └── README.md              # Docker random test operator docs
├── env                        # Tiny `make run` wrapper
├── gen-tikv-details-dashboard # Regenerates Grafana dashboard JSON + SHA256
├── merge-test.sh              # Brute-force random merge test loop
├── random-all.sh              # Ad hoc random test loop (all scenarios)
├── random-test-report/        # Cron-facing random-test Feishu delivery
│   ├── cron-report.sh         # Captures hostname and composes the pipeline
│   ├── generate_report.sh     # Invokes the immutable skill generator
│   ├── build_feishu_payloads.py # Builds Summary/Test Case card payload streams
│   ├── send_to_feishu.sh      # Ordered webhook transport
│   ├── validate_feishu_response.py # Feishu response acceptance boundary
│   └── README.md              # Operator setup, cron, and recovery details
├── random-tidb.sh             # Ad hoc random test loop (with TiDB)
├── run-cargo.sh               # Makefile-driven cargo profile helper
├── test                       # Main cargo test wrapper
└── test-all                   # Test suite driver with extra env / bin checks
```

## 5. Operational procedures

### Local development

The standard local loop is via `make`:

```bash
make dev      # format + clippy + test
make build    # dev build
make test     # full test suite
make clippy   # lints + checks
make format   # rustfmt
```

Direct script invocation is supported but not required:

```bash
./scripts/test-all -- --nocapture
./scripts/clippy-all
```

### Random test harness operation

See `scripts/docker-random/README.md` for full details.

Quick start:
```bash
cd scripts/docker-random
./all.sh    # or tidb.sh, replication.sh, cdc.sh, upgrade.sh
```

### Random test Feishu delivery

See `scripts/random-test-report/README.md` for setup, cron scheduling, retention,
and recovery procedures. The retained Markdown report is never annotated or
rewritten by delivery; hostname and delivery partitioning exist only in transient
Feishu payloads.

### Grafana dashboard regeneration

When changing `metrics/grafana/*.dashboard.py`:
```bash
./scripts/gen-tikv-details-dashboard
# Commit the resulting tracked .json and .json.sha256 files only
```

The command also generates serverless JSON and checksum files as ignored local
artifacts. Their checksums are validated by `scripts/check-dashboards` when the
files are present locally.

## 6. Change management guidance

When modifying any script in this directory, keep the following invariants:

- **Makefile parity**: If a script is invoked from the Makefile, ensure the
  target behavior remains identical for local dev and CI.
- **Idempotency**: `check-*` scripts
  must be safe to run repeatedly. Use `cmp -s` or equivalent for no-op detection.
- **Graceful degradation**: Network errors, corrupted files, or missing inputs
  must not crash loops or leave partial state. Log warnings and continue.
- **Env validation**: All required environment variables must be validated
  with a clear error message. No silent defaults for credentials.
- Regenerate dashboard JSON through the approved scripts.

Testing script changes:
1. Run the corresponding `make` target locally.
2. For check scripts, verify they fail appropriately when the checked condition
   is violated.
3. Re-run to confirm idempotency.

## 7. Failure modes and recovery

### Script exits early with unset variable error
All shell scripts use `set -u` and `:${VAR:?}` for required variables.
Fix: export the missing variable.
