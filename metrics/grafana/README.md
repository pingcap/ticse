# Cloud Storage Engine Grafana Dashboard

TiKV cluster monitoring dashboards, generated as Grafana JSON from Python code
using [grafanalib](https://github.com/weaveworks/grafanalib).

Please avoid manually modifying the generated `.json` files.

## Generate Dashboard JSON

The standard dashboard JSON and checksum are tracked and validated by
`scripts/check-dashboards`. Serverless JSON and checksums are generated manually,
ignored by Git, and are not validated by `scripts/check-dashboards`.

Two generation options are available.

### Option 1: via the repo helper script (Docker)

```bash
# Generate tracked dashboards
./scripts/gen-tikv-details-dashboard

# Also generate local serverless dashboards for development or contract tests
./scripts/gen-tikv-details-dashboard --serverless
```

The script also runs `isort` and `black` before generation. The `--serverless`
outputs are local artifacts and must not be committed.

### Option 2: via uv (no Docker required)

[uv](https://docs.astral.sh/uv/) manages the Python virtual environment and
dependencies.

#### Setup

```bash
cd metrics/grafana

# Create venv and install dependencies (first time only)
uv sync
```

#### Generate

```bash
# Format Python sources
.venv/bin/isort --profile black *.py
.venv/bin/black *.py

# Generate tracked JSON
.venv/bin/generate-dashboard -o tikv_details.json tikv_details.dashboard.py

# Optionally generate local serverless JSON
.venv/bin/generate-dashboard -o tikv_details_serverless.json tikv_details_serverless.dashboard.py
.venv/bin/generate-dashboard -o tikv_worker_serverless.json tikv_worker_serverless.dashboard.py

# Checksums (run from repo root to match the Docker-generated path prefix)
cd ../..
sha256sum ./metrics/grafana/tikv_details.json > metrics/grafana/tikv_details.json.sha256
sha256sum ./metrics/grafana/tikv_details_serverless.json > metrics/grafana/tikv_details_serverless.json.sha256
sha256sum ./metrics/grafana/tikv_worker_serverless.json > metrics/grafana/tikv_worker_serverless.json.sha256
```

Commit only `tikv_details.json` and `tikv_details.json.sha256`. The serverless
JSON and checksum files are manual local outputs.

#### Adding Dependencies

```bash
uv add <package-name>
```

## Files

| File | Description |
|------|-------------|
| `common.py` | Shared helpers: `graph_panel`, `target`, `expr_sum_rate`, `Layout`, etc. |
| `tikv_details.dashboard.py` | TiKV Details main dashboard |
| `tikv_details.json` | Generated JSON — do not edit manually |
| `tikv_details.json.sha256` | SHA256 checksum of `tikv_details.json` (generated alongside the JSON) |
| `tikv_details_serverless.dashboard.py` | Serverless TiKV Details wrapper and template variables |
| `tikv_details_serverless.json` | Manual local serverless JSON — ignored by Git and not checked |
| `tikv_details_serverless.json.sha256` | Manual local checksum of `tikv_details_serverless.json` — ignored by Git and not checked |
| `tikv_worker_serverless.dashboard.py` | Serverless TiKV Worker dashboard |
| `tikv_worker_serverless.json` | Manual local serverless TiKV Worker JSON — ignored by Git and not checked |
| `tikv_worker_serverless.json.sha256` | Manual local checksum of `tikv_worker_serverless.json` — ignored by Git and not checked |
| `pyproject.toml` | Project metadata and dependency declarations |
