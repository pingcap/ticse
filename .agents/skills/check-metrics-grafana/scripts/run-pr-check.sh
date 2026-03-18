#!/usr/bin/env bash

set -euo pipefail

EXIT_USAGE=2
EXIT_PREFLIGHT=20
EXIT_VALIDATION=32
EXIT_SCREENSHOT=33
EXIT_PR_UPDATE=34

usage() {
    echo "Usage: $0 <pr-number-or-url> [dashboard.json]" >&2
}

PR_INPUT=""
DASHBOARD_JSON=""

while [[ $# -gt 0 ]]; do
    case "$1" in
        -h|--help)
            usage
            exit 0
            ;;
        *)
            if [[ -z "$PR_INPUT" ]]; then
                PR_INPUT=$1
            elif [[ -z "$DASHBOARD_JSON" ]]; then
                DASHBOARD_JSON=$1
            else
                echo "Unsupported argument: $1" >&2
                usage
                exit "$EXIT_USAGE"
            fi
            shift
            ;;
    esac
done

if [[ -z "$PR_INPUT" ]]; then
    usage
    exit "$EXIT_USAGE"
fi

DASHBOARD_JSON=${DASHBOARD_JSON:-metrics/grafana/tikv_details.json}
REPO_DEFAULT=${REPO_DEFAULT:-tidbcloud/cloud-storage-engine}
REPO_ROOT=${REPO_ROOT:-}
STRICT_PREFLIGHT=${STRICT_PREFLIGHT:-1}
UPDATE_PR_BODY=${UPDATE_PR_BODY:-1}
STRICT_PR_UPDATE=${STRICT_PR_UPDATE:-0}
PR_CHECKLIST_UPDATER=${PR_CHECKLIST_UPDATER:-}
GRAFANA_SCREENSHOT_URLS=${GRAFANA_SCREENSHOT_URLS:-}
RETRY_ATTEMPTS=${RETRY_ATTEMPTS:-3}
RETRY_DELAY_SEC=${RETRY_DELAY_SEC:-2}
GRAFANA_IMAGE=${GRAFANA_IMAGE:-grafana/grafana:10.2.2}
PROM_IMAGE=${PROM_IMAGE:-prom/prometheus:v2.52.0}
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEFAULT_PR_CHECKLIST_UPDATER="$SCRIPT_DIR/update_pr_checklist_grafana.py"
CAPTURE_JS="$SCRIPT_DIR/capture-grafana.js"
GEN_FIXTURE_PY="$SCRIPT_DIR/gen-prom-fixture.py"
EXTRACT_METRICS_PY="$SCRIPT_DIR/extract-promql-metrics.py"
MIN_GO_VERSION=${MIN_GO_VERSION:-1.24}

if [[ -z "$REPO_ROOT" ]]; then
    if git_root=$(git rev-parse --show-toplevel 2>/dev/null); then
        REPO_ROOT=$git_root
    else
        REPO_ROOT=$(pwd)
    fi
fi

if [[ -z "$PR_CHECKLIST_UPDATER" && -f "$DEFAULT_PR_CHECKLIST_UPDATER" ]]; then
    PR_CHECKLIST_UPDATER="$DEFAULT_PR_CHECKLIST_UPDATER"
fi

if [[ "$DASHBOARD_JSON" = /* ]]; then
    DASHBOARD_PATH=$DASHBOARD_JSON
else
    DASHBOARD_PATH="$REPO_ROOT/$DASHBOARD_JSON"
fi

if [[ ! -f "$DASHBOARD_PATH" ]]; then
    echo "Dashboard JSON not found: $DASHBOARD_PATH" >&2
    exit "$EXIT_PREFLIGHT"
fi

if ! command -v python3 >/dev/null 2>&1; then
    echo "Missing required command: python3" >&2
    exit "$EXIT_PREFLIGHT"
fi

read -r REPO PR_NUM < <(python3 - <<'PY' "$PR_INPUT" "$REPO_DEFAULT"
import sys
from urllib.parse import urlparse

pr_input = sys.argv[1]
default_repo = sys.argv[2]

repo = default_repo
pr_num = pr_input

if pr_input.startswith("http"):
    parts = [p for p in urlparse(pr_input).path.split("/") if p]
    if len(parts) >= 4 and parts[-2] == "pull":
        repo = f"{parts[-4]}/{parts[-3]}"
        pr_num = parts[-1]

print(repo, pr_num)
PY
)

if [[ -z "$PR_NUM" ]]; then
    echo "Failed to parse PR number from input: $PR_INPUT" >&2
    exit "$EXIT_USAGE"
fi

ts=$(date +%Y%m%d-%H%M%S)
OUT_DIR=${OUT_DIR:-/tmp/grafana-pr-${PR_NUM}-${ts}}
mkdir -p "$OUT_DIR" "$OUT_DIR/screenshots"
PREFLIGHT_REPORT="$OUT_DIR/preflight.json"
PREFLIGHT_MD="$OUT_DIR/preflight.md"
PREFLIGHT_TSV="$OUT_DIR/preflight.tsv"
: > "$PREFLIGHT_TSV"

append_preflight_row() {
    local name=$1
    local status=$2
    local detail=${3:-}
    printf '%s\t%s\t%s\n' "$name" "$status" "$detail" >>"$PREFLIGHT_TSV"
}

run_preflight_check() {
    local name=$1
    local detail=$2
    shift 2
    if "$@" >/dev/null 2>&1; then
        append_preflight_row "$name" "ok" "$detail"
        return 0
    fi
    append_preflight_row "$name" "fail" "$detail"
    return 1
}

command_version() {
    local cmd=$1
    local out=""
    case "$cmd" in
        python3) out=$(python3 --version 2>&1 | head -n 1 || true) ;;
        node) out=$(node --version 2>&1 | head -n 1 || true) ;;
        gh) out=$(gh --version 2>&1 | head -n 1 || true) ;;
        docker) out=$(docker --version 2>&1 | head -n 1 || true) ;;
        rg) out=$(rg --version 2>&1 | head -n 1 || true) ;;
        ffmpeg) out=$(ffmpeg -version 2>&1 | head -n 1 || true) ;;
        curl) out=$(curl --version 2>&1 | head -n 1 || true) ;;
        go) out=$(go version 2>&1 | head -n 1 || true) ;;
        *) out=$("$cmd" --version 2>&1 | head -n 1 || true) ;;
    esac
    echo "${out:-version-unavailable}"
}

go_version_gte_min() {
    local min_major min_minor major minor ver rest
    min_major=${MIN_GO_VERSION%%.*}
    min_minor=${MIN_GO_VERSION#*.}

    ver=$(go env GOVERSION 2>/dev/null || true)
    if [[ -z "$ver" ]]; then
        ver=$(go version 2>/dev/null | awk '{print $3}' || true)
    fi
    ver=${ver#go}
    major=${ver%%.*}
    rest=${ver#*.}
    minor=${rest%%.*}

    if [[ ! "$major" =~ ^[0-9]+$ || ! "$minor" =~ ^[0-9]+$ ]]; then
        return 1
    fi

    if (( major > min_major )); then
        return 0
    fi
    if (( major == min_major && minor >= min_minor )); then
        return 0
    fi
    return 1
}

run_with_retry() {
    local attempts=$1
    local delay_sec=$2
    shift 2
    local attempt=1
    while true; do
        if "$@"; then
            return 0
        fi
        if (( attempt >= attempts )); then
            return 1
        fi
        echo "Retrying (${attempt}/${attempts}) after failure: $*" >&2
        sleep "$delay_sec"
        attempt=$((attempt + 1))
    done
}

preflight_failures=0

for cmd in gh docker python3 node curl rg ffmpeg go; do
    if command -v "$cmd" >/dev/null 2>&1; then
        append_preflight_row "command:$cmd" "ok" "$(command_version "$cmd")"
    else
        append_preflight_row "command:$cmd" "fail" "command not found"
        preflight_failures=$((preflight_failures + 1))
    fi
done

if [[ ! -f "$CAPTURE_JS" ]]; then
    append_preflight_row "script:capture" "fail" "$CAPTURE_JS"
    preflight_failures=$((preflight_failures + 1))
else
    append_preflight_row "script:capture" "ok" "$CAPTURE_JS"
fi

if [[ ! -f "$GEN_FIXTURE_PY" ]]; then
    append_preflight_row "script:fixture-generator" "fail" "$GEN_FIXTURE_PY"
    preflight_failures=$((preflight_failures + 1))
else
    append_preflight_row "script:fixture-generator" "ok" "$GEN_FIXTURE_PY"
fi

if [[ ! -f "$EXTRACT_METRICS_PY" ]]; then
    append_preflight_row "script:promql-ast-extractor" "fail" "$EXTRACT_METRICS_PY"
    preflight_failures=$((preflight_failures + 1))
else
    append_preflight_row "script:promql-ast-extractor" "ok" "$EXTRACT_METRICS_PY"
fi

if [[ ! -f "$DASHBOARD_PATH" ]]; then
    append_preflight_row "dashboard:path" "fail" "$DASHBOARD_PATH"
    preflight_failures=$((preflight_failures + 1))
else
    append_preflight_row "dashboard:path" "ok" "$DASHBOARD_PATH"
fi

if ! run_preflight_check "dashboard:json-parse" "$DASHBOARD_PATH" \
    python3 -c 'import json,sys; json.load(open(sys.argv[1], encoding="utf-8"))' "$DASHBOARD_PATH"; then
    preflight_failures=$((preflight_failures + 1))
fi

if ! run_preflight_check "docker:daemon" "docker info" docker info; then
    preflight_failures=$((preflight_failures + 1))
fi

if ! run_preflight_check "gh:auth" "gh auth status --hostname github.com" \
    gh auth status --hostname github.com; then
    preflight_failures=$((preflight_failures + 1))
fi

if ! run_preflight_check "gh:repo-access" "$REPO" gh repo view "$REPO"; then
    preflight_failures=$((preflight_failures + 1))
fi

if ! run_preflight_check "gh:pr-access" "$REPO#$PR_NUM" \
    gh pr view "$PR_NUM" --repo "$REPO" --json number -q .number; then
    preflight_failures=$((preflight_failures + 1))
fi

if ! run_preflight_check "node:playwright" "require('playwright') and chromium binary" \
    node -e 'const fs=require("fs"); const path=require("path"); const mod=require("module"); const req=mod.createRequire(path.resolve(process.argv[1])); const p=req("playwright").chromium.executablePath(); if(!p || !fs.existsSync(p)){process.exit(2);} ' "$CAPTURE_JS"; then
    preflight_failures=$((preflight_failures + 1))
fi

if go_version_gte_min; then
    append_preflight_row "go:version" "ok" "found $(command_version go), require >= ${MIN_GO_VERSION}"
else
    append_preflight_row "go:version" "fail" "found $(command_version go), require >= ${MIN_GO_VERSION}"
    preflight_failures=$((preflight_failures + 1))
fi

if [[ "$UPDATE_PR_BODY" == "1" ]]; then
    if [[ -n "$PR_CHECKLIST_UPDATER" && -f "$PR_CHECKLIST_UPDATER" ]]; then
        append_preflight_row "script:pr-checklist-updater" "ok" "$PR_CHECKLIST_UPDATER"
    else
        append_preflight_row "script:pr-checklist-updater" "fail" "set PR_CHECKLIST_UPDATER or provide $DEFAULT_PR_CHECKLIST_UPDATER"
        preflight_failures=$((preflight_failures + 1))
    fi
fi

append_preflight_row "run:strict-preflight" "ok" "$STRICT_PREFLIGHT"
append_preflight_row "run:repo-root" "ok" "$REPO_ROOT"
append_preflight_row "run:update-pr-body" "ok" "$UPDATE_PR_BODY"
append_preflight_row "run:strict-pr-update" "ok" "$STRICT_PR_UPDATE"

python3 - <<'PY' "$PREFLIGHT_TSV" "$PREFLIGHT_REPORT" "$PREFLIGHT_MD" "$REPO" "$PR_NUM" "$STRICT_PREFLIGHT" "$OUT_DIR"
import json
import sys
from pathlib import Path

rows_path = Path(sys.argv[1])
report_path = Path(sys.argv[2])
markdown_path = Path(sys.argv[3])
repo = sys.argv[4]
pr_num = sys.argv[5]
strict_preflight = sys.argv[6] == "1"
out_dir = sys.argv[7]

checks = []
for line in rows_path.read_text(encoding="utf-8").splitlines():
    if not line.strip():
        continue
    name, status, detail = (line.split("\t", 2) + ["", "", ""])[:3]
    checks.append({"name": name, "status": status, "detail": detail})

failed = [c for c in checks if c.get("status") != "ok"]
report = {
    "repo": repo,
    "pr": pr_num,
    "strict_preflight": strict_preflight,
    "checks_total": len(checks),
    "checks_failed": len(failed),
    "checks": checks,
    "out_dir": out_dir,
}
report_path.write_text(json.dumps(report, indent=2), encoding="utf-8")

lines = []
lines.append("# Preflight Report")
lines.append("")
lines.append(f"- PR: https://github.com/{repo}/pull/{pr_num}")
lines.append(f"- Strict preflight: {strict_preflight}")
lines.append(f"- Checks: {len(checks)}")
lines.append(f"- Failed: {len(failed)}")
lines.append("")
lines.append("| Check | Status | Detail |")
lines.append("|---|---|---|")
for item in checks:
    detail = str(item.get("detail", "")).replace("|", "\\|")
    lines.append(f"| {item.get('name', '')} | {item.get('status', '')} | {detail} |")
if failed:
    lines.append("")
    lines.append("## Failures")
    for item in failed:
        lines.append(f"- `{item.get('name')}`: {item.get('detail', '')}")

markdown_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
PY

if [[ "$preflight_failures" -ne 0 ]]; then
    echo "Preflight failed ($preflight_failures checks). Report: $PREFLIGHT_MD" >&2
    if [[ "$STRICT_PREFLIGHT" == "1" ]]; then
        exit "$EXIT_PREFLIGHT"
    fi
    echo "STRICT_PREFLIGHT=0, continuing despite preflight failures." >&2
fi

workdir=$(mktemp -d "/tmp/grafana-pr-work-${PR_NUM}-XXXXXX")

net_name="grafana-pr-${PR_NUM}-$$"
prom_name="grafana-prom-${PR_NUM}-$$"
graf_name="grafana-${PR_NUM}-$$"

cleanup() {
    docker rm -f "$graf_name" >/dev/null 2>&1 || true
    docker rm -f "$prom_name" >/dev/null 2>&1 || true
    docker network rm "$net_name" >/dev/null 2>&1 || true
    rm -rf "$workdir"
}
trap cleanup EXIT

mkdir -p "$workdir/prom" "$workdir/dashboards" "$workdir/provisioning/dashboards" "$workdir/provisioning/datasources"
DIFF_METRICS_FILE="$OUT_DIR/metrics-diff.txt"
DIFF_METRICS_DETAILS_FILE="$OUT_DIR/metrics-diff.json"
CHANGED_EXPRS_FILE="$OUT_DIR/changed-exprs.json"
EFFECTIVE_METRICS_FILE="$OUT_DIR/metrics.txt"

echo "[1/6] Fetch PR diff: $REPO#$PR_NUM"
fetch_pr_diff() {
    local tmp_diff="$workdir/pr.diff.tmp"
    gh pr diff "$PR_NUM" --repo "$REPO" > "$tmp_diff"
    mv "$tmp_diff" "$workdir/pr.diff"
}
if ! run_with_retry "$RETRY_ATTEMPTS" "$RETRY_DELAY_SEC" fetch_pr_diff; then
    echo "Failed to fetch PR diff after retries: $REPO#$PR_NUM" >&2
    exit "$EXIT_PREFLIGHT"
fi

echo "[2/6] Extract changed files/titles/expressions"
python3 - <<'PY' "$workdir/pr.diff" "$OUT_DIR/changed-files.txt" "$OUT_DIR/changed-titles.txt" "$CHANGED_EXPRS_FILE"
import json
import re
import sys

patch_path = sys.argv[1]
files_out = sys.argv[2]
titles_out = sys.argv[3]
exprs_out = sys.argv[4]

title_re = re.compile(r'"title"\s*:\s*"([^"]+)"')
expr_re = re.compile(r'"(?:expr|query)"\s*:\s*"((?:\\.|[^"\\])*)"')
files = []
titles = set()
expr_rows = []
current_file = ""

with open(patch_path, "r", encoding="utf-8", errors="ignore") as f:
    for line_no, line in enumerate(f, 1):
        if line.startswith("diff --git "):
            m = re.match(r"diff --git a/(.+) b/(.+)", line.strip())
            current_file = m.group(2) if m else ""
            continue
        if line.startswith("+++ b/"):
            files.append(line.strip().split("+++ b/", 1)[1])
            continue
        if (
            current_file == "metrics/grafana/tikv_details.json"
            and line.startswith("+")
            and not line.startswith("+++")
            and not line.startswith("---")
        ):
            tm = title_re.search(line)
            if tm:
                titles.add(tm.group(1).strip())
            em = expr_re.search(line)
            if em:
                raw = em.group(1)
                try:
                    expr = json.loads(f"\"{raw}\"")
                except json.JSONDecodeError:
                    expr = raw
                expr = str(expr).strip()
                if expr:
                    expr_rows.append(
                        {
                            "expr": expr,
                            "source_line": line_no,
                        }
                    )

with open(files_out, "w", encoding="utf-8") as f:
    f.write("\n".join(dict.fromkeys(files)) + "\n")

with open(titles_out, "w", encoding="utf-8") as f:
    f.write("\n".join(sorted(titles)) + "\n")

print(f"files: {len(files)}")
print(f"changed_titles: {len(titles)}")
print(f"changed_exprs: {len(expr_rows)}")

with open(exprs_out, "w", encoding="utf-8") as f:
    json.dump(expr_rows, f, indent=2)
PY

python3 "$EXTRACT_METRICS_PY" \
    --exprs-json "$CHANGED_EXPRS_FILE" \
    --metrics-out "$DIFF_METRICS_FILE" \
    --details-out "$DIFF_METRICS_DETAILS_FILE"

echo "Detected metrics:"
if [[ -s "$DIFF_METRICS_FILE" ]]; then
    cat "$DIFF_METRICS_FILE"
else
    echo "(none)"
fi

echo "Coverage check disabled (skipped)"


read -r FROM_MS TO_MS < <(python3 - <<'PY'
import time
now_ms = int(time.time() * 1000)
print(now_ms - 20 * 60 * 1000, now_ms + 5 * 60 * 1000)
PY
)


echo "[3/6] Prepare dashboard JSON and panel map"
python3 - <<'PY' "$DASHBOARD_PATH" "$workdir/dashboards/dashboard.json" "$DIFF_METRICS_FILE" "$OUT_DIR/panels.json" "$OUT_DIR/changed-titles.txt" "$OUT_DIR/expanded-groups.txt" "$EFFECTIVE_METRICS_FILE" "$SCRIPT_DIR/promql_ast_helper"
import json
import re
import subprocess
import sys
from pathlib import Path

src = Path(sys.argv[1])
dst = Path(sys.argv[2])
diff_metrics_file = Path(sys.argv[3])
panels_out = Path(sys.argv[4])
changed_titles_file = Path(sys.argv[5])
expanded_groups_out = Path(sys.argv[6])
effective_metrics_out = Path(sys.argv[7])
helper_dir = Path(sys.argv[8])

diff_metrics = [m.strip() for m in diff_metrics_file.read_text(encoding="utf-8").splitlines() if m.strip()]
diff_metrics_set = set(diff_metrics)
changed_titles = [t.strip() for t in changed_titles_file.read_text(encoding="utf-8").splitlines() if t.strip()]

with src.open("r", encoding="utf-8") as f:
    dashboard = json.load(f)

inputs = dashboard.get("__inputs", [])
ds_names = [i.get("name") for i in inputs if i.get("type") == "datasource" and i.get("name")]

replacements = {name: "Prometheus" for name in ds_names}

def replace_datasource(obj):
    if isinstance(obj, str):
        out = obj
        for k, v in replacements.items():
            out = out.replace("${%s}" % k, v)
        return out
    if isinstance(obj, list):
        return [replace_datasource(x) for x in obj]
    if isinstance(obj, dict):
        return {k: replace_datasource(v) for k, v in obj.items()}
    return obj

def normalize_expr_for_parser(expr: str) -> str:
    out = expr
    replacements = {
        "${k8s_cluster:regex}": "local",
        "$k8s_cluster": "local",
        "${tidb_cluster:regex}": "test",
        "$tidb_cluster": "test",
        "${instance:regex}": "i1",
        "$instance": "i1",
        "${worker_instance:regex}": "i1",
        "$worker_instance": "i1",
        "${db:regex}": "db1",
        "$db": "db1",
        "${titan_db:regex}": "db1",
        "$titan_db": "db1",
        "${command:regex}": "get",
        "$command": "get",
        "${keyspace_id:regex}": "1",
        "$keyspace_id": "1",
        "$optional_quantile": "0.99",
        "$additional_groupby": "instance",
        "$__rate_interval": "5m",
        "$__interval": "30s",
    }
    for old, new in replacements.items():
        out = out.replace(old, new)
    out = re.sub(r"\$\{[A-Za-z_][A-Za-z0-9_:\-]*\}", "v", out)
    out = re.sub(r"\$[A-Za-z_][A-Za-z0-9_]*", "v", out)
    return out


def extract_metrics_by_ast(exprs):
    if not exprs:
        return {}, []
    if not helper_dir.exists():
        raise RuntimeError(f"promql helper dir not found: {helper_dir}")

    req = {
        "exprs": [
            {"index": idx, "expr": normalize_expr_for_parser(expr)}
            for idx, expr in enumerate(exprs)
        ]
    }
    proc = subprocess.run(
        ["go", "run", "."],
        cwd=str(helper_dir),
        input=json.dumps(req),
        text=True,
        capture_output=True,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            "failed to parse panel expressions with PromQL AST helper\n"
            f"stdout:\n{proc.stdout}\n"
            f"stderr:\n{proc.stderr}"
        )

    payload = json.loads(proc.stdout)
    by_expr = {expr: [] for expr in exprs}
    parse_errors = []
    for result in payload.get("results", []):
        if not isinstance(result, dict):
            continue
        idx = result.get("index")
        if not isinstance(idx, int) or idx < 0 or idx >= len(exprs):
            continue
        expr = exprs[idx]
        error = result.get("error") if isinstance(result.get("error"), str) else ""
        if error:
            parse_errors.append({"expr": expr, "error": error})
            continue
        metrics = result.get("metrics")
        if not isinstance(metrics, list):
            metrics = []
        by_expr[expr] = sorted({m for m in metrics if isinstance(m, str) and m})
    return by_expr, parse_errors

def norm_title(title):
    return re.sub(r"\s+", " ", str(title or "").strip().lower())

sanitized = replace_datasource(dashboard)
sanitized.pop("__inputs", None)
dst.write_text(json.dumps(sanitized), encoding="utf-8")

leaf_panels = []

def walk(panel_list, row_title=None):
    for panel in panel_list or []:
        if not isinstance(panel, dict):
            continue
        this_row_title = row_title
        if panel.get("type") == "row":
            this_row_title = panel.get("title")
            walk(panel.get("panels"), this_row_title)
            continue
        if "panels" in panel:
            walk(panel.get("panels"), this_row_title)
            continue
        exprs = []
        for t in panel.get("targets", []) or []:
            if not isinstance(t, dict):
                continue
            expr = t.get("expr") or t.get("query")
            if not expr:
                continue
            exprs.append(expr)
        if not exprs:
            continue
        leaf_panels.append(
            {
                "id": panel.get("id"),
                "title": panel.get("title", "panel"),
                "row_title": this_row_title or "",
                "metrics": [],
                "exprs": exprs,
            }
        )

walk(sanitized.get("panels"))
all_exprs = sorted({expr for panel in leaf_panels for expr in panel.get("exprs", [])})
metrics_by_expr, expr_parse_errors = extract_metrics_by_ast(all_exprs)
for panel in leaf_panels:
    panel_metrics = set()
    for expr in panel.get("exprs", []):
        panel_metrics.update(metrics_by_expr.get(expr, []))
    panel["metrics"] = sorted(panel_metrics)

changed_title_norm = {norm_title(t) for t in changed_titles if t.strip()}
selected = []
for panel in leaf_panels:
    panel_metrics = set(panel["metrics"])
    title_norm = norm_title(panel["title"])
    row_norm = norm_title(panel["row_title"])
    reasons = []

    if diff_metrics_set and panel_metrics.intersection(diff_metrics_set):
        reasons.append("metric")

    if changed_title_norm:
        if title_norm in changed_title_norm:
            reasons.append("title")
        if row_norm in changed_title_norm:
            reasons.append("row_title")

    if reasons:
        selected.append(
            {
                "id": panel.get("id"),
                "title": panel.get("title", "panel"),
                "row_title": panel.get("row_title", ""),
                "metrics": panel.get("metrics", []),
                "exprs": panel.get("exprs", []),
                "reasons": sorted(set(reasons)),
            }
        )

if not selected:
    print(
        "No PR-related panels matched by exact title/metric. "
        "Refusing to fall back to unrelated dashboard panels.",
        file=sys.stderr,
    )
    sys.exit(4)

def panel_sort_key(panel):
    panel_id = panel.get("id")
    try:
        id_key = int(panel_id)
    except (TypeError, ValueError):
        id_key = 10**9
    return (norm_title(panel.get("row_title", "")), norm_title(panel.get("title", "")), id_key)

selected.sort(key=panel_sort_key)

effective_metrics_set = set()
for panel in selected:
    effective_metrics_set.update(panel.get("metrics", []))
if not effective_metrics_set:
    effective_metrics_set.update(diff_metrics)
effective_metrics = sorted(effective_metrics_set)
if effective_metrics:
    effective_metrics_out.write_text("\n".join(effective_metrics) + "\n", encoding="utf-8")
else:
    effective_metrics_out.write_text("", encoding="utf-8")

validation_queries = []
seen_expr = set()
for panel in selected:
    for expr in panel.get("exprs", []):
        if expr in seen_expr:
            continue
        seen_expr.add(expr)
        validation_queries.append(
            {
                "row_title": panel.get("row_title", ""),
                "panel_title": panel.get("title", "panel"),
                "expr": expr,
            }
        )
        if len(validation_queries) >= 400:
            break
    if len(validation_queries) >= 400:
        break

matched_rows = sorted({p.get("row_title", "").strip() for p in selected if p.get("row_title", "").strip()})
expanded_groups = matched_rows if matched_rows else changed_titles

uid = sanitized.get("uid") or "tikv-details"
title = sanitized.get("title") or "TiKV-Details"
slug = re.sub(r"[^a-z0-9]+", "-", title.lower()).strip("-") or "dashboard"

panels_out.write_text(
    json.dumps(
        {
            "uid": uid,
            "title": title,
            "slug": slug,
            "metrics_from_diff_count": len(diff_metrics),
            "metrics_from_diff": diff_metrics,
            "effective_metric_count": len(effective_metrics),
            "effective_metrics": effective_metrics,
            "matched_panel_count": len(selected),
            "matched_row_count": len(matched_rows),
            "matched_rows": matched_rows,
            "panel_expr_parse_error_count": len(expr_parse_errors),
            "panel_expr_parse_errors": expr_parse_errors,
            "validation_queries": validation_queries,
            "panels": selected,
        },
        indent=2,
    ),
    encoding="utf-8",
)
expanded_groups_out.write_text("\n".join(expanded_groups) + ("\n" if expanded_groups else ""), encoding="utf-8")
print(f"selected_panels: {len(selected)}")
print(f"effective_metrics: {len(effective_metrics)}")
print(f"validation_queries: {len(validation_queries)}")
PY

echo "Effective metrics:"
if [[ -s "$EFFECTIVE_METRICS_FILE" ]]; then
    cat "$EFFECTIVE_METRICS_FILE"
else
    echo "(none)"
fi


echo "[4/6] Build synthetic OpenMetrics for selected panel metrics"
python3 "$GEN_FIXTURE_PY" \
    --metrics-file "$EFFECTIVE_METRICS_FILE" \
    --panels-json "$OUT_DIR/panels.json" \
    --output "$workdir/prom/metrics.om" \
    --from-ms "$FROM_MS" \
    --to-ms "$TO_MS" \
    --step-sec 30 \
    --k8s-cluster local \
    --tidb-cluster test \
    --instance i1 \
    --db db1 \
    --command get \
    --keyspace-id 1

cat > "$workdir/prom/prometheus.yml" <<'YAML'
global:
  scrape_interval: 15s
scrape_configs: []
YAML

cat > "$workdir/provisioning/dashboards/dashboard.yaml" <<'YAML'
apiVersion: 1
providers:
  - name: 'cse'
    orgId: 1
    folder: ''
    type: file
    disableDeletion: true
    editable: false
    options:
      path: /var/lib/grafana/dashboards
YAML

cat > "$workdir/provisioning/datasources/datasource.yaml" <<'YAML'
apiVersion: 1
datasources:
  - name: Prometheus
    type: prometheus
    access: proxy
    url: http://prometheus:9090
    isDefault: true
YAML


echo "[5/6] Start dockerized Prometheus+Grafana"
run_with_retry "$RETRY_ATTEMPTS" "$RETRY_DELAY_SEC" docker run --rm \
    --entrypoint promtool \
    -v "$workdir/prom:/data" \
    "$PROM_IMAGE" \
    tsdb create-blocks-from openmetrics /data/metrics.om /data/tsdb >/dev/null

run_with_retry "$RETRY_ATTEMPTS" "$RETRY_DELAY_SEC" docker network create "$net_name" >/dev/null

run_with_retry "$RETRY_ATTEMPTS" "$RETRY_DELAY_SEC" docker run -d --rm \
    --name "$prom_name" \
    --network "$net_name" \
    --network-alias prometheus \
    -v "$workdir/prom/prometheus.yml:/etc/prometheus/prometheus.yml" \
    -v "$workdir/prom/tsdb:/prometheus" \
    "$PROM_IMAGE" \
    --config.file=/etc/prometheus/prometheus.yml \
    --storage.tsdb.path=/prometheus \
    --storage.tsdb.retention.time=1d >/dev/null

PORT=${PORT:-$(python3 - <<'PY'
import socket
s = socket.socket()
s.bind(("127.0.0.1", 0))
print(s.getsockname()[1])
s.close()
PY
)}

run_with_retry "$RETRY_ATTEMPTS" "$RETRY_DELAY_SEC" docker run -d --rm \
    --name "$graf_name" \
    --network "$net_name" \
    -p "$PORT:3000" \
    -e GF_AUTH_ANONYMOUS_ENABLED=true \
    -e GF_AUTH_ANONYMOUS_ORG_ROLE=Admin \
    -e GF_AUTH_DISABLE_LOGIN_FORM=true \
    -e GF_USERS_ALLOW_SIGN_UP=false \
    -v "$workdir/provisioning:/etc/grafana/provisioning" \
    -v "$workdir/dashboards:/var/lib/grafana/dashboards" \
    "$GRAFANA_IMAGE" >/dev/null

for _ in $(seq 1 90); do
    if curl -sf "http://localhost:$PORT/api/health" >/dev/null; then
        break
    fi
    sleep 1
done

echo "[6.5/7] Validate synthetic series and selected panel queries"
validation_exit=0
set +e
python3 - <<'PY' "$prom_name" "$EFFECTIVE_METRICS_FILE" "$OUT_DIR/panels.json" "$OUT_DIR/validation.json"
import json
import subprocess
import sys
from urllib.parse import quote

prom_name = sys.argv[1]
metrics_file = sys.argv[2]
panels_file = sys.argv[3]
validation_out = sys.argv[4]

metrics = [m.strip() for m in open(metrics_file, encoding="utf-8").read().splitlines() if m.strip()]
panels = json.load(open(panels_file, encoding="utf-8"))

def prom_get(url):
    raw = subprocess.check_output(
        ["docker", "exec", prom_name, "wget", "-qO-", url],
        text=True,
    )
    return json.loads(raw)

def has_valid_value(result):
    if not isinstance(result, list) or not result:
        return False
    for item in result:
        if not isinstance(item, dict):
            continue
        value = item.get("value")
        if isinstance(value, list) and len(value) >= 2:
            v = value[1]
            if v not in ("NaN", "Inf", "-Inf", "null", ""):
                return True
        values = item.get("values")
        if isinstance(values, list):
            for pair in values:
                if isinstance(pair, list) and len(pair) >= 2:
                    v = pair[1]
                    if v not in ("NaN", "Inf", "-Inf", "null", ""):
                        return True
    return False

def series_exists(metric):
    try:
        url = f"http://127.0.0.1:9090/api/v1/series?match%5B%5D={quote(metric, safe='')}"
        data = prom_get(url).get("data", [])
        return bool(data)
    except Exception:
        return False

series_missing = []
series_ok = []
for metric in metrics:
    ok = series_exists(metric)
    if not ok and not metric.endswith(("_bucket", "_count", "_sum")):
        # Histogram base metrics are represented by *_bucket/_count/_sum.
        ok = any(series_exists(metric + suffix) for suffix in ("_bucket", "_count", "_sum"))
    if ok:
        series_ok.append(metric)
    else:
        series_missing.append(metric)

replace_pairs = [
    ("${k8s_cluster:regex}", "local"),
    ("$k8s_cluster", "local"),
    ("${tidb_cluster:regex}", "test"),
    ("$tidb_cluster", "test"),
    ("${instance:regex}", "i1"),
    ("$instance", "i1"),
    ("${worker_instance:regex}", "i1"),
    ("$worker_instance", "i1"),
    ("${db:regex}", "db1"),
    ("$db", "db1"),
    ("${titan_db:regex}", "db1"),
    ("$titan_db", "db1"),
    ("${command:regex}", "get"),
    ("$command", "get"),
    ("${keyspace_id:regex}", "1"),
    ("$keyspace_id", "1"),
    ("$optional_quantile", "0.99"),
    ("$additional_groupby", "instance"),
    ("$__rate_interval", "5m"),
    ("$__interval", "30s"),
]

def normalize_expr(expr):
    out = expr or ""
    for old, new in replace_pairs:
        out = out.replace(old, new)
    return out.strip()

def norm_text(value):
    return " ".join(str(value or "").strip().lower().split())

def panel_sort_key(panel):
    panel_id = panel.get("id")
    try:
        id_key = int(panel_id)
    except (TypeError, ValueError):
        id_key = 10**9
    return (norm_text(panel.get("row_title", "")), norm_text(panel.get("panel_title", "")), id_key)

panel_entries = []
for panel in panels.get("panels", []):
    panel_id = panel.get("id")
    row_title = panel.get("row_title", "")
    panel_title = panel.get("title", "")
    raw_exprs = [x for x in panel.get("exprs", []) if isinstance(x, str) and x.strip()]
    dedup_exprs = []
    seen_panel_expr = set()
    for raw_expr in raw_exprs:
        q = normalize_expr(raw_expr)
        if not q or q in seen_panel_expr:
            continue
        seen_panel_expr.add(q)
        dedup_exprs.append({"expr": raw_expr, "query": q})
    if not dedup_exprs:
        continue
    panel_entries.append(
        {
            "id": panel_id,
            "row_title": row_title,
            "panel_title": panel_title,
            "panel_key": f"{panel_id}:{row_title}:{panel_title}",
            "exprs": dedup_exprs,
        }
    )

panel_entries.sort(key=panel_sort_key)

query_items = []
seen_query = set()
panel_checked_queries = {}

def append_query(panel_item, expr_item):
    q = expr_item["query"]
    panel_key = panel_item["panel_key"]
    if q in seen_query:
        panel_checked_queries.setdefault(panel_key, set()).add(q)
        return True
    panel_checked_queries.setdefault(panel_key, set()).add(q)
    seen_query.add(q)
    query_items.append(
        {
            "id": panel_item["id"],
            "panel_key": panel_key,
            "row_title": panel_item["row_title"],
            "panel_title": panel_item["panel_title"],
            "expr": expr_item["expr"],
            "query": q,
        }
    )
    return True

# Pass 1: ensure each panel has at least one checked query.
for panel_item in panel_entries:
    append_query(panel_item, panel_item["exprs"][0])

# Pass 2: check additional queries.
for panel_item in panel_entries:
    for expr_item in panel_item["exprs"][1:]:
        append_query(panel_item, expr_item)

query_results = []
valid_queries = set()
query_errors = 0
first_failed_query = None
for item in query_items:
    query = item["query"]
    try:
        url = f"http://127.0.0.1:9090/api/v1/query?query={quote(query, safe='')}"
        payload = prom_get(url)
        status = payload.get("status")
        result = payload.get("data", {}).get("result", [])
        valid = status == "success" and has_valid_value(result)
        query_results.append(
            {
                **item,
                "status": status,
                "result_len": len(result) if isinstance(result, list) else 0,
                "valid": valid,
                "errorType": payload.get("errorType"),
                "error": payload.get("error"),
            }
        )
        if status != "success":
            query_errors += 1
            first_failed_query = {
                "row_title": item["row_title"],
                "panel_title": item["panel_title"],
                "id": item["id"],
                "expr": item["expr"],
                "query": query,
                "errorType": payload.get("errorType"),
                "error": payload.get("error"),
            }
            break
        if valid:
            valid_queries.add(query)
    except Exception as err:
        query_errors += 1
        first_failed_query = {
            "row_title": item["row_title"],
            "panel_title": item["panel_title"],
            "id": item["id"],
            "expr": item["expr"],
            "query": query,
            "errorType": "exception",
            "error": str(err),
        }
        query_results.append(
            {
                **item,
                "status": "exception",
                "result_len": 0,
                "valid": False,
                "errorType": "exception",
                "error": str(err),
            }
        )
        break

panels_without_data = []
for panel_item in panel_entries:
    checked_queries = panel_checked_queries.get(panel_item["panel_key"], set())
    if checked_queries and not any(q in valid_queries for q in checked_queries):
        panels_without_data.append(
            {
                "row_title": panel_item["row_title"],
                "panel_title": panel_item["panel_title"],
                "id": panel_item["id"],
            }
        )

panels_evaluated = sum(1 for panel_item in panel_entries if panel_checked_queries.get(panel_item["panel_key"]))
summary = {
    "fail_fast": True,
    "series_total": len(metrics),
    "series_ok": len(series_ok),
    "series_missing": series_missing,
    "queries_checked": len(query_items),
    "queries_valid": len(valid_queries),
    "query_errors": query_errors,
    "panels_checked": len(panel_entries),
    "panels_evaluated": panels_evaluated,
    "panels_without_data": panels_without_data,
    "first_failed_query": first_failed_query,
    "query_results": query_results,
}
with open(validation_out, "w", encoding="utf-8") as f:
    json.dump(summary, f, indent=2)

print(f"series_ok: {len(series_ok)}/{len(metrics)}")
print(f"queries_valid: {len(valid_queries)}/{len(query_items)}")
print(
    "panels_without_data: "
    f"{len(panels_without_data)} (evaluated={summary['panels_evaluated']})"
)

if series_missing:
    print("Missing synthetic series:")
    for m in series_missing[:30]:
        print(f"- {m}")
    if len(series_missing) > 30:
        print(f"... and {len(series_missing) - 30} more")

if panels_without_data:
    print("Panels without valid query result:")
    for p in panels_without_data[:30]:
        print(f"- {p['row_title']} :: {p['panel_title']} (id={p['id']})")
    if len(panels_without_data) > 30:
        print(f"... and {len(panels_without_data) - 30} more")

if first_failed_query:
    print("First failed query:")
    print(
        f"- {first_failed_query['row_title']} :: {first_failed_query['panel_title']} "
        f"(id={first_failed_query['id']})"
    )
    print(f"  expr: {first_failed_query['expr']}")
    print(f"  error: {first_failed_query.get('errorType')} {first_failed_query.get('error')}")
    sys.exit(2)

if series_missing or panels_without_data:
    sys.exit(2)
PY
validation_exit=$?
set -e
if [[ "$validation_exit" -ne 0 ]]; then
    echo "Synthetic validation failed with exit code: $validation_exit" >&2
fi

screenshot_exit=0
capture_status="failed"
capture_error=""

echo "[6/6] Capture screenshots"
uid=$(python3 - <<'PY' "$OUT_DIR/panels.json"
import json
import sys
print(json.load(open(sys.argv[1], encoding="utf-8")).get("uid", ""))
PY
)

slug=$(python3 - <<'PY' "$OUT_DIR/panels.json"
import json
import sys
print(json.load(open(sys.argv[1], encoding="utf-8")).get("slug", "dashboard"))
PY
)

if [[ -z "$uid" ]]; then
    screenshot_exit=2
    capture_status="failed"
    capture_error="Dashboard UID is missing in panels.json"
    echo "$capture_error" >&2
else
    vars='var-k8s_cluster=local&var-tidb_cluster=test&var-db=db1&var-titan_db=db1&var-command=get&var-instance=i1&var-worker_instance=i1&var-keyspace_id=1'

    set +e
    node "$CAPTURE_JS" \
        --base-url "http://localhost:$PORT" \
        --uid "$uid" \
        --slug "$slug" \
        --from "$FROM_MS" \
        --to "$TO_MS" \
        --vars "$vars" \
        --panels-json "$OUT_DIR/panels.json" \
        --expand-groups-file "$OUT_DIR/expanded-groups.txt" \
        --out-dir "$OUT_DIR"
    screenshot_exit=$?

    if [[ "$screenshot_exit" -eq 0 ]]; then
        python3 - <<'PY' "$OUT_DIR/capture-manifest.json" "$OUT_DIR/screenshots"
import json
import re
import subprocess
import sys
from pathlib import Path

manifest_path = Path(sys.argv[1])
screenshots_dir = Path(sys.argv[2])
manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
rows = manifest.get("row_screenshots", [])

def slugify(text: str) -> str:
    out = re.sub(r"[^a-z0-9]+", "-", text.lower()).strip("-")
    return out or "row"

groups = {}
for row in rows:
    key = (row.get("row_index"), row.get("row_title", "row"))
    groups.setdefault(key, []).append(row)

stitched = []
for (row_index, row_title), items in groups.items():
    items.sort(key=lambda x: x.get("segment", 0))
    images = []
    for item in items:
        rel = item.get("screenshot")
        if not rel:
            continue
        p = screenshots_dir / Path(rel).name
        if p.exists():
            images.append(p)
    if not images:
        continue

    idx = (row_index + 1) if isinstance(row_index, int) else 0
    out_name = f"row-{idx:02d}-long-{slugify(row_title)}.png"
    out_path = screenshots_dir / out_name

    if len(images) == 1:
        out_path.write_bytes(images[0].read_bytes())
    else:
        cmd = ["ffmpeg", "-y"]
        for p in images:
            cmd.extend(["-i", str(p)])
        labels = "".join(f"[{i}:v]" for i in range(len(images)))
        filter_complex = f"{labels}vstack=inputs={len(images)}[v]"
        cmd.extend(["-filter_complex", filter_complex, "-map", "[v]", str(out_path)])
        subprocess.run(cmd, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    stitched.append(
        {
            "row_index": row_index,
            "row_title": row_title,
            "segments": len(images),
            "screenshot": f"screenshots/{out_name}",
        }
    )
    for p in images:
        try:
            p.unlink()
        except OSError:
            pass

manifest["stitched_row_screenshots"] = stitched
manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
PY
        screenshot_exit=$?
    fi
fi
set -e

if [[ "$screenshot_exit" -ne 0 ]]; then
    capture_status="failed"
    capture_error="Screenshot stage failed (exit=$screenshot_exit)"
    echo "$capture_error" >&2
else
    capture_status="ok"
fi

if [[ ! -f "$OUT_DIR/capture-manifest.json" ]]; then
    python3 - <<'PY' "$OUT_DIR/capture-manifest.json" "$capture_status" "$capture_error"
import json
import sys
from pathlib import Path

manifest = {
    "dashboard_url": "",
    "row_expansion": None,
    "layout_screenshots": [],
    "row_screenshots": [],
    "stitched_row_screenshots": [],
    "matched_rows": [],
    "matched_panels": [],
    "capture_status": sys.argv[2],
    "capture_error": sys.argv[3],
}
Path(sys.argv[1]).write_text(json.dumps(manifest, indent=2), encoding="utf-8")
PY
else
    python3 - <<'PY' "$OUT_DIR/capture-manifest.json" "$capture_status" "$capture_error"
import json
import sys
from pathlib import Path

path = Path(sys.argv[1])
manifest = json.loads(path.read_text(encoding="utf-8"))
manifest["capture_status"] = sys.argv[2]
manifest["capture_error"] = sys.argv[3]
path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
PY
fi

python3 - <<'PY' "$OUT_DIR/panels.json" "$DIFF_METRICS_FILE" "$EFFECTIVE_METRICS_FILE" "$OUT_DIR/validation.json" "$OUT_DIR/summary.md" "$REPO" "$PR_NUM" "$DASHBOARD_PATH" "$validation_exit" "$screenshot_exit" "$OUT_DIR/expanded-groups.txt" "$OUT_DIR/capture-manifest.json" "$PREFLIGHT_MD" "$PREFLIGHT_REPORT"
import json
import sys
from pathlib import Path

panels = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
diff_metrics = [m.strip() for m in Path(sys.argv[2]).read_text(encoding="utf-8").splitlines() if m.strip()]
effective_metrics = [m.strip() for m in Path(sys.argv[3]).read_text(encoding="utf-8").splitlines() if m.strip()]
validation = json.loads(Path(sys.argv[4]).read_text(encoding="utf-8"))
out = Path(sys.argv[5])
repo = sys.argv[6]
pr_num = sys.argv[7]
dashboard_path = sys.argv[8]
validation_exit = int(sys.argv[9])
screenshot_exit = int(sys.argv[10])
expanded_groups = [g.strip() for g in Path(sys.argv[11]).read_text(encoding="utf-8").splitlines() if g.strip()]
capture_manifest = json.loads(Path(sys.argv[12]).read_text(encoding="utf-8"))
preflight_markdown_path = Path(sys.argv[13])
preflight_report_path = Path(sys.argv[14])
preflight = {}
if preflight_report_path.exists():
    preflight = json.loads(preflight_report_path.read_text(encoding="utf-8"))

lines = []
lines.append(f"# Grafana PR Check Summary")
lines.append("")
lines.append(f"- PR: https://github.com/{repo}/pull/{pr_num}")
lines.append(f"- Dashboard: `{dashboard_path}`")
lines.append(f"- Preflight: `{preflight_markdown_path}`")
lines.append(f"- Diff metrics: {len(diff_metrics)}")
lines.append(f"- Effective metrics: {len(effective_metrics)}")
lines.append(f"- Matched panels: {panels.get('matched_panel_count', 0)}")
lines.append(f"- Matched rows: {panels.get('matched_row_count', 0)}")
lines.append(f"- Synthetic validation result: {'PASS' if validation_exit == 0 else 'FAIL'}")
lines.append(f"- Screenshot capture result: {'PASS' if screenshot_exit == 0 else 'FAIL'}")
lines.append(
    f"- Synthetic series: {validation.get('series_ok', 0)}/{validation.get('series_total', 0)}"
)
lines.append(
    f"- Query validity: {validation.get('queries_valid', 0)}/{validation.get('queries_checked', 0)}"
)
lines.append(
    f"- Panels evaluated: {validation.get('panels_evaluated', 0)}/{validation.get('panels_checked', 0)}"
)
lines.append(f"- Panels without data: {len(validation.get('panels_without_data', []))}")
first_failed = validation.get("first_failed_query") or {}
if first_failed:
    lines.append(
        f"- First failed query: {first_failed.get('row_title', '')} :: "
        f"{first_failed.get('panel_title', '')} (id={first_failed.get('id')})"
    )
if preflight:
    lines.append(f"- Preflight checks: {preflight.get('checks_total', 0)} (failed={preflight.get('checks_failed', 0)})")
lines.append("")

lines.append("## Diff Metrics")
for m in diff_metrics:
    lines.append(f"- {m}")
lines.append("")

lines.append("## Effective Metrics")
for m in effective_metrics:
    lines.append(f"- {m}")
lines.append("")

missing_series = validation.get("series_missing", [])
if missing_series:
    lines.append("## Missing Synthetic Series")
    for m in missing_series:
        lines.append(f"- {m}")
    lines.append("")

panels_without_data = validation.get("panels_without_data", [])
if panels_without_data:
    lines.append("## Panels Without Data")
    for panel in panels_without_data:
        row = panel.get("row_title", "")
        title = panel.get("panel_title", "")
        pid = panel.get("id")
        lines.append(f"- {row} :: {title} (id={pid})")
    lines.append("")

lines.append("## Screenshots")
capture_status = capture_manifest.get("capture_status")
capture_error = capture_manifest.get("capture_error")
if capture_status and capture_status != "ok":
    lines.append(f"- Capture status: {capture_status}")
if capture_error:
    lines.append(f"- Capture note: {capture_error}")
stitched_rows = capture_manifest.get("stitched_row_screenshots", [])
layout_shots = capture_manifest.get("layout_screenshots", [])
if stitched_rows:
    for row in stitched_rows:
        title = row.get("row_title", "row")
        shot = row.get("screenshot", "")
        seg_count = row.get("segments")
        seg_text = f", stitched from {seg_count} segments" if seg_count else ""
        lines.append(f"- `{shot}` ({title}{seg_text})")

rows_to_show = []
if not stitched_rows:
    for shot in layout_shots:
        img = shot.get("screenshot", "")
        count = shot.get("matched_panels")
        suffix = f", matched panels {count}" if count else ""
        lines.append(f"- `{img}` (changed layout{suffix})")

    rows_to_show = [] if layout_shots else capture_manifest.get("row_screenshots", [])

for row in rows_to_show:
    title = row.get("row_title", "row")
    shot = row.get("screenshot", "")
    seg = row.get("segment")
    seg_text = f", segment {seg}" if seg else ""
    lines.append(f"- `{shot}` ({title}{seg_text})")

if expanded_groups:
    lines.append("")
    lines.append("## Expanded Groups")
    for g in expanded_groups:
        lines.append(f"- {g}")

out.write_text("\n".join(lines) + "\n", encoding="utf-8")
PY

echo "Artifacts written to: $OUT_DIR"

pr_update_exit=0
if [[ "$UPDATE_PR_BODY" == "1" ]]; then
    echo "[7/7] Update PR checklist tests subsection"
    if [[ -z "$PR_CHECKLIST_UPDATER" || ! -f "$PR_CHECKLIST_UPDATER" ]]; then
        echo "PR checklist updater script not found: $PR_CHECKLIST_UPDATER" >&2
        if [[ "$STRICT_PR_UPDATE" == "1" ]]; then
            pr_update_exit=$EXIT_PR_UPDATE
        fi
    else
        update_cmd=(
            python3 "$PR_CHECKLIST_UPDATER"
            --repo "$REPO"
            --pr "$PR_NUM"
            --grafana-skill-command "> /check-metrics-grafana $PR_NUM"
        )

        if [[ -n "$GRAFANA_SCREENSHOT_URLS" ]]; then
            while IFS= read -r screenshot_url; do
                [[ -z "$screenshot_url" ]] && continue
                update_cmd+=(--grafana-screenshot-url "$screenshot_url")
            done < <(python3 - <<'PY' "$GRAFANA_SCREENSHOT_URLS"
import re
import sys

raw = sys.argv[1].strip()
for token in re.split(r"[\s,]+", raw):
    token = token.strip()
    if token:
        print(token)
PY
)
        fi

        if ! "${update_cmd[@]}"; then
            echo "Failed to update PR checklist tests subsection." >&2
            echo "You can retry manually:" >&2
            echo "python3 $PR_CHECKLIST_UPDATER --repo $REPO --pr $PR_NUM --grafana-skill-command '> /check-metrics-grafana $PR_NUM'" >&2
            if [[ "$STRICT_PR_UPDATE" == "1" ]]; then
                pr_update_exit=$EXIT_PR_UPDATE
            fi
        fi
    fi
fi

final_exit=0
if [[ "$validation_exit" -ne 0 ]]; then
    final_exit=$EXIT_VALIDATION
elif [[ "$screenshot_exit" -ne 0 ]]; then
    final_exit=$EXIT_SCREENSHOT
elif [[ "$pr_update_exit" -ne 0 ]]; then
    final_exit=$pr_update_exit
fi

if [[ "$final_exit" -ne 0 ]]; then
    echo "Completed with failures (exit=$final_exit). Review $OUT_DIR/summary.md" >&2
    exit "$final_exit"
fi

echo "Completed successfully. Review $OUT_DIR/summary.md"
