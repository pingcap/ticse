#!/usr/bin/env python3
"""Extract Prometheus metric names from PromQL expressions via AST parsing."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import subprocess
import sys
from pathlib import Path
from typing import Any


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Extract metrics from PromQL expressions via AST")
    p.add_argument("--exprs-json", required=True, help="JSON file containing changed expressions")
    p.add_argument("--metrics-out", required=True, help="Output metrics text file")
    p.add_argument("--details-out", required=True, help="Output details JSON file")
    return p.parse_args()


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


def load_expr_rows(path: Path) -> list[dict[str, Any]]:
    rows = json.loads(path.read_text(encoding="utf-8"))
    out: list[dict[str, Any]] = []
    for idx, row in enumerate(rows):
        if not isinstance(row, dict):
            continue
        expr = row.get("expr")
        if not isinstance(expr, str) or not expr.strip():
            continue
        item = dict(row)
        item["_index"] = idx
        item["expr"] = expr.strip()
        item["expr_normalized"] = normalize_expr_for_parser(item["expr"])
        item["expr_hash"] = hashlib.sha1(item["expr"].encode("utf-8")).hexdigest()[:12]
        out.append(item)
    return out


def run_helper(rows: list[dict[str, Any]], helper_dir: Path) -> dict[str, Any]:
    req = {"exprs": [{"index": r["_index"], "expr": r["expr_normalized"]} for r in rows]}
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
            "failed to run promql AST helper. "
            "Ensure Go toolchain and network access for module download are available.\n"
            f"stdout:\n{proc.stdout}\n"
            f"stderr:\n{proc.stderr}"
        )
    try:
        return json.loads(proc.stdout)
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"invalid helper JSON output: {exc}\nraw:\n{proc.stdout}") from exc


def main() -> None:
    args = parse_args()
    exprs_path = Path(args.exprs_json)
    metrics_out = Path(args.metrics_out)
    details_out = Path(args.details_out)

    helper_dir = Path(__file__).resolve().parent / "promql_ast_helper"
    if not helper_dir.exists():
        raise RuntimeError(f"helper dir not found: {helper_dir}")

    rows = load_expr_rows(exprs_path)
    if not rows:
        metrics_out.write_text("", encoding="utf-8")
        details_out.write_text(
            json.dumps(
                {
                    "exprs_total": 0,
                    "parsed_ok": 0,
                    "parse_errors": [],
                    "metrics_unique": 0,
                    "metrics": [],
                    "rows": [],
                },
                indent=2,
            ),
            encoding="utf-8",
        )
        print("expressions: 0")
        print("metrics: 0")
        return

    helper_out = run_helper(rows, helper_dir)
    result_by_idx = {
        int(x.get("index")): x
        for x in helper_out.get("results", [])
        if isinstance(x, dict) and isinstance(x.get("index"), int)
    }

    detail_rows: list[dict[str, Any]] = []
    metrics_set: set[str] = set()
    parse_errors: list[dict[str, Any]] = []
    parsed_ok = 0
    for row in rows:
        idx = row["_index"]
        result = result_by_idx.get(idx, {})
        raw_metrics = result.get("metrics")
        if not isinstance(raw_metrics, list):
            raw_metrics = []
        metrics = [m for m in raw_metrics if isinstance(m, str) and m]
        err = result.get("error") if isinstance(result.get("error"), str) else ""
        if err:
            parse_errors.append(
                {
                    "expr_hash": row["expr_hash"],
                    "expr": row["expr"],
                    "expr_normalized": row["expr_normalized"],
                    "error": err,
                }
            )
        else:
            parsed_ok += 1
            metrics_set.update(metrics)
        detail_rows.append(
            {
                "expr_hash": row["expr_hash"],
                "expr": row["expr"],
                "expr_normalized": row["expr_normalized"],
                "metrics": sorted(set(metrics)),
                "parse_error": err,
                "source_line": row.get("source_line"),
            }
        )

    metrics = sorted(metrics_set)
    metrics_out.write_text(("\n".join(metrics) + "\n") if metrics else "", encoding="utf-8")
    details_out.write_text(
        json.dumps(
            {
                "exprs_total": len(rows),
                "parsed_ok": parsed_ok,
                "parse_errors": parse_errors,
                "metrics_unique": len(metrics),
                "metrics": metrics,
                "rows": detail_rows,
            },
            indent=2,
        ),
        encoding="utf-8",
    )

    print(f"expressions: {len(rows)}")
    print(f"parsed_ok: {parsed_ok}")
    print(f"parse_errors: {len(parse_errors)}")
    print(f"metrics: {len(metrics)}")


if __name__ == "__main__":
    try:
        main()
    except Exception as err:
        print(str(err), file=sys.stderr)
        sys.exit(2)
