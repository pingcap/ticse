#!/usr/bin/env python3
# Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

"""Materialize and verify the pinned table-local Sysbench Lua harness."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys
from typing import Any


SCRIPT_DIR = Path(__file__).resolve().parent
MANIFEST_PATH = SCRIPT_DIR / "manifest.json"
PATCH_DIR = SCRIPT_DIR / "patches"
PREPARE_SCRIPT = SCRIPT_DIR / "prepare.lua"


class HarnessError(RuntimeError):
    """A deterministic materialization or equivalence failure."""


def sha256_file(path: Path) -> str:
    """Return the lowercase SHA-256 digest for one file."""
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def load_manifest() -> dict[str, Any]:
    """Load the checked-in source and workload contract manifest."""
    try:
        manifest = json.loads(MANIFEST_PATH.read_text())
    except (OSError, json.JSONDecodeError) as error:
        raise HarnessError(f"cannot read {MANIFEST_PATH}: {error}") from error
    if manifest.get("schema_version") != "1.0":
        raise HarnessError("unsupported Sysbench harness manifest version")
    return manifest


def verify_source(source_root: Path, binary: Path, manifest: dict[str, Any]) -> Path:
    """Verify the pinned Git revision, binary, and every consumed Lua file."""
    result = subprocess.run(
        ["git", "-C", str(source_root), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    )
    actual_commit = result.stdout.strip()
    if actual_commit != manifest["source_commit"]:
        raise HarnessError(
            f"Sysbench source commit mismatch: {actual_commit} != "
            f"{manifest['source_commit']}"
        )
    if sha256_file(binary) != manifest["binary_sha256"]:
        raise HarnessError("Sysbench binary SHA-256 mismatch")

    lua_dir = source_root / "src" / "lua"
    for name, expected in manifest["files"].items():
        path = lua_dir / name
        actual = sha256_file(path)
        if actual != expected:
            raise HarnessError(f"pinned Lua digest mismatch for {name}: {actual}")
    return lua_dir


def suffix_from(source: str, marker: str) -> str:
    """Return a source suffix beginning at an exact Lua function marker."""
    offset = source.find(marker)
    if offset < 0:
        raise HarnessError(f"missing Lua marker: {marker}")
    return source[offset:]


def normalize_insert_table_assignment(source: str) -> str:
    """Normalize the one allowed oltp_insert table-selection expression."""
    normalized, replacements = re.subn(
        r'(?m)^\s*local table_name = "sbtest" \.\. .+$',
        "   local table_name = <WORKER_LOCAL_TABLE>",
        source,
    )
    if replacements != 1:
        raise HarnessError("oltp_insert must contain one table_name assignment")
    return normalized


def normalize_insert_id_assignment(source: str) -> str:
    """Normalize the pinned and client-generated oltp_insert ID assignments."""
    upstream = re.compile(
        r"(?m)^      if \(sysbench\.opt\.auto_inc\) then\n"
        r"         i = 0\n"
        r"      else\n"
        r"         -- Convert a uint32_t value to SQL INT\n"
        r"         i = sysbench\.rand\.unique\(\) - 2147483648\n"
        r"      end$"
    )
    generated = re.compile(
        r"(?m)^      insert_sequence = insert_sequence \+ 1\n"
        r"      i = sysbench\.opt\.oltp_insert_id_offset \+ insert_sequence$"
    )
    upstream_matches = len(upstream.findall(source))
    generated_matches = len(generated.findall(source))
    if upstream_matches + generated_matches != 1:
        raise HarnessError("oltp_insert must contain one recognized ID assignment")
    normalized = upstream.sub("      <INSERT_ID_ASSIGNMENT>", source)
    return generated.sub("      <INSERT_ID_ASSIGNMENT>", normalized)


def connection_calls(source: str) -> list[str]:
    """Return ordered connection method calls in a Lua source fragment."""
    return re.findall(r"\bcon:([a-z_]+)\s*\(", source)


def verify_equivalence(upstream: Path, generated: Path, manifest: dict[str, Any]) -> None:
    """Prove that adaptations preserve each workload's measured event shape."""
    for name in manifest["unchanged_workloads"]:
        if (upstream / name).read_bytes() != (generated / name).read_bytes():
            raise HarnessError(f"unchanged workload drifted: {name}")

    upstream_common = (upstream / "oltp_common.lua").read_text()
    generated_common = (generated / "oltp_common.lua").read_text()
    marker = "function execute_point_selects()"
    common_end = "-- Re-prepare statements if we have reconnected"
    upstream_execution = suffix_from(upstream_common, marker).split(common_end, 1)[0]
    generated_execution = suffix_from(generated_common, marker).split(common_end, 1)[0]
    if upstream_execution != generated_execution:
        raise HarnessError("oltp_common measured execute functions drifted")

    for name in ("select_random_points.lua", "select_random_ranges.lua"):
        upstream_event = suffix_from((upstream / name).read_text(), "function event()")
        generated_event = suffix_from((generated / name).read_text(), "function event()")
        if upstream_event != generated_event:
            raise HarnessError(f"measured event body drifted: {name}")

    upstream_insert = normalize_insert_id_assignment(
        normalize_insert_table_assignment(
            suffix_from((upstream / "oltp_insert.lua").read_text(), "function event()")
        )
    )
    generated_insert = normalize_insert_id_assignment(
        normalize_insert_table_assignment(
            suffix_from((generated / "oltp_insert.lua").read_text(), "function event()")
        )
    )
    if upstream_insert != generated_insert:
        raise HarnessError(
            "oltp_insert changed beyond worker-local table and ID selection"
        )
    generated_insert_source = (generated / "oltp_insert.lua").read_text()
    if (
        "sysbench.cmdline.options.oltp_insert_id_offset" not in generated_insert_source
        or "insert_sequence=0" not in generated_insert_source
    ):
        raise HarnessError("oltp_insert compatibility bounds drifted")

    upstream_bulk = suffix_from(
        (upstream / "bulk_insert.lua").read_text(), "function event()"
    ).split("function thread_done", 1)[0]
    generated_bulk = suffix_from(
        (generated / "bulk_insert.lua").read_text(), "function event()"
    ).split("function thread_done", 1)[0]
    if connection_calls(upstream_bulk) != ["bulk_insert_init", "bulk_insert_next"]:
        raise HarnessError("unexpected pinned bulk_insert event call order")
    if connection_calls(generated_bulk) != ["bulk_insert_init", "bulk_insert_next"]:
        raise HarnessError("compatibility bulk_insert event call order drifted")
    generated_bulk_source = (generated / "bulk_insert.lua").read_text()
    if (
        "con:query" in generated_bulk
        or "row_padding=string.rep(\"x\", 600)" not in generated_bulk_source
        or "cursize = sysbench.opt.bulk_insert_id_offset" not in generated_bulk_source
        or "bulk_insert_started = true" not in generated_bulk
    ):
        raise HarnessError("bulk_insert compatibility bounds drifted")

    contracts = manifest["event_sql_contract"]
    expected_names = set(manifest["files"]) - {"oltp_common.lua"}
    if set(contracts) != expected_names:
        raise HarnessError("event SQL contracts do not cover exactly ten workloads")


def materialize(source_root: Path, binary: Path, output: Path) -> dict[str, Any]:
    """Create a verified runnable harness from the pinned upstream checkout."""
    manifest = load_manifest()
    upstream = verify_source(source_root, binary, manifest)
    if output.exists() and any(output.iterdir()):
        raise HarnessError(f"output directory is not empty: {output}")
    output.mkdir(parents=True, exist_ok=True)

    for name in manifest["files"]:
        shutil.copyfile(upstream / name, output / name)
    shutil.copyfile(PREPARE_SCRIPT, output / PREPARE_SCRIPT.name)

    for target, patch_name in manifest["patched_workloads"].items():
        subprocess.run(
            [
                "patch",
                "--batch",
                "--forward",
                "--silent",
                target,
                str(PATCH_DIR / patch_name),
            ],
            cwd=output,
            check=True,
        )

    verify_equivalence(upstream, output, manifest)
    generated_sha256 = {
        path.name: sha256_file(path) for path in sorted(output.glob("*.lua"))
    }
    if generated_sha256 != manifest["generated_sha256"]:
        raise HarnessError("materialized Lua SHA-256 inventory drifted")
    evidence = {
        "binary_sha256": sha256_file(binary),
        "event_sql_contract": manifest["event_sql_contract"],
        "generated_sha256": generated_sha256,
        "source_commit": manifest["source_commit"],
        "source_sha256": manifest["files"],
        "verification": "passed",
    }
    (output / "verification.json").write_text(
        json.dumps(evidence, indent=2, sort_keys=True) + "\n"
    )
    return evidence


def build_parser() -> argparse.ArgumentParser:
    """Build the command-line parser for the materialization tool."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-root", required=True, type=Path)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    return parser


def main() -> int:
    """Materialize the harness or print a concise deterministic failure."""
    arguments = build_parser().parse_args()
    try:
        evidence = materialize(
            arguments.source_root.resolve(),
            arguments.binary.resolve(),
            arguments.output.resolve(),
        )
    except (HarnessError, OSError, subprocess.CalledProcessError) as error:
        print(f"sysbench harness error: {error}", file=sys.stderr)
        return 1
    print(json.dumps(evidence, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
