#!/usr/bin/env python3
# Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

"""Offline contract and evidence validator for the Table Group Web3 gate."""

from __future__ import annotations

import argparse
import contextlib
import dataclasses
import hashlib
import json
import math
import os
from pathlib import Path, PurePosixPath
import re
import subprocess
import sys
import tempfile
from typing import Any, Iterable, Sequence


SCRIPT_DIR = Path(__file__).resolve().parent
DEFAULT_CONTRACT = SCRIPT_DIR / "manifest.json"
CONTRACT_MAX_BYTES = 1024 * 1024
HASH_CHUNK_BYTES = 1024 * 1024
MAX_ISSUES = 100
MAX_COUNTER = (1 << 63) - 1
MAX_METRIC = 1_000_000_000_000_000.0
QPS_RELATIVE_TOLERANCE = 0.01
ADDRESS_PATTERN = re.compile(r"0x[0-9a-f]{40}\Z")
SECRET_FIELD_PATTERN = re.compile(
    r"(?:^|_)(?:password|passwd|credential|credentials|secret_key|"
    r"secret_access_key|access_key|access_key_id|session_token|auth_token|"
    r"bearer|dsn|signed_url|authorization)(?:$|_)",
    re.IGNORECASE,
)
GO_RAW_CONSTANT_PATTERN = re.compile(
    r"\bconst\s+(?P<name>[A-Za-z_][A-Za-z0-9_]*)\s*=\s*`(?P<value>.*?)`",
    re.DOTALL,
)
REQUIRED_QUERIES = ("q1", "q2", "flex")
AUTHORITATIVE_QUERIES = ("q1", "q2")
REQUIRED_LATENCIES = ("min", "p50", "p90", "p95", "p99", "max", "mean")
EXPECTED_SOURCE_COMMIT = "9fafe03124065d870afc4bb8fc5c7ca9577b0148"
EXPECTED_SOURCE_FILES = {
    "cmd/web3lake/main.go": "506c275a5b462342bf5c8583071c45f357ce353e619bacee2a59fdd7a170bbd2",
    "cmd/web3lake/main_test.go": "ea59538eebe56d0b72d7e64d1e5e7bb3cb997f1477f1d621cad65ab2eeeaf886",
    "cmd/web3lake/params/token_addresses.txt": "c2de3b803958dfc1305b2a9de01016c9a13e1eddc6d029cf0ac09deab16ffec2",
    "cmd/web3lake/params/wallet_addresses.txt": "235baf27c2c41f28a9dd200e9897537144182e9a6541c54dbfff6548929263e5",
    "go.mod": "9a4d74f314c1b05da6293342dfad3f19ffeff605c01c55755b53e17b26ba4725",
    "go.sum": "382786c36b583827749dd51dbfcb3c5e4b2650e6ffe9fdfef9b6dfdda04ade8a",
}
EXPECTED_BINARY = {
    "go_version": "go1.26.2",
    "goos": "linux",
    "goarch": "amd64",
    "cgo_enabled": False,
    "build_argv": [
        "go",
        "build",
        "-trimpath",
        "-buildvcs=false",
        "-ldflags=-buildid=",
        "-o",
        "web3lake-linux-amd64",
        "./cmd/web3lake",
    ],
    "sha256": "97f8f96b48abde5948a13c2e662de11eeee659f26368d18b58c178d1d0fc1b57",
}
EXPECTED_DATASET = {
    "bucket": "pr20031-web3-copy-154343023214-20260802",
    "prefix": "lake_export/web3_test_01/",
    "expected_objects": 303,
    "expected_bytes": 21_250_837_292,
    "expected_rows": 100_000_000,
}
EXPECTED_DATASET_LIMITS = {
    "maximum_manifest_bytes": 64 * 1024 * 1024,
    "maximum_objects": 100_000,
    "maximum_key_bytes": 4_096,
    "maximum_integrity_bytes": 1_024,
}
EXPECTED_SCHEMA = {
    "database": "web3_test_01",
    "table": "web3_test_01",
    "contract_path": "schema-contract.sql",
    "contract_sha256": "c5d4d33b27bb59171d7f6e49e0d70ba733712ea43083eb667550eb75b392c12b",
    "visible_columns": 50,
    "hidden_handle": True,
    "secondary_indexes": [
        "idx_web3_q1_wallet_recent",
        "idx_web3_q2_token_balance",
        "idx_web3_flex_token_balance_recent",
    ],
    "matched_baseline_candidate": True,
    "statistics_generation_matched": True,
}
EXPECTED_CANDIDATE_PLACEMENT = {
    "fragment_count": 1,
    "region_count": 1,
    "replicas": 3,
    "table_and_local_indexes_same_fragment": True,
    "region_unsplittable": True,
}
EXPECTED_EVIDENCE_LIMITS = {
    "maximum_contract_bytes": 1024 * 1024,
    "maximum_summary_bytes": 1024 * 1024,
    "maximum_issues": 100,
    "hash_chunk_bytes": 1024 * 1024,
}
EXPECTED_PROFILE = {
    "driver": "mysql",
    "client_entry": "TiProxy",
    "database": "web3_test_01",
    "projection": "all",
    "statement_mode": "prepared-per-connection",
    "parameter_pool_count": 200,
    "parameter_cycle_length": 4_096,
    "platform_id": 14,
    "limit": 100,
    "concurrency": 16,
    "seed": 20_260_803,
    "warmup_per_worker": 20,
    "duration_seconds": 600,
    "query_timeout_seconds": 120,
    "authoritative_queries_run_separately": True,
    "fixed_parameters_allowed": False,
}
EXPECTED_CORRECTNESS_PROFILE = {
    "cross_topology": True,
    "left_driver": "mysql",
    "right_driver": "mysql",
    "projection": "all",
    "fixed_parameter": False,
    "concurrency": 16,
    "warmup_per_worker": 20,
    "statement_mode": "prepared-per-connection",
    "parameter_pool_count": 200,
    "parameter_cycle_length": 4_096,
}
EXPECTED_TOPOLOGIES = {
    "baseline": {
        "pd_count": 1,
        "tiproxy_count": 1,
        "tidb_count": 3,
        "tikv_count": 3,
        "cse_count": 0,
        "replicas": 3,
    },
    "candidate": {
        "pd_count": 1,
        "tiproxy_count": 1,
        "tidb_count": 0,
        "tikv_count": 0,
        "cse_count": 3,
        "replicas": 3,
    },
}


class HarnessError(RuntimeError):
    """A bounded, operator-facing harness error."""


@dataclasses.dataclass(frozen=True, order=True)
class Issue:
    """One deterministic validation issue with no rejected input value."""

    code: str
    path: str
    message: str

    def as_dict(self) -> dict[str, str]:
        return dataclasses.asdict(self)


class Issues:
    """Bounded issue collector that keeps insertion order."""

    def __init__(self, maximum: int = MAX_ISSUES) -> None:
        self.maximum = maximum
        self.values: list[Issue] = []
        self.truncated = False

    def add(self, code: str, path: str, message: str) -> None:
        if len(self.values) >= self.maximum:
            self.truncated = True
            return
        self.values.append(Issue(code=code, path=path, message=message))

    def extend(self, values: Iterable[Issue]) -> None:
        for value in values:
            self.add(value.code, value.path, value.message)

    def as_list(self) -> list[dict[str, str]]:
        result = [value.as_dict() for value in self.values]
        if self.truncated:
            result.append(
                Issue(
                    code="issues.truncated",
                    path="$",
                    message=f"validation stopped after {self.maximum} issues",
                ).as_dict()
            )
        return result


def canonical_json_bytes(value: Any) -> bytes:
    """Return the canonical JSON encoding used for all evidence hashes."""

    return (json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n").encode()


def sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def sha256_json(value: Any) -> str:
    return sha256_bytes(canonical_json_bytes(value))


def sha256_file(path: Path, chunk_bytes: int = HASH_CHUNK_BYTES) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(chunk_bytes), b""):
            digest.update(chunk)
    return digest.hexdigest()


def atomic_write_json(path: Path, value: Any) -> None:
    """Atomically publish canonical JSON to a previously unused path."""

    path.parent.mkdir(parents=True, exist_ok=True)
    if path.is_symlink():
        raise HarnessError("refusing to replace a symlink output")
    if path.exists():
        raise HarnessError("refusing to replace output that already exists")
    descriptor, temporary_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "wb") as destination:
            destination.write(canonical_json_bytes(value))
            destination.flush()
            os.fsync(destination.fileno())
        os.chmod(temporary, 0o600)
        try:
            os.link(temporary, path, follow_symlinks=False)
        except FileExistsError as error:
            raise HarnessError("refusing to replace output that already exists") from error
        except OSError as error:
            raise HarnessError("cannot publish output") from error
    finally:
        with contextlib.suppress(FileNotFoundError):
            temporary.unlink()


def load_json_bounded(path: Path, maximum_bytes: int) -> Any:
    """Read one bounded regular JSON file."""

    if path.is_symlink() or not path.is_file():
        raise HarnessError("input must be a regular non-symlink file")
    size = path.stat().st_size
    if size > maximum_bytes:
        raise HarnessError(f"input exceeds {maximum_bytes} bytes")
    try:
        return json.loads(path.read_bytes())
    except (OSError, UnicodeError, json.JSONDecodeError, RecursionError) as error:
        raise HarnessError("input is not valid JSON") from error


def schema_major(value: Any) -> int | None:
    if not isinstance(value, str):
        return None
    with contextlib.suppress(ValueError):
        return int(value.split(".", 1)[0])
    return None


def nested(value: Any, *path: str) -> Any:
    current = value
    for component in path:
        if not isinstance(current, dict):
            return None
        current = current.get(component)
    return current


def require_equal(
    issues: Issues,
    value: Any,
    expected: Any,
    path: str,
    code: str = "contract.value",
) -> None:
    if value != expected:
        issues.add(code, path, "value does not match the frozen contract")


def iter_secret_paths(value: Any, path: str = "$") -> Iterable[str]:
    if isinstance(value, dict):
        for key, child in value.items():
            field = str(key)
            child_path = f"{path}.{field}"
            if SECRET_FIELD_PATTERN.search(field):
                yield child_path
            yield from iter_secret_paths(child, child_path)
    elif isinstance(value, list):
        for index, child in enumerate(value):
            yield from iter_secret_paths(child, f"{path}[{index}]")


def validate_no_secret_fields(value: Any, issues: Issues) -> None:
    for path in iter_secret_paths(value):
        issues.add("security.secret_field", path, "credential-shaped fields are forbidden")


def validate_contract(contract: Any, contract_dir: Path = SCRIPT_DIR) -> list[Issue]:
    """Validate the immutable U0 benchmark contract."""

    issues = Issues()
    if not isinstance(contract, dict):
        issues.add("contract.type", "$", "contract root must be an object")
        return issues.values
    validate_no_secret_fields(contract, issues)
    if schema_major(contract.get("schema_version")) != 1:
        issues.add("contract.version", "$.schema_version", "unsupported major version")
    require_equal(
        issues,
        contract.get("kind"),
        "table-group-m1-web3-benchmark-contract",
        "$.kind",
    )
    require_equal(
        issues,
        nested(contract, "source", "commit"),
        EXPECTED_SOURCE_COMMIT,
        "$.source.commit",
    )
    source = contract.get("source")
    if not isinstance(source, dict):
        issues.add("contract.source", "$.source", "source contract must be an object")
    else:
        require_equal(
            issues,
            source.get("repository"),
            "dbsid/hbx-web3",
            "$.source.repository",
            "contract.source",
        )
        require_equal(
            issues,
            source.get("query_source"),
            "cmd/web3lake/main.go",
            "$.source.query_source",
            "contract.source",
        )
        require_equal(
            issues,
            source.get("required_files"),
            EXPECTED_SOURCE_FILES,
            "$.source.required_files",
            "contract.source",
        )
    binary = contract.get("binary")
    if not isinstance(binary, dict):
        issues.add("contract.binary", "$.binary", "binary contract must be an object")
    else:
        for key, expected in EXPECTED_BINARY.items():
            require_equal(
                issues,
                binary.get(key),
                expected,
                f"$.binary.{key}",
                "contract.binary",
            )
    dataset = contract.get("dataset")
    if not isinstance(dataset, dict):
        issues.add("contract.dataset", "$.dataset", "dataset must be an object")
    else:
        for key, expected in EXPECTED_DATASET.items():
            require_equal(issues, dataset.get(key), expected, f"$.dataset.{key}")
        for key, expected in EXPECTED_DATASET_LIMITS.items():
            require_equal(
                issues,
                dataset.get(key),
                expected,
                f"$.dataset.{key}",
                "contract.limit",
            )

    schema = contract.get("schema")
    if not isinstance(schema, dict):
        issues.add("contract.schema", "$.schema", "schema contract must be an object")
    else:
        for key, expected in EXPECTED_SCHEMA.items():
            require_equal(
                issues,
                schema.get(key),
                expected,
                f"$.schema.{key}",
                "contract.schema",
            )
        placement = schema.get("candidate_placement")
        if not isinstance(placement, dict):
            issues.add(
                "contract.schema",
                "$.schema.candidate_placement",
                "candidate placement must be an object",
            )
        else:
            for key, expected in EXPECTED_CANDIDATE_PLACEMENT.items():
                require_equal(
                    issues,
                    placement.get(key),
                    expected,
                    f"$.schema.candidate_placement.{key}",
                    "contract.schema",
                )

    evidence_limits = contract.get("evidence_limits")
    if not isinstance(evidence_limits, dict):
        issues.add("contract.limit", "$.evidence_limits", "evidence limits must be an object")
    else:
        for key, expected in EXPECTED_EVIDENCE_LIMITS.items():
            require_equal(
                issues,
                evidence_limits.get(key),
                expected,
                f"$.evidence_limits.{key}",
                "contract.limit",
            )

    profile = contract.get("profile")
    if not isinstance(profile, dict):
        issues.add("contract.profile", "$.profile", "profile must be an object")
    else:
        for key, expected in EXPECTED_PROFILE.items():
            require_equal(
                issues,
                profile.get(key),
                expected,
                f"$.profile.{key}",
                "contract.profile",
            )
        query_rows = profile.get("queries")
        if not isinstance(query_rows, list):
            issues.add("contract.queries", "$.profile.queries", "queries must be an array")
        else:
            by_name = {
                row.get("name"): row
                for row in query_rows
                if isinstance(row, dict) and isinstance(row.get("name"), str)
            }
            require_equal(issues, set(by_name), set(REQUIRED_QUERIES), "$.profile.queries")
            for name in AUTHORITATIVE_QUERIES:
                require_equal(
                    issues,
                    nested(by_name.get(name), "authoritative"),
                    True,
                    f"$.profile.queries.{name}.authoritative",
                )
            require_equal(
                issues,
                nested(by_name.get("flex"), "required"),
                True,
                "$.profile.queries.flex.required",
            )
            for name, row in by_name.items():
                require_equal(
                    issues,
                    row.get("table"),
                    nested(contract, "schema", "table"),
                    f"$.profile.queries.{name}.table",
                )

    correctness = contract.get("correctness")
    if not isinstance(correctness, dict):
        issues.add(
            "contract.correctness",
            "$.correctness",
            "correctness contract must be an object",
        )
    else:
        for key, expected in EXPECTED_CORRECTNESS_PROFILE.items():
            require_equal(
                issues,
                correctness.get(key),
                expected,
                f"$.correctness.{key}",
                "contract.correctness",
            )

    topologies = contract.get("topologies")
    if not isinstance(topologies, dict):
        issues.add("contract.topologies", "$.topologies", "topologies must be an object")
    else:
        for role, expected_values in EXPECTED_TOPOLOGIES.items():
            topology = topologies.get(role)
            if not isinstance(topology, dict):
                issues.add("contract.topology", f"$.topologies.{role}", "missing topology")
                continue
            for key, expected in expected_values.items():
                require_equal(
                    issues,
                    topology.get(key),
                    expected,
                    f"$.topologies.{role}.{key}",
                )

    require_equal(
        issues,
        nested(contract, "thresholds", "minimum_qps_multiple"),
        10.0,
        "$.thresholds.minimum_qps_multiple",
    )
    require_equal(
        issues,
        nested(contract, "thresholds", "maximum_candidate_to_baseline_p99_ratio"),
        1.0,
        "$.thresholds.maximum_candidate_to_baseline_p99_ratio",
    )
    require_equal(
        issues,
        nested(contract, "locality", "candidate_maximum_remote_row_lookup_rpcs"),
        0,
        "$.locality.candidate_maximum_remote_row_lookup_rpcs",
    )
    require_equal(
        issues,
        nested(contract, "locality", "candidate_maximum_remote_execution_fallbacks"),
        0,
        "$.locality.candidate_maximum_remote_execution_fallbacks",
    )

    required_counters = nested(contract, "locality", "required_counters")
    expected_counters = {
        "index_entries_scanned",
        "table_rows_looked_up",
        "rows_returned",
        "local_cache_hits",
        "local_cache_misses",
        "participants",
        "regions_contacted",
        "execution_rpcs",
        "remote_row_lookup_rpcs",
        "remote_execution_fallbacks",
        "retries",
    }
    if not isinstance(required_counters, list) or set(required_counters) != expected_counters:
        issues.add(
            "contract.locality",
            "$.locality.required_counters",
            "required locality counter set does not match the gate",
        )

    schema_path = nested(contract, "schema", "contract_path")
    schema_hash = nested(contract, "schema", "contract_sha256")
    if isinstance(schema_path, str) and isinstance(schema_hash, str):
        resolved = safe_contract_child(contract_dir, schema_path, issues, "$.schema.contract_path")
        if resolved is not None and sha256_file(resolved) != schema_hash:
            issues.add("contract.schema_hash", "$.schema.contract_sha256", "schema hash mismatch")
    else:
        issues.add("contract.schema", "$.schema", "schema path/hash are required")
    return issues.values


def safe_contract_child(
    root: Path,
    relative: str,
    issues: Issues,
    issue_path: str,
) -> Path | None:
    pure = PurePosixPath(relative)
    if pure.is_absolute() or ".." in pure.parts or not pure.parts:
        issues.add("path.relative", issue_path, "path must stay below the contract root")
        return None
    candidate = root.joinpath(*pure.parts)
    try:
        root_resolved = root.resolve(strict=True)
        candidate_resolved = candidate.resolve(strict=True)
        candidate_resolved.relative_to(root_resolved)
    except (OSError, ValueError):
        issues.add("path.escape", issue_path, "path cannot be resolved below the root")
        return None
    if candidate.is_symlink() or not candidate_resolved.is_file():
        issues.add("path.file", issue_path, "path must be a regular non-symlink file")
        return None
    return candidate_resolved


def is_positive_int(value: Any) -> bool:
    return (
        isinstance(value, int)
        and not isinstance(value, bool)
        and 0 < value <= MAX_COUNTER
    )


def is_nonnegative_int(value: Any) -> bool:
    return (
        isinstance(value, int)
        and not isinstance(value, bool)
        and 0 <= value <= MAX_COUNTER
    )


def is_finite_nonnegative(value: Any) -> bool:
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(float(value))
        and 0 <= value <= MAX_METRIC
    )


def normalize_sql(value: str) -> str:
    return " ".join(value.split())


def extract_go_raw_constants(source: str) -> dict[str, str]:
    return {
        match.group("name"): normalize_sql(match.group("value"))
        for match in GO_RAW_CONSTANT_PATTERN.finditer(source)
    }


def run_git(root: Path, *arguments: str) -> subprocess.CompletedProcess[str]:
    try:
        return subprocess.run(
            ["git", *arguments],
            cwd=root,
            check=False,
            capture_output=True,
            text=True,
            timeout=30,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        raise HarnessError("git source verification failed") from error


def verify_source(contract: dict[str, Any], source_root: Path, binary: Path) -> dict[str, Any]:
    """Verify hbx-web3 source and reproducible Linux binary."""

    issues = Issues()
    source_root = source_root.resolve()
    head = run_git(source_root, "rev-parse", "HEAD")
    if head.returncode != 0:
        issues.add("source.git", "$.source", "cannot read source commit")
        actual_commit = None
    else:
        actual_commit = head.stdout.strip()
        if actual_commit != nested(contract, "source", "commit"):
            issues.add("source.commit", "$.source.commit", "source commit mismatch")

    status = run_git(source_root, "status", "--porcelain", "--untracked-files=no")
    if status.returncode != 0:
        issues.add("source.git", "$.source", "cannot read tracked source status")
    elif status.stdout.strip():
        issues.add("source.dirty", "$.source", "tracked source modifications are forbidden")

    actual_hashes: dict[str, str] = {}
    required_files = nested(contract, "source", "required_files")
    if not isinstance(required_files, dict):
        issues.add("source.files", "$.source.required_files", "required files must be an object")
    else:
        for relative, expected_hash in sorted(required_files.items()):
            if not isinstance(relative, str) or not isinstance(expected_hash, str):
                issues.add("source.file", "$.source.required_files", "invalid file contract")
                continue
            resolved = safe_contract_child(
                source_root,
                relative,
                issues,
                f"$.source.required_files.{relative}",
            )
            if resolved is None:
                continue
            actual_hash = sha256_file(resolved)
            actual_hashes[relative] = actual_hash
            if actual_hash != expected_hash:
                issues.add(
                    "source.file_hash",
                    f"$.source.required_files.{relative}",
                    "source file hash mismatch",
                )

    validate_parameter_pools(contract, source_root, issues)
    validate_query_templates(contract, source_root, issues)

    actual_binary_hash = None
    if binary.is_symlink() or not binary.is_file():
        issues.add("binary.file", "$.binary", "binary must be a regular non-symlink file")
    else:
        actual_binary_hash = sha256_file(binary)
        if actual_binary_hash != nested(contract, "binary", "sha256"):
            issues.add("binary.hash", "$.binary.sha256", "binary hash mismatch")

    return {
        "schema_version": "1.0",
        "kind": "web3-source-verification",
        "passed": not issues.values,
        "contract_sha256": sha256_json(contract),
        "source_commit": actual_commit,
        "source_file_sha256": actual_hashes,
        "binary_sha256": actual_binary_hash,
        "issues": issues.as_list(),
    }


def validate_parameter_pools(
    contract: dict[str, Any], source_root: Path, issues: Issues
) -> None:
    pools = nested(contract, "source", "parameter_pools")
    if not isinstance(pools, dict):
        issues.add("source.parameters", "$.source.parameter_pools", "pools must be an object")
        return
    for name in ("token", "wallet"):
        pool = pools.get(name)
        if not isinstance(pool, dict):
            issues.add("source.parameters", f"$.source.parameter_pools.{name}", "missing pool")
            continue
        relative = pool.get("path")
        if not isinstance(relative, str):
            issues.add("source.parameters", f"$.source.parameter_pools.{name}.path", "missing path")
            continue
        resolved = safe_contract_child(
            source_root,
            relative,
            issues,
            f"$.source.parameter_pools.{name}.path",
        )
        if resolved is None:
            continue
        try:
            values = [line.strip() for line in resolved.read_text().splitlines() if line.strip()]
        except (OSError, UnicodeError):
            issues.add("source.parameters", f"$.source.parameter_pools.{name}", "cannot read pool")
            continue
        if len(values) != pool.get("count"):
            issues.add("source.parameter_count", f"$.source.parameter_pools.{name}", "count mismatch")
        if pool.get("unique") is True and len(values) != len(set(values)):
            issues.add("source.parameter_unique", f"$.source.parameter_pools.{name}", "values are not unique")
        if any(ADDRESS_PATTERN.fullmatch(value) is None for value in values):
            issues.add("source.parameter_format", f"$.source.parameter_pools.{name}", "invalid address format")


def validate_query_templates(
    contract: dict[str, Any], source_root: Path, issues: Issues
) -> None:
    query_source = nested(contract, "source", "query_source")
    if not isinstance(query_source, str):
        issues.add("source.queries", "$.source.query_source", "query source is required")
        return
    resolved = safe_contract_child(source_root, query_source, issues, "$.source.query_source")
    if resolved is None:
        return
    try:
        constants = extract_go_raw_constants(resolved.read_text())
    except (OSError, UnicodeError):
        issues.add("source.queries", "$.source.query_source", "cannot read query source")
        return
    templates = nested(contract, "source", "query_templates")
    if not isinstance(templates, dict) or set(templates) != set(REQUIRED_QUERIES):
        issues.add("source.queries", "$.source.query_templates", "query set mismatch")
        return
    for name in REQUIRED_QUERIES:
        template = templates.get(name)
        if not isinstance(template, dict):
            issues.add("source.query", f"$.source.query_templates.{name}", "template missing")
            continue
        constant_name = template.get("constant")
        expected_sql = template.get("sql")
        if not isinstance(constant_name, str) or not isinstance(expected_sql, str):
            issues.add("source.query", f"$.source.query_templates.{name}", "invalid template")
            continue
        if constants.get(constant_name) != normalize_sql(expected_sql):
            issues.add("source.query_sql", f"$.source.query_templates.{name}", "SQL template mismatch")
        normalized = normalize_sql(expected_sql)
        if not normalized.startswith("SELECT %s FROM %s ") or not normalized.endswith(" LIMIT ?"):
            issues.add("source.query_shape", f"$.source.query_templates.{name}", "query must preserve SELECT * and LIMIT parameterization")


def sanitize_dataset_listing(
    contract: dict[str, Any], listing: Any
) -> tuple[dict[str, Any] | None, list[Issue]]:
    """Convert one complete AWS list-objects-v2 result to a safe manifest."""

    issues = Issues()
    if not isinstance(listing, dict):
        issues.add("dataset.type", "$", "listing root must be an object")
        return None, issues.values
    validate_no_secret_fields(listing, issues)
    if listing.get("IsTruncated") is not False:
        issues.add("dataset.truncated", "$.IsTruncated", "listing must include every object")
    contents = listing.get("Contents")
    if not isinstance(contents, list):
        issues.add("dataset.contents", "$.Contents", "AWS Contents array is required")
        return None, issues.values
    dataset = contract["dataset"]
    if len(contents) > dataset["maximum_objects"]:
        issues.add("dataset.limit", "$.Contents", "object count exceeds the bound")
        return None, issues.values

    prefix = dataset["prefix"]
    seen: set[str] = set()
    objects: list[dict[str, Any]] = []
    total_bytes = 0
    for index, item in enumerate(contents):
        path = f"$.Contents[{index}]"
        if not isinstance(item, dict):
            issues.add("dataset.object", path, "object must be an object")
            continue
        key = item.get("Key")
        size = item.get("Size")
        integrity = item.get("ChecksumSHA256") or item.get("ETag")
        if not isinstance(key, str) or not key.startswith(prefix) or key == prefix:
            issues.add("dataset.key", f"{path}.Key", "key must be below the exact prefix")
            continue
        suffix = key[len(prefix) :]
        if (
            "\\" in suffix
            or any(ord(character) < 32 for character in suffix)
            or any(part in {"", ".", ".."} for part in suffix.split("/"))
        ):
            issues.add(
                "dataset.key",
                f"{path}.Key",
                "key contains an unsafe prefix-relative path",
            )
            continue
        if len(key.encode()) > dataset["maximum_key_bytes"]:
            issues.add("dataset.key", f"{path}.Key", "key exceeds the byte limit")
            continue
        if key in seen:
            issues.add("dataset.duplicate", f"{path}.Key", "duplicate object key")
            continue
        seen.add(key)
        if not is_positive_int(size):
            issues.add("dataset.size", f"{path}.Size", "size must be a positive integer")
            continue
        if not isinstance(integrity, str) or not integrity:
            issues.add("dataset.integrity", path, "ETag or SHA-256 is required")
            continue
        integrity = integrity.strip('"')
        if len(integrity.encode()) > dataset["maximum_integrity_bytes"]:
            issues.add("dataset.integrity", path, "integrity identity exceeds the limit")
            continue
        total_bytes += size
        if total_bytes > MAX_COUNTER:
            issues.add("dataset.bytes", "$.Contents", "total bytes overflow")
            break
        objects.append({"integrity": integrity, "key": key, "size": size})

    objects.sort(key=lambda item: item["key"])
    if len(objects) != dataset["expected_objects"]:
        issues.add("dataset.object_count", "$.Contents", "object count mismatch")
    if total_bytes != dataset["expected_bytes"]:
        issues.add("dataset.total_bytes", "$.Contents", "total bytes mismatch")
    if issues.values:
        return None, issues.values
    manifest = {
        "schema_version": "1.0",
        "kind": "web3-sanitized-dataset-manifest",
        "contract_sha256": sha256_json(contract),
        "bucket": dataset["bucket"],
        "prefix": prefix,
        "object_count": len(objects),
        "total_bytes": total_bytes,
        "objects": objects,
    }
    manifest["manifest_sha256"] = sha256_json(manifest)
    return manifest, issues.values


def validate_run_evidence(
    contract: dict[str, Any], value: Any, role: str, query: str
) -> list[Issue]:
    """Validate one baseline or candidate measured run."""

    issues = Issues()
    root = f"$.{role}.{query}"
    if not isinstance(value, dict):
        issues.add("run.type", root, "run evidence must be an object")
        return issues.values
    validate_no_secret_fields(value, issues)
    require_equal(issues, schema_major(value.get("schema_version")), 1, f"{root}.schema_version", "run.version")
    require_equal(issues, value.get("kind"), "web3-run-evidence", f"{root}.kind", "run.kind")
    require_equal(issues, value.get("role"), role, f"{root}.role", "run.role")
    require_equal(issues, value.get("query"), query, f"{root}.query", "run.query")
    require_equal(issues, value.get("contract_sha256"), sha256_json(contract), f"{root}.contract_sha256", "run.contract")
    if not valid_sha256(value.get("dataset_manifest_sha256")):
        issues.add("run.dataset", f"{root}.dataset_manifest_sha256", "dataset hash is required")
    if not valid_sha256(value.get("parameter_stream_sha256")):
        issues.add(
            "run.parameters",
            f"{root}.parameter_stream_sha256",
            "parameter stream hash is required",
        )
    if not valid_sha256(value.get("raw_evidence_sha256")):
        issues.add(
            "run.raw",
            f"{root}.raw_evidence_sha256",
            "protected raw evidence hash is required",
        )
    require_equal(
        issues,
        value.get("schema_contract_sha256"),
        nested(contract, "schema", "contract_sha256"),
        f"{root}.schema_contract_sha256",
        "run.schema",
    )
    validate_run_profile(contract, value.get("profile"), query, issues, f"{root}.profile")
    validate_client_result(
        contract,
        value.get("client_result"),
        value.get("parameter_stream_sha256"),
        query,
        issues,
        f"{root}.client_result",
    )
    validate_locality(contract, value.get("locality"), role, issues, f"{root}.locality")
    validate_health(contract, value.get("health_before"), role, issues, f"{root}.health_before")
    validate_health(contract, value.get("health_after"), role, issues, f"{root}.health_after")
    validate_process_evidence(contract, value.get("process_evidence"), role, issues, f"{root}.process_evidence")
    return issues.values


def validate_run_profile(
    contract: dict[str, Any], value: Any, query: str, issues: Issues, path: str
) -> None:
    if not isinstance(value, dict):
        issues.add("run.profile", path, "profile must be an object")
        return
    for key in (
        "driver",
        "client_entry",
        "database",
        "projection",
        "platform_id",
        "limit",
        "concurrency",
        "seed",
        "warmup_per_worker",
        "duration_seconds",
        "query_timeout_seconds",
    ):
        require_equal(issues, value.get(key), contract["profile"][key], f"{path}.{key}", "run.profile")
    require_equal(issues, value.get("query"), query, f"{path}.query", "run.profile")
    require_equal(issues, value.get("table"), contract["schema"]["table"], f"{path}.table", "run.profile")


def validate_client_result(
    contract: dict[str, Any],
    value: Any,
    parameter_stream_sha256: Any,
    query: str,
    issues: Issues,
    path: str,
) -> None:
    if not isinstance(value, dict):
        issues.add("run.client", path, "client result must be an object")
        return
    require_equal(issues, value.get("query"), query, f"{path}.query", "run.client")
    require_equal(issues, value.get("table"), contract["schema"]["table"], f"{path}.table", "run.client")
    require_equal(issues, value.get("driver"), contract["profile"]["driver"], f"{path}.driver", "run.client")
    require_equal(
        issues,
        value.get("projection"),
        contract["profile"]["projection"],
        f"{path}.projection",
        "run.client",
    )
    require_equal(issues, value.get("fixed_parameter"), False, f"{path}.fixed_parameter", "run.client")
    require_equal(
        issues,
        value.get("statement_mode"),
        contract["profile"]["statement_mode"],
        f"{path}.statement_mode",
        "run.client",
    )
    require_equal(
        issues,
        value.get("parameter_pool_count"),
        contract["profile"]["parameter_pool_count"],
        f"{path}.parameter_pool_count",
        "run.client",
    )
    require_equal(
        issues,
        value.get("parameter_cycle_length"),
        contract["profile"]["parameter_cycle_length"],
        f"{path}.parameter_cycle_length",
        "run.client",
    )
    require_equal(
        issues,
        value.get("parameter_stream_sha256"),
        parameter_stream_sha256,
        f"{path}.parameter_stream_sha256",
        "run.client",
    )
    require_equal(issues, value.get("concurrency"), contract["profile"]["concurrency"], f"{path}.concurrency", "run.client")
    require_equal(issues, value.get("warmup_per_worker"), contract["profile"]["warmup_per_worker"], f"{path}.warmup_per_worker", "run.client")
    duration = value.get("duration_seconds")
    if not is_finite_nonnegative(duration) or duration < contract["profile"]["duration_seconds"]:
        issues.add("run.duration", f"{path}.duration_seconds", "measurement duration is too short")
    successful_requests = value.get("successful_requests")
    if not is_positive_int(successful_requests):
        issues.add("run.requests", f"{path}.successful_requests", "successful requests must be positive")
    require_equal(issues, value.get("errors"), 0, f"{path}.errors", "run.errors")
    if not is_nonnegative_int(value.get("rows_read")):
        issues.add("run.rows", f"{path}.rows_read", "rows read must be nonnegative")
    qps = value.get("qps")
    if not is_finite_nonnegative(qps) or qps <= 0:
        issues.add("run.qps", f"{path}.qps", "QPS must be finite and positive")
    if (
        is_finite_nonnegative(duration)
        and duration > 0
        and is_positive_int(successful_requests)
        and is_finite_nonnegative(qps)
        and qps > 0
        and not math.isclose(
            qps,
            successful_requests / duration,
            rel_tol=QPS_RELATIVE_TOLERANCE,
        )
    ):
        issues.add(
            "run.qps_consistency",
            path,
            "QPS does not match successful requests and measured duration",
        )
    latency = value.get("latency_ms")
    if not isinstance(latency, dict):
        issues.add("run.latency", f"{path}.latency_ms", "latency summary is required")
    else:
        for name in REQUIRED_LATENCIES:
            if not is_finite_nonnegative(latency.get(name)):
                issues.add("run.latency", f"{path}.latency_ms.{name}", "latency must be finite and nonnegative")
        ordered_names = ("min", "p50", "p90", "p95", "p99", "max")
        ordered_values = [latency.get(name) for name in ordered_names]
        if all(is_finite_nonnegative(item) for item in ordered_values):
            if ordered_values != sorted(ordered_values):
                issues.add(
                    "run.latency_order",
                    f"{path}.latency_ms",
                    "latency percentiles must be monotonic",
                )
            mean = latency.get("mean")
            if is_finite_nonnegative(mean) and not (
                ordered_values[0] <= mean <= ordered_values[-1]
            ):
                issues.add(
                    "run.latency_order",
                    f"{path}.latency_ms.mean",
                    "mean latency must be between min and max",
                )


def validate_locality(
    contract: dict[str, Any], value: Any, role: str, issues: Issues, path: str
) -> None:
    if not isinstance(value, dict):
        issues.add("run.locality", path, "locality counters are required")
        return
    for name in contract["locality"]["required_counters"]:
        if not is_nonnegative_int(value.get(name)):
            issues.add("run.locality", f"{path}.{name}", "counter must be a nonnegative integer")
    if role == "candidate":
        require_equal(
            issues,
            value.get("remote_row_lookup_rpcs"),
            contract["locality"]["candidate_maximum_remote_row_lookup_rpcs"],
            f"{path}.remote_row_lookup_rpcs",
            "run.remote_lookup",
        )
        require_equal(
            issues,
            value.get("remote_execution_fallbacks"),
            contract["locality"]["candidate_maximum_remote_execution_fallbacks"],
            f"{path}.remote_execution_fallbacks",
            "run.remote_fallback",
        )
    hits = value.get("local_cache_hits")
    misses = value.get("local_cache_misses")
    lookups = value.get("table_rows_looked_up")
    if all(is_nonnegative_int(item) for item in (hits, misses, lookups)):
        if hits + misses != lookups:
            issues.add("run.cache", path, "cache hit/miss counters must equal row lookups")
    index_entries = value.get("index_entries_scanned")
    rows_returned = value.get("rows_returned")
    if all(
        is_nonnegative_int(item)
        for item in (index_entries, lookups, rows_returned)
    ) and not rows_returned <= lookups <= index_entries:
        issues.add(
            "run.locality_consistency",
            path,
            "rows returned, row lookups, and index entries are inconsistent",
        )
    execution_rpcs = value.get("execution_rpcs")
    remote_row_lookup_rpcs = value.get("remote_row_lookup_rpcs")
    if all(
        is_nonnegative_int(item)
        for item in (execution_rpcs, remote_row_lookup_rpcs)
    ) and remote_row_lookup_rpcs > execution_rpcs:
        issues.add(
            "run.locality_consistency",
            path,
            "remote row-lookup RPCs exceed execution RPCs",
        )


def validate_health(
    contract: dict[str, Any], value: Any, role: str, issues: Issues, path: str
) -> None:
    if not isinstance(value, dict):
        issues.add("run.health", path, "health snapshot is required")
        return
    require_equal(issues, value.get("all_stores_up"), True, f"{path}.all_stores_up", "run.health")
    for name in ("missing_peers", "down_peers", "pending_peers", "unresolved_operators"):
        require_equal(issues, value.get(name), 0, f"{path}.{name}", "run.health")
    expected_stores = contract["topologies"][role]["tikv_count"] + contract["topologies"][role]["cse_count"]
    require_equal(issues, value.get("store_count"), expected_stores, f"{path}.store_count", "run.health")


def validate_process_evidence(
    contract: dict[str, Any], value: Any, role: str, issues: Issues, path: str
) -> None:
    if not isinstance(value, dict):
        issues.add("run.process", path, "process evidence is required")
        return
    expected_sql = contract["topologies"][role]["tidb_count"] + contract["topologies"][role]["cse_count"]
    require_equal(issues, value.get("sql_process_count"), expected_sql, f"{path}.sql_process_count", "run.process")
    require_equal(issues, value.get("cpu_profile_count"), expected_sql, f"{path}.cpu_profile_count", "run.profile")
    if not is_positive_int(value.get("rss_sample_count")):
        issues.add("run.rss", f"{path}.rss_sample_count", "RSS samples are required")
    require_equal(issues, value.get("reconnects"), 0, f"{path}.reconnects", "run.reconnect")
    hashes = value.get("cpu_profile_sha256")
    if not isinstance(hashes, list) or len(hashes) != expected_sql or any(not valid_sha256(item) for item in hashes):
        issues.add("run.profile", f"{path}.cpu_profile_sha256", "one profile hash per SQL process is required")


def validate_correctness(
    contract: dict[str, Any], value: Any, query: str
) -> list[Issue]:
    issues = Issues()
    path = f"$.correctness.{query}"
    if not isinstance(value, dict):
        issues.add("correctness.type", path, "correctness evidence must be an object")
        return issues.values
    validate_no_secret_fields(value, issues)
    require_equal(issues, schema_major(value.get("schema_version")), 1, f"{path}.schema_version", "correctness.version")
    require_equal(issues, value.get("kind"), "web3-cross-topology-correctness", f"{path}.kind", "correctness.kind")
    require_equal(issues, value.get("contract_sha256"), sha256_json(contract), f"{path}.contract_sha256", "correctness.contract")
    require_equal(issues, value.get("query"), query, f"{path}.query", "correctness.query")
    require_equal(issues, value.get("seed"), contract["profile"]["seed"], f"{path}.seed", "correctness.seed")
    for key in EXPECTED_CORRECTNESS_PROFILE:
        require_equal(
            issues,
            value.get(key),
            contract["correctness"][key],
            f"{path}.{key}",
            "correctness.profile",
        )
    if not valid_sha256(value.get("dataset_manifest_sha256")):
        issues.add("correctness.dataset", f"{path}.dataset_manifest_sha256", "dataset hash is required")
    iterations = value.get("iterations")
    if not is_positive_int(iterations):
        issues.add("correctness.iterations", f"{path}.iterations", "iterations must be positive")
    elif value.get("matches") != iterations:
        issues.add(
            "correctness.matches",
            f"{path}.matches",
            "every correctness iteration must match",
        )
    require_equal(issues, value.get("mismatches"), 0, f"{path}.mismatches", "correctness.mismatch")
    require_equal(issues, value.get("errors"), 0, f"{path}.errors", "correctness.errors")
    if not valid_sha256(value.get("parameter_stream_sha256")):
        issues.add(
            "correctness.parameters",
            f"{path}.parameter_stream_sha256",
            "parameter stream hash is required",
        )
    baseline_digest = value.get("baseline_ordered_rows_sha256")
    candidate_digest = value.get("candidate_ordered_rows_sha256")
    if not valid_sha256(baseline_digest) or not valid_sha256(candidate_digest):
        issues.add(
            "correctness.digest",
            path,
            "both ordered-row hashes are required",
        )
    elif baseline_digest != candidate_digest:
        issues.add(
            "correctness.digest",
            path,
            "baseline and candidate ordered-row hashes differ",
        )
    require_equal(issues, value.get("full_ordered_rows"), True, f"{path}.full_ordered_rows", "correctness.rows")
    for name in ("values_equal", "types_equal", "nulls_equal", "collation_equal", "errors_equal"):
        require_equal(issues, value.get(name), True, f"{path}.{name}", "correctness.equivalence")
    if not valid_sha256(value.get("raw_evidence_sha256")):
        issues.add("correctness.raw", f"{path}.raw_evidence_sha256", "protected raw evidence hash is required")
    return issues.values


def valid_sha256(value: Any) -> bool:
    return isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value) is not None


def qualify(
    contract: dict[str, Any],
    runs: dict[tuple[str, str], Any],
    correctness: dict[str, Any],
) -> dict[str, Any]:
    """Recompute the full U0 matched qualification summary."""

    issues = Issues()
    contract_issues = validate_contract(contract)
    issues.extend(contract_issues)
    for role in ("baseline", "candidate"):
        for query in REQUIRED_QUERIES:
            issues.extend(validate_run_evidence(contract, runs.get((role, query)), role, query))
    for query in REQUIRED_QUERIES:
        issues.extend(validate_correctness(contract, correctness.get(query), query))

    all_dataset_hashes = [
        nested(runs.get((role, query)), "dataset_manifest_sha256")
        for role in ("baseline", "candidate")
        for query in REQUIRED_QUERIES
    ] + [
        nested(correctness.get(query), "dataset_manifest_sha256")
        for query in REQUIRED_QUERIES
    ]
    if (
        not all(valid_sha256(value) for value in all_dataset_hashes)
        or len(set(all_dataset_hashes)) != 1
    ):
        issues.add(
            "match.dataset",
            "$.dataset_manifest_sha256",
            "all qualification evidence must use one dataset manifest",
        )

    comparisons: dict[str, Any] = {}
    for query in REQUIRED_QUERIES:
        baseline = runs.get(("baseline", query))
        candidate = runs.get(("candidate", query))
        correct = correctness.get(query)
        if not all(isinstance(value, dict) for value in (baseline, candidate, correct)):
            continue
        dataset_hashes = {
            baseline.get("dataset_manifest_sha256"),
            candidate.get("dataset_manifest_sha256"),
            correct.get("dataset_manifest_sha256"),
        }
        if len(dataset_hashes) != 1 or not all(valid_sha256(value) for value in dataset_hashes):
            issues.add("match.dataset", f"$.comparisons.{query}", "dataset hashes do not match")
        parameter_hashes = {
            baseline.get("parameter_stream_sha256"),
            candidate.get("parameter_stream_sha256"),
            correct.get("parameter_stream_sha256"),
        }
        if len(parameter_hashes) != 1 or not all(
            valid_sha256(value) for value in parameter_hashes
        ):
            issues.add(
                "match.parameters",
                f"$.comparisons.{query}",
                "parameter stream hashes do not match",
            )
        baseline_qps = nested(baseline, "client_result", "qps")
        candidate_qps = nested(candidate, "client_result", "qps")
        baseline_p99 = nested(baseline, "client_result", "latency_ms", "p99")
        candidate_p99 = nested(candidate, "client_result", "latency_ms", "p99")
        if not all(is_finite_nonnegative(value) and value > 0 for value in (baseline_qps, candidate_qps, baseline_p99)):
            continue
        if not is_finite_nonnegative(candidate_p99):
            continue
        qps_multiple = candidate_qps / baseline_qps
        p99_ratio = candidate_p99 / baseline_p99
        primary = query in AUTHORITATIVE_QUERIES
        if primary and qps_multiple < contract["thresholds"]["minimum_qps_multiple"]:
            issues.add("gate.qps", f"$.comparisons.{query}.qps_multiple", "QPS multiple is below 10x")
        if primary and p99_ratio > contract["thresholds"]["maximum_candidate_to_baseline_p99_ratio"]:
            issues.add("gate.p99", f"$.comparisons.{query}.p99_ratio", "candidate P99 regressed")
        comparisons[query] = {
            "authoritative": primary,
            "baseline_qps": baseline_qps,
            "candidate_qps": candidate_qps,
            "qps_multiple": round(qps_multiple, 6),
            "baseline_p99_ms": baseline_p99,
            "candidate_p99_ms": candidate_p99,
            "candidate_to_baseline_p99_ratio": round(p99_ratio, 6),
        }

    return {
        "schema_version": "1.0",
        "kind": "table-group-m1-web3-qualification-summary",
        "passed": not issues.values,
        "contract_id": contract.get("contract_id"),
        "contract_sha256": sha256_json(contract),
        "comparisons": comparisons,
        "issues": issues.as_list(),
    }


def load_contract(path: Path) -> dict[str, Any]:
    value = load_json_bounded(path, CONTRACT_MAX_BYTES)
    if not isinstance(value, dict):
        raise HarnessError("contract root must be an object")
    return value


def load_run(path: Path, maximum_bytes: int) -> Any:
    return load_json_bounded(path, maximum_bytes)


def print_json(value: Any) -> None:
    sys.stdout.buffer.write(canonical_json_bytes(value))


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--contract", type=Path, default=DEFAULT_CONTRACT)
    commands = parser.add_subparsers(dest="command", required=True)

    commands.add_parser("verify-contract")

    source = commands.add_parser("verify-source")
    source.add_argument("--source-root", type=Path, required=True)
    source.add_argument("--binary", type=Path, required=True)
    source.add_argument("--output", type=Path)

    dataset = commands.add_parser("dataset-manifest")
    dataset.add_argument("--input", type=Path, required=True)
    dataset.add_argument("--output", type=Path, required=True)

    qualify_parser = commands.add_parser("qualify")
    for role in ("baseline", "candidate"):
        for query in REQUIRED_QUERIES:
            qualify_parser.add_argument(f"--{role}-{query}", type=Path, required=True)
    for query in REQUIRED_QUERIES:
        qualify_parser.add_argument(f"--correctness-{query}", type=Path, required=True)
    qualify_parser.add_argument("--output", type=Path, required=True)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    arguments = parser.parse_args(argv)
    try:
        contract = load_contract(arguments.contract)
        contract_issues = validate_contract(contract, arguments.contract.resolve().parent)
        if arguments.command == "verify-contract":
            result = {
                "schema_version": "1.0",
                "kind": "web3-contract-verification",
                "passed": not contract_issues,
                "contract_sha256": sha256_json(contract),
                "issues": [issue.as_dict() for issue in contract_issues],
            }
            print_json(result)
            return 0 if result["passed"] else 1
        if contract_issues:
            result = {
                "schema_version": "1.0",
                "kind": "web3-contract-verification",
                "passed": False,
                "contract_sha256": sha256_json(contract),
                "issues": [issue.as_dict() for issue in contract_issues],
            }
            print_json(result)
            return 1
        if arguments.command == "verify-source":
            result = verify_source(contract, arguments.source_root, arguments.binary)
            if arguments.output is not None:
                atomic_write_json(arguments.output, result)
            print_json(result)
            return 0 if result["passed"] else 1
        if arguments.command == "dataset-manifest":
            listing = load_json_bounded(arguments.input, contract["dataset"]["maximum_manifest_bytes"])
            result, issues = sanitize_dataset_listing(contract, listing)
            if result is None:
                print_json(
                    {
                        "schema_version": "1.0",
                        "kind": "web3-dataset-manifest-verification",
                        "passed": False,
                        "issues": [issue.as_dict() for issue in issues],
                    }
                )
                return 1
            atomic_write_json(arguments.output, result)
            print_json(result)
            return 0
        if arguments.command == "qualify":
            maximum = contract["evidence_limits"]["maximum_summary_bytes"]
            runs = {
                (role, query): load_run(getattr(arguments, f"{role}_{query}"), maximum)
                for role in ("baseline", "candidate")
                for query in REQUIRED_QUERIES
            }
            correctness = {
                query: load_run(getattr(arguments, f"correctness_{query}"), maximum)
                for query in REQUIRED_QUERIES
            }
            result = qualify(contract, runs, correctness)
            atomic_write_json(arguments.output, result)
            print_json(result)
            return 0 if result["passed"] else 1
        raise HarnessError("unsupported command")
    except HarnessError as error:
        print_json(
            {
                "schema_version": "1.0",
                "kind": "web3-harness-error",
                "passed": False,
                "error": str(error),
            }
        )
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
