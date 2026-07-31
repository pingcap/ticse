#!/usr/bin/env python3
# Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

"""Reproducible Table Group Milestone-1 benchmark harness.

The public commands run on the control host and use SSH/rsync for the fixed
execution host. Underscore-prefixed commands are implementation details run on
the execution host after this file has been synchronized there.
"""

from __future__ import annotations

import argparse
import base64
import contextlib
import dataclasses
import datetime as dt
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import shlex
import signal
import socket
import subprocess
import sys
import tempfile
import time
from typing import Any, Iterable, Sequence
import urllib.error
import urllib.request


SCHEMA_MAJOR = 1
MAX_TPCC_THREADS = 16
GATE_U7_LOCAL_RUN_TIMEOUT_SECONDS = 3 * 3600
GATE_U7_REMOTE_RUN_TIMEOUT_SECONDS = GATE_U7_LOCAL_RUN_TIMEOUT_SECONDS - 15 * 60
GATE_U7_REMOTE_RUN_KILL_AFTER_SECONDS = 5 * 60
GATE_U6_TPCC_MAX_CONNECTIONS = 2 * MAX_TPCC_THREADS + 1
GATE_U6_TPCC_RUNTIME_WORKERS = 8
GATE_U6_TIMESTAMP_LEASE_COUNT = 262_142
GATE_U6_TIMESTAMP_LEASE_WINDOWS = 32
GIB = 1024**3
GATE_U6_SQL_RETAINED_MEMORY_BUDGET_BYTES = 768 * 1024**2
GATE_U6_CSE_BLOCK_CACHE_BYTES = 6 * GIB
GATE_U6_CSE_MEMORY_USAGE_LIMIT_BYTES = 10 * GIB
GATE_U6_PROCESS_RSS_INCREMENT_LIMIT_BYTES = 12 * GIB
KVPROTO_GIT_SOURCE = "https://github.com/dbsid/kvproto.git"
TPCC_TRANSACTION_NAMES = (
    "delivery",
    "new-order",
    "order-status",
    "payment",
    "stock-level",
)
TPCC_TRANSACTION_METRIC_LABELS = {
    "delivery": "delivery",
    "new-order": "new_order",
    "order-status": "order_status",
    "payment": "payment",
    "stock-level": "stock_level",
}
TPCC_ALL_CHECK_PLANS = tuple(range(1, 13))
TPCC_DEFAULT_CHECK_PLANS = tuple(plan for plan in TPCC_ALL_CHECK_PLANS if plan != 11)
TPCC_RUN_FAILURE_OUTCOMES = (
    "deadlock",
    "disconnect",
    "duplicate",
    "failed_transaction",
    "invalid",
    "locality",
    "lock_wait_timeout",
    "resource_limit",
    "rollback",
    "shutdown",
    "undetermined",
)
GATE_F1_STAGES = {
    "apply",
    "get",
    "persist",
    "proposal",
    "scan",
    "scheduler_queue",
    "total_commit",
}
SECRET_PATTERN = re.compile(
    r"(?:secret|token|password|passwd|credential|private[_-]?key|access[_-]?key)",
    re.IGNORECASE,
)
TPMC_PATTERNS = (
    re.compile(r"tpmC\s*[:=]\s*([0-9]+(?:\.[0-9]+)?)", re.IGNORECASE),
    re.compile(r"tpmC\s+([0-9]+(?:\.[0-9]+)?)", re.IGNORECASE),
)
TPCC_CHECK_PROGRESS_PATTERN = re.compile(
    r"\bbegin to check warehouse\s+([0-9]+)\s+at condition\s+3\.3\.2\.([0-9]+)\b",
    re.IGNORECASE,
)


class HarnessError(RuntimeError):
    """A deterministic operator-facing harness error."""


class GateU7TerminationError(HarnessError):
    """A termination request that must pass through Gate U7 cleanup."""


@dataclasses.dataclass(frozen=True)
class CommandResult:
    """Serializable result for one external command."""

    argv: list[str]
    started_at: str
    ended_at: str
    elapsed_seconds: float
    exit_code: int
    stdout: str
    stderr: str
    timed_out: bool = False

    def metadata(self) -> dict[str, Any]:
        return {
            "argv": redact_command(self.argv),
            "elapsed_seconds": round(self.elapsed_seconds, 6),
            "ended_at": self.ended_at,
            "exit_code": self.exit_code,
            "started_at": self.started_at,
            "timed_out": self.timed_out,
        }


def utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="microseconds")


def canonical_json_bytes(value: Any) -> bytes:
    return (json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n").encode()


def sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def sha256_json(value: Any) -> str:
    return sha256_bytes(canonical_json_bytes(value))


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def atomic_write_bytes(path: Path, value: bytes, mode: int = 0o644) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "wb") as destination:
            destination.write(value)
            destination.flush()
            os.fsync(destination.fileno())
        os.chmod(temporary, mode)
        os.replace(temporary, path)
    finally:
        with contextlib.suppress(FileNotFoundError):
            temporary.unlink()


def atomic_write_json(path: Path, value: Any) -> None:
    atomic_write_bytes(path, canonical_json_bytes(value))


def read_json(path: Path) -> Any:
    try:
        return json.loads(path.read_text())
    except (OSError, json.JSONDecodeError) as error:
        raise HarnessError(f"cannot read JSON {path}: {error}") from error


def schema_major(value: Any) -> int | None:
    if not isinstance(value, str):
        return None
    with contextlib.suppress(ValueError):
        return int(value.split(".", 1)[0])
    return None


def validate_config(config: dict[str, Any]) -> list[str]:
    issues: list[str] = []
    if schema_major(config.get("schema_version")) != SCHEMA_MAJOR:
        issues.append("config.schema_version: unsupported major version")

    run = config.get("run", {})
    threads = run.get("threads")
    allowed = run.get("allowed_supplemental_threads")
    if threads != MAX_TPCC_THREADS:
        issues.append("run.threads: primary profile must use exactly 16 threads")
    if not isinstance(threads, int) or threads < 1 or threads > MAX_TPCC_THREADS:
        issues.append("run.threads: must be between 1 and 16")
    if allowed != [4, 8, 16]:
        issues.append("run.allowed_supplemental_threads: must equal [4, 8, 16]")
    elif any(not isinstance(item, int) or item > MAX_TPCC_THREADS for item in allowed):
        issues.append("run.allowed_supplemental_threads: value exceeds 16")
    if run.get("warm_up_seconds") != 600:
        issues.append("run.warm_up_seconds: must equal 600")
    if run.get("measurement_seconds") != 1800:
        issues.append("run.measurement_seconds: must equal 1800")
    interval = run.get("sample_interval_seconds")
    if not isinstance(interval, int) or interval < 1:
        issues.append("run.sample_interval_seconds: must be an integer >= 1")

    dataset = config.get("dataset", {})
    if dataset.get("workload") != "tpcc" or dataset.get("warehouses") != 100:
        issues.append("dataset: primary profile must be TPCC with 100 warehouses")

    topology = config.get("topology", {})
    expected_counts = {
        "pd_count": 1,
        "tidb_count": 1,
        "tiflash_count": 0,
        "tikv_count": 1,
        "replicas": 1,
    }
    for key, expected in expected_counts.items():
        if topology.get(key) != expected:
            issues.append(f"topology.{key}: must equal {expected}")
    if topology.get("with_monitoring") is not False:
        issues.append("topology.with_monitoring: must be false")
    durability = topology.get("durability", {})
    if durability.get("raft_sync_log") is not True or durability.get("wal_enabled") is not True:
        issues.append("topology.durability: WAL and Raft sync-log must remain enabled")
    if topology.get("tikv_block_cache_bytes") != 24 * GIB:
        issues.append("topology.tikv_block_cache_bytes: must equal 24 GiB")
    if topology.get("tikv_memory_usage_limit_bytes") != 40 * GIB:
        issues.append("topology.tikv_memory_usage_limit_bytes: must equal 40 GiB")
    if topology.get("playground_component") != "playground:v1.16.5":
        issues.append("topology.playground_component: must equal playground:v1.16.5")

    tools = config.get("tools", {})
    tiup_components = tools.get("tiup", {}).get("components")
    expected_components = [
        "bench:v1.12.0",
        "ctl:nightly",
        "pd:nightly",
        "playground:v1.16.5",
        "tidb:nightly",
        "tikv:nightly",
    ]
    if tiup_components != expected_components:
        issues.append("tools.tiup.components: exact pinned component list required")
    benchmark = tools.get("benchmark", {})
    if benchmark.get("component") != "bench:v1.12.0":
        issues.append("tools.benchmark.component: must equal bench:v1.12.0")
    go_tpc = benchmark.get("go_tpc", {})
    if go_tpc.get("version") != "1.0.12":
        issues.append("tools.benchmark.go_tpc.version: must equal 1.0.12")
    full_sha = re.compile(r"^[0-9a-f]{40}$")
    if not full_sha.fullmatch(str(go_tpc.get("source_sha", ""))):
        issues.append("tools.benchmark.go_tpc.source_sha: full SHA required")
    sha256 = re.compile(r"^[0-9a-f]{64}$")
    for field in ("archive_sha256", "binary_sha256"):
        if not sha256.fullmatch(str(go_tpc.get(field, ""))):
            issues.append(f"tools.benchmark.go_tpc.{field}: SHA-256 required")

    remote_root = config.get("paths", {}).get("remote_root")
    if not isinstance(remote_root, str):
        issues.append("paths.remote_root: missing")
    else:
        root = PurePosixPath(remote_root)
        if not root.is_absolute() or str(root) != "/mnt/nvme/table-group-m1":
            issues.append("paths.remote_root: must equal /mnt/nvme/table-group-m1")

    repositories = config.get("repositories")
    if not isinstance(repositories, list) or {item.get("name") for item in repositories} != {
        "cse",
        "pd",
        "kvproto",
    }:
        issues.append("repositories: exactly cse, pd, and kvproto are required")
    else:
        for repository in repositories:
            if not full_sha.fullmatch(str(repository.get("base_sha", ""))):
                issues.append(f"repositories.{repository.get('name')}.base_sha: full SHA required")

    reserved = set(topology.get("reserved_ports", []))
    ports = set(topology.get("ports", {}).values())
    if reserved & ports:
        issues.append("topology.ports: preferred and reserved ports overlap")
    if len(ports) != len(topology.get("ports", {})):
        issues.append("topology.ports: ports must be unique")
    return issues


def load_config(path: Path) -> dict[str, Any]:
    value = read_json(path)
    if not isinstance(value, dict):
        raise HarnessError("configuration root must be a JSON object")
    issues = validate_config(value)
    if issues:
        raise HarnessError("invalid configuration:\n- " + "\n- ".join(issues))
    return value


def validate_gate_f1_config(config: dict[str, Any]) -> list[str]:
    issues = validate_config(config)
    gate = config.get("gate_f1", {})
    formal = gate.get("formal", {})
    smoke = gate.get("smoke", {})
    thresholds = gate.get("thresholds", {})
    if formal.get("clients") != MAX_TPCC_THREADS:
        issues.append("gate_f1.formal.clients: must equal 16")
    if formal.get("warehouses") != 100:
        issues.append("gate_f1.formal.warehouses: must equal 100")
    if formal.get("warm_up_seconds") != 600:
        issues.append("gate_f1.formal.warm_up_seconds: must equal 600")
    if formal.get("measurement_seconds") != 1800:
        issues.append("gate_f1.formal.measurement_seconds: must equal 1800")
    if smoke.get("clients") != MAX_TPCC_THREADS:
        issues.append("gate_f1.smoke.clients: must equal 16")
    if smoke.get("warehouses") != 100:
        issues.append("gate_f1.smoke.warehouses: must equal 100")
    for field in ("warm_up_seconds", "measurement_seconds"):
        value = smoke.get(field)
        if not isinstance(value, int) or value < 1:
            issues.append(f"gate_f1.smoke.{field}: must be a positive integer")
    if thresholds.get("transactions_per_minute") != 74847.3:
        issues.append("gate_f1.thresholds.transactions_per_minute: must equal 74847.3")
    if thresholds.get("total_commit_p99_ms") != 37.7:
        issues.append("gate_f1.thresholds.total_commit_p99_ms: must equal 37.7")
    if set(gate.get("required_stage_p99_ms", [])) != GATE_F1_STAGES:
        issues.append("gate_f1.required_stage_p99_ms: exact Gate F1 stage set required")
    load_cap = gate.get("load_cap_per_minute")
    if not isinstance(load_cap, (int, float)) or load_cap <= thresholds.get(
        "transactions_per_minute", float("inf")
    ):
        issues.append("gate_f1.load_cap_per_minute: must exceed the throughput threshold")
    raw_limit = gate.get("raw_sample_limit")
    if not isinstance(raw_limit, int) or raw_limit < 1 or raw_limit > 65_536:
        issues.append("gate_f1.raw_sample_limit: must be between 1 and 65536")
    interval = gate.get("sample_interval_seconds")
    if not isinstance(interval, int) or interval < 1:
        issues.append("gate_f1.sample_interval_seconds: must be an integer >= 1")
    evidence_root = gate.get("evidence_root")
    try:
        if not isinstance(evidence_root, str):
            raise HarnessError("missing")
        safe_remote_path(config.get("paths", {}).get("remote_root", ""), evidence_root)
    except HarnessError:
        issues.append("gate_f1.evidence_root: must stay below paths.remote_root")
    source_roots = gate.get("source_roots")
    if not isinstance(source_roots, list) or not source_roots:
        issues.append("gate_f1.source_roots: at least one source root is required")
    else:
        for source_root in source_roots:
            if not isinstance(source_root, str):
                issues.append("gate_f1.source_roots: every value must be a relative path")
                continue
            try:
                safe_relative_path(source_root)
            except HarnessError:
                issues.append(f"gate_f1.source_roots: unsafe path {source_root!r}")
    if gate.get("test_filter") != "local_txn::gate_f1::local_transaction_gate_f1_ceiling":
        issues.append("gate_f1.test_filter: unexpected ignored-test selector")
    return issues


def load_gate_f1_config(path: Path) -> dict[str, Any]:
    value = read_json(path)
    if not isinstance(value, dict):
        raise HarnessError("Gate F1 configuration root must be a JSON object")
    issues = validate_gate_f1_config(value)
    if issues:
        raise HarnessError("invalid Gate F1 configuration:\n- " + "\n- ".join(issues))
    return value


def validate_gate_u6_config(config: dict[str, Any]) -> list[str]:
    issues: list[str] = []
    if schema_major(config.get("schema_version")) != SCHEMA_MAJOR:
        issues.append("config.schema_version: unsupported major version")

    gate = config.get("gate_u6", {})
    profile = gate.get("profile", {})
    if profile != {"threads": MAX_TPCC_THREADS, "warehouses": 100}:
        issues.append("gate_u6.profile: must equal 100 warehouses and exactly 16 threads")
    if gate.get("prepare_deadline_seconds") != 900:
        issues.append("gate_u6.prepare_deadline_seconds: must equal 900")
    if gate.get("check_deadline_seconds") != 120:
        issues.append("gate_u6.check_deadline_seconds: must equal 120")
    if (
        gate.get("sql_retained_memory_budget_bytes")
        != GATE_U6_SQL_RETAINED_MEMORY_BUDGET_BYTES
    ):
        issues.append("gate_u6.sql_retained_memory_budget_bytes: must equal 768 MiB")
    if gate.get("cse_resource_limits") != {
        "block_cache_bytes": GATE_U6_CSE_BLOCK_CACHE_BYTES,
        "memory_usage_limit_bytes": GATE_U6_CSE_MEMORY_USAGE_LIMIT_BYTES,
    }:
        issues.append(
            "gate_u6.cse_resource_limits: must equal a 6 GiB strict block cache "
            "and 10 GiB memory-usage limit"
        )
    if (
        gate.get("process_rss_increment_limit_bytes")
        != GATE_U6_PROCESS_RSS_INCREMENT_LIMIT_BYTES
    ):
        issues.append("gate_u6.process_rss_increment_limit_bytes: must equal 12 GiB")
    if gate.get("stress") != {"batch_rows": 1024, "threads": MAX_TPCC_THREADS}:
        issues.append("gate_u6.stress: must equal 1024 rows and exactly 16 threads")
    if gate.get("topology") != {
        "cse_count": 1,
        "pd_count": 1,
        "replicas": 1,
        "tidb_count": 0,
        "tiproxy_count": 0,
    }:
        issues.append("gate_u6.topology: one PD/CSE and zero TiDB/TiProxy are required")

    expected = gate.get("expected", {})
    expected_rows = {
        "customer": 3_000_000,
        "district": 1_000,
        "history": 3_000_000,
        "item": 100_000,
        "new_order": 900_000,
        "order_line": {"maximum": 45_000_000, "minimum": 15_000_000},
        "orders": 3_000_000,
        "stock": 10_000_000,
        "warehouse": 100,
    }
    expected_counts = {
        "catalog_records": 12,
        "databases": 1,
        "row_keys": {"maximum": 65_001_100, "minimum": 35_001_100},
        "rows_by_table": expected_rows,
        "secondary_index_keys": 12_000_000,
        "secondary_indexes": 4,
        "tables": 9,
        "total_keys": {"maximum": 77_001_112, "minimum": 47_001_112},
    }
    if expected != expected_counts:
        issues.append("gate_u6.expected: exact fixed counts and bounded order-line counts are required")

    runtime = gate.get("runtime", {})
    expected_runtime = {
        "cpu_quota_percent": 1200,
        "cse_binary": "/mnt/nvme/table-group-m1/src/cloud-storage-engine/target/release/tikv-server",
        "cse_grpc_address": "127.0.0.1:22160",
        "cse_status_address": "127.0.0.1:22180",
        "cse_ctl_binary": "/mnt/nvme/table-group-m1/src/cloud-storage-engine/target/release/cse-ctl",
        "go_tpc_binary": "/mnt/nvme/table-group-m1/tools/tiup/home/components/bench/v1.12.0/go-tpc",
        "inspection_deadline_seconds": 900,
        "keyspace_id": 1001,
        "keyspace_name": "table-group-m1-u6",
        "pd_binary": "/mnt/nvme/table-group-m1/src/pd/bin/pd-server",
        "pd_client_url": "http://127.0.0.1:12379",
        "pd_peer_url": "http://127.0.0.1:12380",
        "restart_deadline_seconds": 60,
        "root": "/mnt/nvme/table-group-m1/runtime/gate-u6",
        "scan_page_keys": 4096,
        "sql_address": "127.0.0.1:24000",
        "startup_deadline_seconds": 60,
        "tiup_binary": "/mnt/nvme/table-group-m1/tools/tiup/bin/tiup",
        "tiup_home": "/mnt/nvme/table-group-m1/tools/tiup/home",
    }
    if runtime != expected_runtime:
        issues.append("gate_u6.runtime: exact isolated Gate U6 runtime settings are required")
    else:
        runtime_root = PurePosixPath(runtime["root"])
        evidence_root_path = PurePosixPath(gate.get("evidence_root", ""))
        if runtime_root == evidence_root_path or evidence_root_path in runtime_root.parents:
            issues.append("gate_u6.runtime.root: runtime data must stay outside evidence bundles")

    full_sha = re.compile(r"^[0-9a-f]{40}$")
    source_pins = gate.get("source_pins", {})
    if set(source_pins) != {"cse", "kvproto", "pd"} or any(
        not full_sha.fullmatch(str(value)) for value in source_pins.values()
    ):
        issues.append("gate_u6.source_pins: exact full CSE, kvproto, and PD SHAs are required")
    source_roots = gate.get("source_roots")
    if not isinstance(source_roots, list) or not source_roots:
        issues.append("gate_u6.source_roots: at least one source root is required")
    else:
        for source_root in source_roots:
            if not isinstance(source_root, str):
                issues.append("gate_u6.source_roots: every value must be a relative path")
                continue
            try:
                safe_relative_path(source_root)
            except HarnessError:
                issues.append(f"gate_u6.source_roots: unsafe path {source_root!r}")

    evidence_root = gate.get("evidence_root")
    try:
        if not isinstance(evidence_root, str):
            raise HarnessError("missing")
        safe_remote_path(config.get("paths", {}).get("remote_root", ""), evidence_root)
    except HarnessError:
        issues.append("gate_u6.evidence_root: must stay below paths.remote_root")
    if config.get("paths", {}).get("remote_root") != "/mnt/nvme/table-group-m1":
        issues.append("paths.remote_root: must equal /mnt/nvme/table-group-m1")
    repositories = config.get("paths", {}).get("repositories", {})
    if set(repositories) != {"cse", "kvproto", "pd"}:
        issues.append("paths.repositories: exactly cse, kvproto, and pd are required")

    tools = config.get("tools", {})
    benchmark = tools.get("benchmark", {})
    go_tpc = benchmark.get("go_tpc", {})
    if tools.get("rust_toolchain") != "nightly-2026-01-30":
        issues.append("tools.rust_toolchain: must equal nightly-2026-01-30")
    if tools.get("tiup_version") != "1.16.5":
        issues.append("tools.tiup_version: must equal 1.16.5")
    if benchmark.get("component") != "bench:v1.12.0":
        issues.append("tools.benchmark.component: must equal bench:v1.12.0")
    if go_tpc.get("version") != "1.0.12" or not full_sha.fullmatch(
        str(go_tpc.get("source_sha", ""))
    ):
        issues.append("tools.benchmark.go_tpc: pinned v1.0.12 source is required")
    if not re.fullmatch(r"[0-9a-f]{64}", str(go_tpc.get("binary_sha256", ""))):
        issues.append("tools.benchmark.go_tpc.binary_sha256: SHA-256 required")
    resource_policy = config.get("resource_policy", {})
    if resource_policy.get("memory_max_bytes") != 48 * GIB:
        issues.append("resource_policy.memory_max_bytes: must equal 48 GiB")
    if resource_policy.get("systemd_slice") != "table-group-m1.slice":
        issues.append("resource_policy.systemd_slice: unexpected slice")
    return issues


def load_gate_u6_config(path: Path) -> dict[str, Any]:
    value = read_json(path)
    if not isinstance(value, dict):
        raise HarnessError("Gate U6 configuration root must be a JSON object")
    issues = validate_gate_u6_config(value)
    if issues:
        raise HarnessError("invalid Gate U6 configuration:\n- " + "\n- ".join(issues))
    return value


def gate_u7_gate_u6_compat_config(config: dict[str, Any]) -> dict[str, Any]:
    """Maps Gate U7 onto the retained Gate U6 topology and inspection helpers."""
    compatible = json.loads(json.dumps(config))
    compatible["gate_u6"] = compatible.pop("gate_u7")
    return compatible


def validate_gate_u7_config(config: dict[str, Any]) -> list[str]:
    issues: list[str] = []
    gate = config.get("gate_u7")
    if not isinstance(gate, dict):
        return ["gate_u7: configuration object is required"]

    runtime = gate.get("runtime", {})
    expected_runtime = {
        "cpu_quota_percent": 1200,
        "cse_binary": "/mnt/nvme/table-group-m1/src/cloud-storage-engine/target/release/tikv-server",
        "cse_grpc_address": "127.0.0.1:22160",
        "cse_status_address": "127.0.0.1:22180",
        "cse_ctl_binary": "/mnt/nvme/table-group-m1/src/cloud-storage-engine/target/release/cse-ctl",
        "go_tpc_binary": "/mnt/nvme/table-group-m1/tools/tiup/home/components/bench/v1.12.0/go-tpc",
        "inspection_deadline_seconds": 900,
        "keyspace_id": 1002,
        "keyspace_name": "table-group-m1-u7",
        "pd_binary": "/mnt/nvme/table-group-m1/src/pd/bin/pd-server",
        "pd_client_url": "http://127.0.0.1:12379",
        "pd_peer_url": "http://127.0.0.1:12380",
        "restart_deadline_seconds": 60,
        "root": "/mnt/nvme/table-group-m1/runtime/gate-u7",
        "scan_page_keys": 4096,
        "sql_address": "127.0.0.1:24000",
        "startup_deadline_seconds": 60,
        "tiup_binary": "/mnt/nvme/table-group-m1/tools/tiup/bin/tiup",
        "tiup_home": "/mnt/nvme/table-group-m1/tools/tiup/home",
    }
    if runtime != expected_runtime:
        issues.append("gate_u7.runtime: exact isolated Gate U7 runtime settings are required")
    if gate.get("evidence_root") != "/mnt/nvme/table-group-m1/evidence/gate-u7":
        issues.append("gate_u7.evidence_root: exact append-only Gate U7 root is required")

    expected_benchmark = {
        "baseline_p99_ms": {
            "delivery": 100.7,
            "new-order": 37.7,
            "order-status": 25.2,
            "payment": 28.3,
            "stock-level": 32.5,
        },
        "minimum_tpmc": 74847.3,
        "minimum_successes_per_transaction": 100,
        "transaction_mix": {
            "delivery": 4,
            "new-order": 45,
            "order-status": 4,
            "payment": 43,
            "stock-level": 4,
        },
    }
    if gate.get("benchmark") != expected_benchmark:
        issues.append("gate_u7.benchmark: exact five-type sample, P99, and mix gates are required")
    expected_cse_environment = {"TG_M1_PROTOTYPE_LOCAL_LOCK_OWNERSHIP": "1"}
    if gate.get("cse_environment") != expected_cse_environment:
        issues.append("gate_u7.cse_environment: exact prototype ownership mode is required")
    expected_timestamp_lease = {
        "timestamp_lease_count": GATE_U6_TIMESTAMP_LEASE_COUNT,
        "timestamp_lease_windows": 64,
    }
    if gate.get("timestamp_lease") != expected_timestamp_lease:
        issues.append("gate_u7.timestamp_lease: exact formal timestamp budget is required")
    if gate.get("profiles") != {
        "formal": {"gate_eligible": True, "measured_seconds": 300, "warmup_seconds": 60},
        "mechanics": {"gate_eligible": False, "measured_seconds": 5, "warmup_seconds": 5},
    }:
        issues.append("gate_u7.profiles: exact formal and non-eligible mechanics profiles are required")
    if gate.get("run_deadline_grace_seconds") != 30:
        issues.append("gate_u7.run_deadline_grace_seconds: must equal 30")

    compatible = gate_u7_gate_u6_compat_config(config)
    compatible_gate = compatible["gate_u6"]
    compatible_gate["evidence_root"] = "/mnt/nvme/table-group-m1/evidence/gate-u6"
    compatible_gate["runtime"] = {
        **expected_runtime,
        "keyspace_id": 1001,
        "keyspace_name": "table-group-m1-u6",
        "root": "/mnt/nvme/table-group-m1/runtime/gate-u6",
    }
    compatible_gate.pop("benchmark", None)
    compatible_gate.pop("cse_environment", None)
    compatible_gate.pop("profiles", None)
    compatible_gate.pop("run_deadline_grace_seconds", None)
    compatible_gate.pop("timestamp_lease", None)
    issues.extend(
        issue.replace("gate_u6", "gate_u7") for issue in validate_gate_u6_config(compatible)
    )
    return issues


def load_gate_u7_config(path: Path) -> dict[str, Any]:
    value = read_json(path)
    if not isinstance(value, dict):
        raise HarnessError("Gate U7 configuration root must be a JSON object")
    issues = validate_gate_u7_config(value)
    if issues:
        raise HarnessError("invalid Gate U7 configuration:\n- " + "\n- ".join(issues))
    return value


def safe_remote_path(root: str, candidate: str) -> PurePosixPath:
    root_path = PurePosixPath(root)
    candidate_path = PurePosixPath(candidate)
    if not candidate_path.is_absolute():
        candidate_path = root_path / candidate_path
    normalized = PurePosixPath(os.path.normpath(str(candidate_path)))
    if normalized != root_path and root_path not in normalized.parents:
        raise HarnessError(f"remote path escapes experiment root: {candidate}")
    return normalized


def redact_command(argv: Sequence[str]) -> list[str]:
    redacted: list[str] = []
    mask_next = False
    for item in argv:
        if mask_next:
            redacted.append("<redacted>")
            mask_next = False
            continue
        name, separator, _ = item.partition("=")
        if SECRET_PATTERN.search(name):
            redacted.append(f"{name}=<redacted>" if separator else item)
            mask_next = not separator
        else:
            redacted.append(item)
    return redacted


def redact_value(value: Any, key: str = "") -> Any:
    if SECRET_PATTERN.search(key):
        return "<redacted>"
    if isinstance(value, dict):
        return {item_key: redact_value(item_value, str(item_key)) for item_key, item_value in value.items()}
    if isinstance(value, list):
        return [redact_value(item) for item in value]
    return value


def run_command(
    argv: Sequence[str],
    *,
    timeout: int | None = None,
    input_text: str | None = None,
    cwd: Path | None = None,
) -> CommandResult:
    started_at = utc_now()
    monotonic_start = time.monotonic()
    try:
        completed = subprocess.run(
            list(argv),
            cwd=cwd,
            input=input_text,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=timeout,
            check=False,
        )
        exit_code = completed.returncode
        stdout = completed.stdout
        stderr = completed.stderr
        timed_out = False
    except subprocess.TimeoutExpired as error:
        exit_code = 124
        stdout = error.stdout or ""
        stderr = error.stderr or ""
        timed_out = True
    elapsed = time.monotonic() - monotonic_start
    return CommandResult(
        argv=list(argv),
        started_at=started_at,
        ended_at=utc_now(),
        elapsed_seconds=elapsed,
        exit_code=exit_code,
        stdout=stdout,
        stderr=stderr,
        timed_out=timed_out,
    )


def require_success(result: CommandResult, description: str) -> CommandResult:
    if result.exit_code != 0:
        detail = result.stderr.strip() or result.stdout.strip() or "no command output"
        raise HarnessError(f"{description} failed with exit {result.exit_code}: {detail}")
    return result


def ssh_argv(config: dict[str, Any], remote_argv: Sequence[str]) -> list[str]:
    alias = config["host"]["ssh_alias"]
    return ["ssh", "-o", "BatchMode=yes", alias, shlex.join(remote_argv)]


def remote_command(
    config: dict[str, Any],
    remote_argv: Sequence[str],
    *,
    timeout: int | None = None,
    input_text: str | None = None,
) -> CommandResult:
    return run_command(ssh_argv(config, remote_argv), timeout=timeout, input_text=input_text)


def verify_remote_host(config: dict[str, Any]) -> None:
    result = require_success(remote_command(config, ["uname", "-n"], timeout=15), "SSH host verification")
    actual = result.stdout.strip()
    expected = config["host"]["expected_hostname"]
    if actual != expected:
        raise HarnessError(f"SSH alias resolved to {actual!r}, expected {expected!r}")


def remote_write(config: dict[str, Any], path: PurePosixPath, value: bytes, mode: int = 0o644) -> None:
    root = config["paths"]["remote_root"]
    safe_remote_path(root, str(path))
    script = (
        "import base64,os,pathlib,sys,tempfile;"
        "p=pathlib.Path(sys.argv[1]);p.parent.mkdir(parents=True,exist_ok=True);"
        "fd,n=tempfile.mkstemp(prefix='.'+p.name+'.',dir=p.parent);"
        "f=os.fdopen(fd,'wb');f.write(base64.b64decode(sys.stdin.buffer.read()));"
        "f.flush();os.fsync(f.fileno());f.close();os.chmod(n,int(sys.argv[2],8));os.replace(n,p)"
    )
    encoded = base64.b64encode(value).decode()
    result = remote_command(config, ["python3", "-c", script, str(path), format(mode, "o")], input_text=encoded)
    require_success(result, f"write remote file {path}")


def remote_write_json(config: dict[str, Any], path: PurePosixPath, value: Any) -> None:
    remote_write(config, path, canonical_json_bytes(value))


def remote_read_json(config: dict[str, Any], path: PurePosixPath) -> Any:
    safe_remote_path(config["paths"]["remote_root"], str(path))
    result = require_success(remote_command(config, ["cat", str(path)]), f"read remote JSON {path}")
    try:
        return json.loads(result.stdout)
    except json.JSONDecodeError as error:
        raise HarnessError(f"remote JSON {path} is invalid: {error}") from error


def git_value(repository: Path, arguments: Sequence[str]) -> str:
    result = require_success(run_command(["git", *arguments], cwd=repository), f"git {' '.join(arguments)}")
    return result.stdout.strip()


def generated_tree_hash(repository: Path, relative_root: str) -> str:
    root = repository / relative_root
    records = []
    if root.is_dir():
        for path in sorted(item for item in root.rglob("*") if item.is_file()):
            records.append({"path": path.relative_to(repository).as_posix(), "sha256": sha256_file(path)})
    return sha256_json(records)


def collect_source_pins(config: dict[str, Any], *, allow_generated: bool = False) -> dict[str, Any]:
    path_config = config["paths"]["repositories"]
    records: list[dict[str, Any]] = []
    for expected in config["repositories"]:
        name = expected["name"]
        repository = Path(path_config[name]["local"])
        if not repository.is_dir():
            raise HarnessError(f"repository does not exist: {repository}")
        status_result = require_success(
            run_command(["git", "status", "--porcelain=v1", "--untracked-files=all"], cwd=repository),
            "git status",
        )
        status = status_result.stdout.rstrip("\n")
        dirty_paths = [line[3:] for line in status.splitlines() if len(line) > 3]
        allowed_prefix = "scripts/table-group-m1/" if name == "cse" and allow_generated else None
        unexpected = [
            path
            for path in dirty_paths
            if allowed_prefix is None or not path.startswith(allowed_prefix)
        ]
        if unexpected:
            raise HarnessError(f"repository {name} has unexpected dirty paths:\n" + "\n".join(unexpected))
        actual = {
            "base_ref": expected["base_ref"],
            "base_sha": expected["base_sha"],
            "branch": git_value(repository, ["rev-parse", "--abbrev-ref", "HEAD"]),
            "dirty_paths": dirty_paths,
            "generated_code_hash": generated_tree_hash(repository, allowed_prefix.rstrip("/"))
            if allowed_prefix
            else None,
            "head_sha": git_value(repository, ["rev-parse", "HEAD"]),
            "name": name,
            "remote_url": git_value(repository, ["remote", "get-url", "origin"]),
            "tracked_tree_sha": git_value(repository, ["rev-parse", "HEAD^{tree}"]),
        }
        for key in ("branch", "head_sha", "remote_url"):
            expected_value = expected["base_sha"] if key == "head_sha" else expected[key]
            if actual[key] != expected_value:
                raise HarnessError(
                    f"repository {name} {key} is {actual[key]!r}, expected {expected_value!r}"
                )
        records.append(actual)
    return {
        "created_at": utc_now(),
        "repositories": sorted(records, key=lambda item: item["name"]),
        "schema_version": "1.0",
    }


def command_pin(args: argparse.Namespace, config: dict[str, Any]) -> None:
    manifest = collect_source_pins(config, allow_generated=True)
    if args.output:
        atomic_write_json(Path(args.output), manifest)
    print(json.dumps(manifest, indent=2, sort_keys=True))


BOOTSTRAP_SCRIPT = r"""
set -euo pipefail
root="$1"
tiup_version="$2"
tiup_url="$3"
tiup_sha="$4"
rust_toolchain="$5"
component_specs="$6"
benchmark_component="$7"
go_tpc_version="$8"
go_tpc_url="$9"
go_tpc_archive_sha="${10}"
go_tpc_binary_sha="${11}"
tiup_archive="${root}/cache/tiup-${tiup_version}.tar.gz"
tiup_extract="${root}/cache/tiup-${tiup_version}"
tiup_bin="${root}/tools/tiup/bin/tiup"
rustup_init="${root}/cache/rustup-init"
go_tpc_archive="${root}/cache/go-tpc-${go_tpc_version}-linux-amd64.tar.gz"
go_tpc_extract="${root}/cache/go-tpc-${go_tpc_version}-linux-amd64"

install -d -m 0755 "${root}/cache" "${root}/control" "${root}/experiments" \
  "${root}/src" "${root}/tools/tiup/bin" "${root}/tools/tiup/home/bin" \
  "${root}/tools/cargo" "${root}/tools/rustup"

if [[ ! -x "${tiup_bin}" ]]; then
  curl --fail --location --proto '=https' --tlsv1.2 "${tiup_url}" --output "${tiup_archive}.part"
  actual_sha="$(sha256sum "${tiup_archive}.part" | awk '{print $1}')"
  [[ "${actual_sha}" == "${tiup_sha}" ]]
  mv "${tiup_archive}.part" "${tiup_archive}"
  rm -rf "${tiup_extract}"
  install -d -m 0755 "${tiup_extract}"
  tar -xzf "${tiup_archive}" -C "${tiup_extract}"
  found="$(find "${tiup_extract}" -type f -name tiup -perm -u+x -print -quit)"
  [[ -n "${found}" ]]
  install -m 0755 "${found}" "${tiup_bin}"
fi
[[ "$(sha256sum "${tiup_bin}" | awk '{print $1}')" == "${tiup_sha}" ]] || \
  [[ "$(sha256sum "${tiup_archive}" | awk '{print $1}')" == "${tiup_sha}" ]]

if [[ ! -x "${root}/tools/cargo/bin/rustup" ]]; then
  curl --fail --location --proto '=https' --tlsv1.2 \
    https://static.rust-lang.org/rustup/dist/x86_64-unknown-linux-gnu/rustup-init \
    --output "${rustup_init}.part"
  chmod 0755 "${rustup_init}.part"
  mv "${rustup_init}.part" "${rustup_init}"
  RUSTUP_HOME="${root}/tools/rustup" CARGO_HOME="${root}/tools/cargo" \
    "${rustup_init}" -y --no-modify-path --profile minimal --default-toolchain "${rust_toolchain}"
fi
RUSTUP_HOME="${root}/tools/rustup" CARGO_HOME="${root}/tools/cargo" \
  "${root}/tools/cargo/bin/rustup" toolchain install "${rust_toolchain}" \
  --profile minimal --component clippy --component rustfmt --component rust-src

export TIUP_HOME="${root}/tools/tiup/home"
if [[ ! -f "${TIUP_HOME}/bin/root.json" ]]; then
  "${tiup_bin}" mirror set https://tiup-mirrors.pingcap.com --silent
fi
mapfile -t components <<<"${component_specs}"
"${tiup_bin}" install "${components[@]}"

if [[ ! -f "${go_tpc_archive}" ]] || \
   [[ "$(sha256sum "${go_tpc_archive}" | awk '{print $1}')" != "${go_tpc_archive_sha}" ]]; then
  curl --fail --location --proto '=https' --tlsv1.2 "${go_tpc_url}" --output "${go_tpc_archive}.part"
  [[ "$(sha256sum "${go_tpc_archive}.part" | awk '{print $1}')" == "${go_tpc_archive_sha}" ]]
  mv "${go_tpc_archive}.part" "${go_tpc_archive}"
fi
rm -rf "${go_tpc_extract}"
install -d -m 0755 "${go_tpc_extract}"
tar -xzf "${go_tpc_archive}" -C "${go_tpc_extract}"
[[ "$(sha256sum "${go_tpc_extract}/go-tpc" | awk '{print $1}')" == "${go_tpc_binary_sha}" ]]
bench_binary="$("${tiup_bin}" --binary "${benchmark_component}")"
install -m 0755 "${go_tpc_extract}/go-tpc" "$(dirname "${bench_binary}")/go-tpc"
[[ "$(sha256sum "$(dirname "${bench_binary}")/go-tpc" | awk '{print $1}')" == "${go_tpc_binary_sha}" ]]
"${tiup_bin}" --version
"""


def command_bootstrap(_args: argparse.Namespace, config: dict[str, Any]) -> None:
    verify_remote_host(config)
    root = config["paths"]["remote_root"]
    tool_config = config["tools"]
    tiup = tool_config["tiup"]
    benchmark = tool_config["benchmark"]
    go_tpc = benchmark["go_tpc"]
    result = remote_command(
        config,
        [
            "bash",
            "-s",
            "--",
            root,
            tiup["version"],
            tiup["archive_url"],
            tiup["archive_sha256"],
            tool_config["rust_toolchain"],
            "\n".join(tiup["components"]),
            benchmark["component"],
            go_tpc["version"],
            go_tpc["archive_url"],
            go_tpc["archive_sha256"],
            go_tpc["binary_sha256"],
        ],
        timeout=1800,
        input_text=BOOTSTRAP_SCRIPT,
    )
    require_success(result, "remote tool bootstrap")

    tiup_binary = f"{root}/tools/tiup/bin/tiup"
    tiup_home = f"{root}/tools/tiup/home"
    components: list[dict[str, Any]] = []
    for component in tiup["components"]:
        which = require_success(
            remote_command(config, ["env", f"TIUP_HOME={tiup_home}", tiup_binary, "--binary", component]),
            f"resolve TiUP component {component}",
        ).stdout.strip()
        checksum = require_success(remote_command(config, ["sha256sum", which]), "hash component").stdout.split()[0]
        version_flag = "-V" if component.startswith("tidb:") else "--version"
        version_result = remote_command(config, [which, version_flag], timeout=30)
        components.append(
            {
                "binary_path": which,
                "name": component,
                "sha256": checksum,
                "version_output": (version_result.stdout or version_result.stderr).strip(),
            }
        )

    benchmark_component = next(
        component for component in components if component["name"] == benchmark["component"]
    )
    go_tpc_binary = str(PurePosixPath(benchmark_component["binary_path"]).parent / "go-tpc")
    actual_go_tpc_sha = require_success(
        remote_command(config, ["sha256sum", go_tpc_binary]), "hash go-tpc"
    ).stdout.split()[0]
    if actual_go_tpc_sha != go_tpc["binary_sha256"]:
        raise HarnessError("installed go-tpc checksum does not match the pinned benchmark payload")
    go_tpc_version_result = require_success(
        remote_command(config, [go_tpc_binary, "version"]), "read go-tpc version"
    )
    go_tpc_version = (go_tpc_version_result.stdout or go_tpc_version_result.stderr).strip()

    rustup = f"{root}/tools/cargo/bin/rustup"
    rust_version = require_success(
        remote_command(
            config,
            [
                "env",
                f"RUSTUP_HOME={root}/tools/rustup",
                f"CARGO_HOME={root}/tools/cargo",
                rustup,
                "run",
                tool_config["rust_toolchain"],
                "rustc",
                "--version",
                "--verbose",
            ],
        ),
        "resolve Rust toolchain",
    ).stdout.strip()
    manifest = {
        "components": components,
        "benchmark": {
            "component": benchmark["component"],
            "go_tpc_archive_sha256": go_tpc["archive_sha256"],
            "go_tpc_binary_path": go_tpc_binary,
            "go_tpc_binary_sha256": actual_go_tpc_sha,
            "go_tpc_source_sha": go_tpc["source_sha"],
            "go_tpc_version_output": go_tpc_version,
        },
        "created_at": utc_now(),
        "rust_toolchain": tool_config["rust_toolchain"],
        "rust_version_output": rust_version,
        "rustup_init_sha256": require_success(
            remote_command(config, ["sha256sum", f"{root}/cache/rustup-init"]), "hash rustup-init"
        ).stdout.split()[0],
        "schema_version": "1.0",
        "tiup_archive_sha256": tiup["archive_sha256"],
        "tiup_version": tiup["version"],
    }
    remote_write_json(config, PurePosixPath(root) / "control/tool-pins.json", manifest)
    print(json.dumps(manifest, indent=2, sort_keys=True))


def command_sync(_args: argparse.Namespace, config: dict[str, Any]) -> None:
    verify_remote_host(config)
    manifest = collect_source_pins(config, allow_generated=True)
    root = config["paths"]["remote_root"]
    alias = config["host"]["ssh_alias"]
    for name, paths in sorted(config["paths"]["repositories"].items()):
        destination = safe_remote_path(root, paths["remote"])
        mkdir = require_success(
            remote_command(config, ["install", "-d", "-m", "0755", str(destination)]),
            f"create remote source directory for {name}",
        )
        del mkdir
        rsync = run_command(
            [
                "rsync",
                "--archive",
                "--checksum",
                "--human-readable",
                "--delete-delay",
                "--exclude=.git/",
                "--exclude=target/",
                "--exclude=.env",
                "--exclude=aidlc-docs/",
                f"{Path(paths['local'])}/",
                f"{alias}:{destination}/",
            ],
            timeout=1800,
        )
        require_success(rsync, f"sync {name}")
        verify = run_command(
            [
                "rsync",
                "--archive",
                "--checksum",
                "--dry-run",
                "--itemize-changes",
                "--delete-delay",
                "--exclude=.git/",
                "--exclude=target/",
                "--exclude=.env",
                "--exclude=aidlc-docs/",
                f"{Path(paths['local'])}/",
                f"{alias}:{destination}/",
            ],
            timeout=1800,
        )
        require_success(verify, f"verify sync {name}")
        remaining_changes = [
            line
            for line in verify.stdout.splitlines()
            if line and not re.match(r"^\.L\.\.\.p\.\.\.\s", line)
        ]
        if remaining_changes:
            raise HarnessError(
                f"remote source verification still reports changes for {name}:\n"
                + "\n".join(remaining_changes)
            )
    remote_write_json(config, PurePosixPath(root) / "control/source-pins.json", manifest)
    print(json.dumps(manifest, indent=2, sort_keys=True))


def parse_meminfo() -> dict[str, int]:
    result: dict[str, int] = {}
    for line in Path("/proc/meminfo").read_text().splitlines():
        name, value = line.split(":", 1)
        fields = value.strip().split()
        if fields:
            result[name] = int(fields[0]) * 1024
    return result


def listening_ports() -> set[int]:
    result = run_command(["ss", "-ltnH"])
    if result.exit_code != 0:
        raise HarnessError(f"cannot inspect listening ports: {result.stderr.strip()}")
    ports: set[int] = set()
    for line in result.stdout.splitlines():
        fields = line.split()
        if len(fields) < 4:
            continue
        with contextlib.suppress(ValueError):
            ports.add(int(fields[3].rsplit(":", 1)[1]))
    return ports


def reserved_port_owners(reserved_ports: Iterable[int]) -> list[dict[str, Any]]:
    result = run_command(["ss", "-ltnpH"])
    if result.exit_code != 0:
        raise HarnessError(f"cannot inspect listening port owners: {result.stderr.strip()}")
    reserved = set(reserved_ports)
    owners: list[dict[str, Any]] = []
    for line in result.stdout.splitlines():
        fields = line.split()
        if len(fields) < 4:
            continue
        with contextlib.suppress(ValueError):
            port = int(fields[3].rsplit(":", 1)[1])
            if port in reserved:
                owner = " ".join(fields[5:]) if len(fields) > 5 else "unavailable"
                owners.append({"owner": owner, "port": port})
    return sorted(owners, key=lambda item: (item["port"], item["owner"]))


def process_inventory() -> list[dict[str, Any]]:
    result = require_success(run_command(["ps", "-eo", "pid=,ppid=,comm=,args="]), "process inventory")
    processes: list[dict[str, Any]] = []
    for line in result.stdout.splitlines():
        fields = line.strip().split(None, 3)
        if len(fields) != 4:
            continue
        processes.append(
            {
                "args": redact_process_arguments(fields[3]),
                "command": fields[2],
                "pid": int(fields[0]),
                "ppid": int(fields[1]),
            }
        )
    return processes


def redact_process_arguments(arguments: str) -> str:
    try:
        return shlex.join(redact_command(shlex.split(arguments)))
    except ValueError:
        return "<redacted-command>" if SECRET_PATTERN.search(arguments) else arguments


def stable_host_profile(config: dict[str, Any], profile: dict[str, Any]) -> dict[str, Any]:
    return {
        "cpu_model": profile["cpu_model"],
        "data_mount": profile["data_mount"],
        "hostname": profile["hostname"],
        "kernel": profile["kernel"],
        "logical_cpu_count": profile["logical_cpu_count"],
        "memory_total_bytes": profile["memory_total_bytes"],
        "numa_hardware": profile["numa_hardware"],
        "resource_policy": config["resource_policy"],
        "swap_total_bytes": profile["swap_total_bytes"],
    }


def remote_preflight(config: dict[str, Any]) -> dict[str, Any]:
    meminfo = parse_meminfo()
    mount = Path(config["host"]["data_mount"])
    disk = os.statvfs(mount)
    cpu_model = "unknown"
    for line in Path("/proc/cpuinfo").read_text().splitlines():
        if line.startswith("model name"):
            cpu_model = line.split(":", 1)[1].strip()
            break
    numa_result = run_command(["numactl", "--hardware"])
    processes = process_inventory()
    own_pids = {os.getpid(), os.getppid()}
    forbidden = [
        process
        for process in processes
        if process["pid"] not in own_pids
        and process["command"] in {"cargo", "rustc", "make"}
    ]
    occupied = listening_ports()
    preferred_ports = config["topology"]["ports"]
    port_conflicts = {
        name: port for name, port in preferred_ports.items() if int(port) in occupied
    }
    profile: dict[str, Any] = {
        "captured_at": utc_now(),
        "cpu_model": cpu_model,
        "data_mount": str(mount),
        "data_mount_free_bytes": disk.f_bavail * disk.f_frsize,
        "forbidden_build_processes": forbidden,
        "hostname": socket.gethostname(),
        "kernel": os.uname().release,
        "logical_cpu_count": os.cpu_count() or 0,
        "memory_available_bytes": meminfo.get("MemAvailable", 0),
        "memory_total_bytes": meminfo.get("MemTotal", 0),
        "numa_hardware": numa_result.stdout.strip(),
        "occupied_reserved_ports": sorted(
            set(config["topology"]["reserved_ports"]) & occupied
        ),
        "port_conflicts": port_conflicts,
        "process_inventory": processes,
        "reserved_port_owners": reserved_port_owners(config["topology"]["reserved_ports"]),
        "schema_version": "1.0",
        "swap_total_bytes": meminfo.get("SwapTotal", 0),
    }
    requirements = config["host"]
    violations: list[dict[str, str]] = []
    checks = (
        (
            profile["hostname"] == requirements["expected_hostname"],
            "wrong_host",
            f"hostname is {profile['hostname']!r}",
        ),
        (
            profile["logical_cpu_count"] >= requirements["minimum_logical_cpus"],
            "insufficient_cpu",
            f"logical CPUs: {profile['logical_cpu_count']}",
        ),
        (
            profile["memory_available_bytes"] >= requirements["minimum_available_memory_bytes"],
            "insufficient_memory",
            f"available bytes: {profile['memory_available_bytes']}",
        ),
        (
            not requirements["require_zero_swap"] or profile["swap_total_bytes"] == 0,
            "swap_enabled",
            f"swap bytes: {profile['swap_total_bytes']}",
        ),
        (
            profile["data_mount_free_bytes"] >= requirements["minimum_free_disk_bytes"],
            "insufficient_disk",
            f"free bytes: {profile['data_mount_free_bytes']}",
        ),
        (
            not port_conflicts,
            "port_conflict",
            json.dumps(port_conflicts, sort_keys=True),
        ),
        (
            not forbidden,
            "competing_build_process",
            json.dumps(forbidden, sort_keys=True),
        ),
    )
    for passed, code, detail in checks:
        if not passed:
            violations.append({"code": code, "detail": detail})
    profile["stable_profile_hash"] = sha256_json(stable_host_profile(config, profile))
    profile["valid"] = not violations
    profile["violations"] = violations
    return profile


def remote_cse_script(config: dict[str, Any]) -> PurePosixPath:
    root = config["paths"]["remote_root"]
    relative = config["paths"]["repositories"]["cse"]["remote"]
    return safe_remote_path(root, f"{relative}/scripts/table-group-m1/tg_m1.py")


def command_preflight(_args: argparse.Namespace, config: dict[str, Any]) -> None:
    verify_remote_host(config)
    profile = collect_remote_preflight(config)
    root = PurePosixPath(config["paths"]["remote_root"])
    remote_write_json(config, root / "control/host-profile.json", profile)
    print(json.dumps(profile, indent=2, sort_keys=True))
    if not profile["valid"]:
        raise HarnessError("remote preflight failed: " + ", ".join(item["code"] for item in profile["violations"]))


def collect_remote_preflight(config: dict[str, Any], *, topology_active: bool = False) -> dict[str, Any]:
    remote_config = remote_cse_script(config).parent / "config/baseline.json"
    result = remote_command(
        config,
        ["python3", str(remote_cse_script(config)), "_remote-preflight", "--config", str(remote_config)],
        timeout=60,
    )
    require_success(result, "remote preflight collection")
    profile = json.loads(result.stdout)
    if topology_active:
        profile["violations"] = [
            violation
            for violation in profile["violations"]
            if violation["code"] not in {"port_conflict", "insufficient_memory"}
        ]
        if profile.get("memory_available_bytes", 0) < 6 * GIB:
            profile["violations"].append(
                {
                    "code": "insufficient_runtime_headroom",
                    "detail": f"available bytes: {profile['memory_available_bytes']}",
                }
            )
        profile["valid"] = not profile["violations"]
    return profile


def command_remote_preflight(_args: argparse.Namespace, config: dict[str, Any]) -> None:
    print(json.dumps(remote_preflight(config), sort_keys=True))


def experiment_context(config: dict[str, Any]) -> dict[str, Any]:
    root = PurePosixPath(config["paths"]["remote_root"])
    source_pins = remote_read_json(config, root / "control/source-pins.json")
    tool_pins = remote_read_json(config, root / "control/tool-pins.json")
    host_profile = remote_read_json(config, root / "control/host-profile.json")
    if not host_profile.get("valid"):
        raise HarnessError("host profile is not valid; rerun preflight after resolving violations")
    identity_input = {
        "dataset": config["dataset"],
        "host_profile_hash": host_profile["stable_profile_hash"],
        "repositories": source_pins["repositories"],
        "resource_policy": config["resource_policy"],
        "run": config["run"],
        "schema_version": config["schema_version"],
        "tools": {key: value for key, value in tool_pins.items() if key != "created_at"},
        "topology": config["topology"],
    }
    experiment_id = sha256_json(identity_input)[:24]
    return {
        "artifact_root": str(root / "experiments" / experiment_id),
        "created_at": utc_now(),
        "experiment_id": experiment_id,
        "identity": identity_input,
        "schema_version": "1.0",
    }


def ensure_experiment(config: dict[str, Any]) -> dict[str, Any]:
    context = experiment_context(config)
    root = PurePosixPath(context["artifact_root"])
    manifest_path = root / "manifests/experiment.json"
    mkdir = remote_command(
        config,
        [
            "install",
            "-d",
            "-m",
            "0755",
            str(root / "configs"),
            str(root / "data/baseline"),
            str(root / "ledger"),
            str(root / "logs"),
            str(root / "profiles"),
            str(root / "runs"),
            str(root / "manifests"),
        ],
    )
    require_success(mkdir, "create experiment directories")
    exists = remote_command(config, ["test", "-f", str(manifest_path)])
    if exists.exit_code == 0:
        existing = remote_read_json(config, manifest_path)
        existing_comparable = {key: value for key, value in existing.items() if key != "created_at"}
        context_comparable = {key: value for key, value in context.items() if key != "created_at"}
        if canonical_json_bytes(existing_comparable) != canonical_json_bytes(context_comparable):
            raise HarnessError("existing experiment manifest does not match derived identity")
        context = existing
    elif exists.exit_code == 1:
        remote_write_json(config, manifest_path, context)
    else:
        require_success(exists, "inspect experiment manifest")
    return context


def topology_paths(context: dict[str, Any]) -> dict[str, PurePosixPath]:
    root = PurePosixPath(context["artifact_root"])
    return {
        "pd_config": root / "configs/pd.toml",
        "tidb_config": root / "configs/tidb.toml",
        "tikv_config": root / "configs/tikv.toml",
        "manifest": root / "manifests/topology.json",
        "state": root / "manifests/topology-state.json",
    }


def render_topology_configs(config: dict[str, Any], context: dict[str, Any]) -> dict[str, bytes]:
    root = PurePosixPath(context["artifact_root"])
    pd = b"[replication]\nmax-replicas = 1\n\n[log]\nlevel = \"info\"\n"
    tidb = b"[log]\nlevel = \"info\"\n\n[performance]\nmax-procs = 12\n"
    block_cache = config["topology"]["tikv_block_cache_bytes"]
    memory_limit = config["topology"]["tikv_memory_usage_limit_bytes"]
    tikv = (
        f'memory-usage-limit = "{memory_limit}B"\n\n'
        "[storage]\n"
        f'data-dir = "{root}/data/baseline/tikv"\n\n'
        "[storage.block-cache]\n"
        f'capacity = "{block_cache}B"\n'
        "strict-capacity-limit = true\n\n"
        "[raftstore]\n"
        "sync-log = true\n\n"
        "[rocksdb]\n"
        f'wal-dir = "{root}/data/baseline/tikv-rocks-wal"\n\n'
        "[raftdb]\n"
        f'wal-dir = "{root}/data/baseline/tikv-raft-wal"\n'
    ).encode()
    return {"pd_config": pd, "tidb_config": tidb, "tikv_config": tikv}


def tiup_environment(config: dict[str, Any]) -> tuple[str, str]:
    root = config["paths"]["remote_root"]
    return f"{root}/tools/tiup/bin/tiup", f"{root}/tools/tiup/home"


def systemd_unit(context: dict[str, Any]) -> str:
    return f"tg-m1-{context['experiment_id']}-baseline.service"


def wait_for_tcp(config: dict[str, Any], host: str, port: int, should_listen: bool, timeout: int) -> None:
    script = (
        "import socket,sys,time;h=sys.argv[1];p=int(sys.argv[2]);"
        "want=sys.argv[3]=='1';end=time.monotonic()+int(sys.argv[4]);"
        "ok=False\n"
        "while time.monotonic()<end:\n"
        " s=socket.socket();s.settimeout(.5)\n"
        " try:s.connect((h,p));current=True\n"
        " except OSError:current=False\n"
        " finally:s.close()\n"
        " if current==want:ok=True;break\n"
        " time.sleep(1)\n"
        "sys.exit(0 if ok else 1)"
    )
    result = remote_command(config, ["python3", "-c", script, host, str(port), "1" if should_listen else "0", str(timeout)], timeout=timeout + 10)
    state = "listen" if should_listen else "close"
    require_success(result, f"wait for {host}:{port} to {state}")


def record_topology_manifest(
    config: dict[str, Any], context: dict[str, Any], command: Sequence[str]
) -> dict[str, Any]:
    paths = topology_paths(context)
    tool_pins = context["identity"]["tools"]
    manifest = {
        "component_pins": tool_pins["components"],
        "config_files": {
            name: {"path": str(paths[name]), "sha256": sha256_bytes(content)}
            for name, content in render_topology_configs(config, context).items()
        },
        "counts": {
            "pd": config["topology"]["pd_count"],
            "tidb": config["topology"]["tidb_count"],
            "tiflash": config["topology"]["tiflash_count"],
            "tikv": config["topology"]["tikv_count"],
        },
        "created_at": utc_now(),
        "durability": config["topology"]["durability"],
        "launch_command": redact_command(command),
        "ports": config["topology"]["ports"],
        "replicas": config["topology"]["replicas"],
        "resource_policy": config["resource_policy"],
        "schema_version": "1.0",
        "systemd_unit": systemd_unit(context),
    }
    remote_write_json(config, paths["manifest"], manifest)
    return manifest


def topology_start(config: dict[str, Any]) -> None:
    verify_remote_host(config)
    profile = collect_remote_preflight(config)
    root = PurePosixPath(config["paths"]["remote_root"])
    remote_write_json(config, root / "control/host-profile.json", profile)
    if not profile["valid"]:
        raise HarnessError(
            "remote preflight failed: "
            + ", ".join(item["code"] for item in profile["violations"])
        )
    context = ensure_experiment(config)
    paths = topology_paths(context)
    for name, content in render_topology_configs(config, context).items():
        remote_write(config, paths[name], content)

    policy = config["resource_policy"]
    slice_name = policy["systemd_slice"]
    set_policy = remote_command(
        config,
        [
            "systemctl",
            "--user",
            "set-property",
            slice_name,
            f"CPUQuota={policy['cpu_quota_percent']}%",
            f"MemoryMax={policy['memory_max_bytes']}",
        ],
    )
    require_success(set_policy, "configure experiment resource slice")

    tiup, tiup_home = tiup_environment(config)
    topology = config["topology"]
    tag = f"tg-m1-{context['experiment_id']}-baseline"
    playground = [
        tiup,
        topology["playground_component"],
        topology["component_version"],
        "--tag",
        tag,
        "--host",
        topology["host"],
        "--db",
        str(topology["tidb_count"]),
        "--kv",
        str(topology["tikv_count"]),
        "--pd",
        str(topology["pd_count"]),
        "--tiflash",
        str(topology["tiflash_count"]),
        "--without-monitor",
        "--db.config",
        str(paths["tidb_config"]),
        "--kv.config",
        str(paths["tikv_config"]),
        "--pd.config",
        str(paths["pd_config"]),
    ]
    unit = systemd_unit(context)
    active = remote_command(config, ["systemctl", "--user", "is-active", "--quiet", unit])
    if active.exit_code == 0:
        raise HarnessError(f"topology unit is already active: {unit}")
    launch = [
        "systemd-run",
        "--user",
        f"--unit={unit}",
        f"--slice={slice_name}",
        "--collect",
        "--property=KillMode=mixed",
        f"--setenv=TIUP_HOME={tiup_home}",
        *playground,
    ]
    require_success(remote_command(config, launch), "start TiUP baseline topology")
    wait_for_tcp(config, topology["host"], topology["ports"]["tidb_sql"], True, 180)

    manifest = record_topology_manifest(config, context, launch)
    state_result = require_success(
        remote_command(
            config,
            ["systemctl", "--user", "show", unit, "--property=ActiveState,SubState,MainPID,ExecMainStartTimestamp"],
        ),
        "capture topology state",
    )
    state = {
        "captured_at": utc_now(),
        "process_inventory": process_inventory_via_remote(config),
        "schema_version": "1.0",
        "systemd_show": state_result.stdout.strip(),
        "topology_manifest_sha256": sha256_json(manifest),
    }
    remote_write_json(config, paths["state"], state)
    print(json.dumps({"experiment_id": context["experiment_id"], "state": state}, indent=2, sort_keys=True))


def process_inventory_via_remote(config: dict[str, Any]) -> list[dict[str, Any]]:
    script = (
        "import json,subprocess;out=subprocess.check_output(['ps','-eo','pid=,ppid=,comm=,args='],text=True);"
        "rows=[]\n"
        "for line in out.splitlines():\n"
        " f=line.strip().split(None,3)\n"
        " if len(f)==4:rows.append({'pid':int(f[0]),'ppid':int(f[1]),'command':f[2],'args':f[3]})\n"
        "print(json.dumps(rows,sort_keys=True))"
    )
    result = require_success(remote_command(config, ["python3", "-c", script]), "remote process inventory")
    processes = json.loads(result.stdout)
    for process in processes:
        process["args"] = redact_process_arguments(process["args"])
    return processes


def topology_stop(config: dict[str, Any]) -> None:
    context = ensure_experiment(config)
    unit = systemd_unit(context)
    show = remote_command(config, ["systemctl", "--user", "show", unit, "--property=LoadState,ActiveState"])
    if show.exit_code != 0 or "LoadState=not-found" in show.stdout:
        raise HarnessError(f"refusing to stop unrecorded topology unit: {unit}")
    require_success(remote_command(config, ["systemctl", "--user", "stop", unit], timeout=120), "stop topology")
    topology = config["topology"]
    wait_for_tcp(config, topology["host"], topology["ports"]["tidb_sql"], False, 120)
    print(json.dumps({"experiment_id": context["experiment_id"], "stopped_unit": unit}, sort_keys=True))


def topology_status(config: dict[str, Any]) -> None:
    context = ensure_experiment(config)
    unit = systemd_unit(context)
    result = remote_command(
        config,
        ["systemctl", "--user", "show", unit, "--property=LoadState,ActiveState,SubState,MainPID,MemoryCurrent,CPUUsageNSec"],
    )
    require_success(result, "topology status")
    print(result.stdout, end="")


def command_topology(args: argparse.Namespace, config: dict[str, Any]) -> None:
    verify_remote_host(config)
    if args.action == "start":
        topology_start(config)
    elif args.action == "stop":
        topology_stop(config)
    else:
        topology_status(config)


def workload_arguments(
    config: dict[str, Any], operation: str, threads: int, duration_seconds: int | None = None
) -> list[str]:
    if threads < 1 or threads > MAX_TPCC_THREADS:
        raise HarnessError(f"TPCC threads must be between 1 and {MAX_TPCC_THREADS}")
    if threads not in config["run"]["allowed_supplemental_threads"]:
        raise HarnessError("TPCC threads must be one of 4, 8, or 16")
    tiup, _ = tiup_environment(config)
    topology = config["topology"]
    dataset = config["dataset"]
    arguments = [
        tiup,
        config["tools"]["benchmark"]["component"],
        "tpcc",
        operation,
        "--host",
        topology["host"],
        "--port",
        str(topology["ports"]["tidb_sql"]),
        "--user",
        "root",
        "--db",
        dataset["database"],
        "--warehouses",
        str(dataset["warehouses"]),
        "--threads",
        str(threads),
    ]
    if operation == "run":
        if not isinstance(duration_seconds, int) or duration_seconds < 1:
            raise HarnessError("TPCC run requires a positive duration")
        arguments.extend(
            [
                "--time",
                f"{duration_seconds}s",
                "--interval",
                "10s",
            ]
        )
    return arguments


def gate_u6_workload_arguments(config: dict[str, Any], operation: str) -> list[str]:
    """Builds one fixed 100-warehouse, 16-thread direct Gate U6 command."""
    if operation not in {"prepare", "check"}:
        raise HarnessError(f"unsupported Gate U6 workload operation: {operation}")
    runtime = config["gate_u6"]["runtime"]
    host, port = runtime["sql_address"].rsplit(":", 1)
    arguments = [
        runtime["tiup_binary"],
        "--binpath",
        runtime["go_tpc_binary"],
        config["tools"]["benchmark"]["component"],
        "tpcc",
        operation,
        "--host",
        host,
        "--port",
        port,
        "--user",
        "root",
        "--db",
        "tpcc",
        "--warehouses",
        "100",
        "--threads",
        str(MAX_TPCC_THREADS),
    ]
    if operation == "check":
        arguments.append("--check-all")
    return arguments


def gate_u7_workload_arguments(
    config: dict[str, Any],
    operation: str,
    duration_seconds: int | None = None,
    *,
    check_all: bool = False,
) -> list[str]:
    """Builds one fixed direct Gate U7 TPCC command with literal concurrency."""
    if operation not in {"prepare", "check", "run"}:
        raise HarnessError(f"unsupported Gate U7 workload operation: {operation}")
    if operation == "run" and (
        not isinstance(duration_seconds, int)
        or isinstance(duration_seconds, bool)
        or duration_seconds <= 0
    ):
        raise HarnessError("Gate U7 run requires a positive integer duration")
    if operation != "run" and duration_seconds is not None:
        raise HarnessError(f"Gate U7 {operation} does not accept a duration")
    if operation != "check" and check_all:
        raise HarnessError(f"Gate U7 {operation} does not accept --check-all")

    runtime = config["gate_u7"]["runtime"]
    host, port = runtime["sql_address"].rsplit(":", 1)
    arguments = [
        runtime["tiup_binary"],
        "--binpath",
        runtime["go_tpc_binary"],
        config["tools"]["benchmark"]["component"],
        "tpcc",
        operation,
        "--host",
        host,
        "--port",
        port,
        "--user",
        "root",
        "--db",
        "tpcc",
        "--warehouses",
        "100",
        "--threads",
        str(MAX_TPCC_THREADS),
    ]
    if operation == "check" and check_all:
        arguments.append("--check-all")
    elif operation == "run":
        arguments.extend(["--time", f"{duration_seconds}s", "--interval", "10s"])
    return arguments


def gate_u6_workload_service_arguments(
    config: dict[str, Any], service_name: str, workload_arguments: Sequence[str]
) -> tuple[str, list[str]]:
    """Wraps one workload in an observable transient systemd service."""
    runtime = config["gate_u6"]["runtime"]
    service_unit = f"{service_name}.service"
    return service_unit, [
        "systemd-run",
        "--user",
        f"--unit={service_name}",
        "--wait",
        "--pipe",
        "--collect",
        f"--slice={config['resource_policy']['systemd_slice']}",
        "--property=LimitNOFILE=1048576",
        "env",
        f"TIUP_HOME={runtime['tiup_home']}",
        *workload_arguments,
    ]


def remote_result_files(
    config: dict[str, Any], directory: PurePosixPath, name: str, result: CommandResult
) -> dict[str, str]:
    stdout_path = directory / f"{name}.stdout"
    stderr_path = directory / f"{name}.stderr"
    metadata_path = directory / f"{name}.command.json"
    stdout = result.stdout.encode()
    stderr = result.stderr.encode()
    metadata = result.metadata()
    metadata.update(
        {
            "input_hash": sha256_json(metadata["argv"]),
            "stderr_path": str(stderr_path),
            "stderr_sha256": sha256_bytes(stderr),
            "stdout_path": str(stdout_path),
            "stdout_sha256": sha256_bytes(stdout),
        }
    )
    remote_write(config, stdout_path, stdout)
    remote_write(config, stderr_path, stderr)
    remote_write_json(config, metadata_path, metadata)
    return {
        "metadata": str(metadata_path),
        "stderr": str(stderr_path),
        "stdout": str(stdout_path),
    }


def run_remote_workload(
    config: dict[str, Any],
    context: dict[str, Any],
    operation: str,
    threads: int,
    directory: PurePosixPath,
    name: str,
    timeout: int,
    duration_seconds: int | None = None,
) -> tuple[CommandResult, dict[str, str]]:
    tiup, tiup_home = tiup_environment(config)
    del tiup
    arguments = workload_arguments(config, operation, threads, duration_seconds)
    scoped = [
        "env",
        f"TIUP_HOME={tiup_home}",
        "systemd-run",
        "--user",
        "--scope",
        "--quiet",
        "--collect",
        f"--slice={config['resource_policy']['systemd_slice']}",
        *arguments,
    ]
    result = remote_command(config, scoped, timeout=timeout)
    paths = remote_result_files(config, directory, name, result)
    return result, paths


def command_prepare(args: argparse.Namespace, config: dict[str, Any]) -> None:
    verify_remote_host(config)
    context = ensure_experiment(config)
    directory = PurePosixPath(context["artifact_root"]) / "data/baseline/prepare"
    result, paths = run_remote_workload(config, context, "prepare", args.threads, directory, "prepare", 6 * 3600)
    require_success(result, "TPCC prepare")
    manifest = {
        "completed_at": result.ended_at,
        "database": config["dataset"]["database"],
        "paths": paths,
        "schema_version": "1.0",
        "threads": args.threads,
        "warehouses": config["dataset"]["warehouses"],
    }
    remote_write_json(config, directory / "dataset-manifest.json", manifest)
    print(json.dumps(manifest, indent=2, sort_keys=True))


def command_check(args: argparse.Namespace, config: dict[str, Any]) -> None:
    verify_remote_host(config)
    context = ensure_experiment(config)
    directory = PurePosixPath(context["artifact_root"]) / "data/baseline/checks" / args.label
    result, paths = run_remote_workload(config, context, "check", args.threads, directory, "check", 2 * 3600)
    require_success(result, "TPCC check")
    manifest = {
        "checked_at": result.ended_at,
        "label": args.label,
        "paths": paths,
        "schema_version": "1.0",
        "threads": args.threads,
        "valid": True,
        "warehouses": config["dataset"]["warehouses"],
    }
    remote_write_json(config, directory / "check-manifest.json", manifest)
    print(json.dumps(manifest, indent=2, sort_keys=True))


def read_proc_io(pid: int) -> dict[str, int]:
    values: dict[str, int] = {}
    with contextlib.suppress(OSError, ValueError):
        for line in Path(f"/proc/{pid}/io").read_text().splitlines():
            key, raw = line.split(":", 1)
            values[key] = int(raw.strip())
    return values


def read_proc_status(pid: int) -> dict[str, int]:
    values: dict[str, int] = {}
    wanted = {"VmRSS", "VmSize", "voluntary_ctxt_switches", "nonvoluntary_ctxt_switches"}
    with contextlib.suppress(OSError, ValueError):
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            key, raw = line.split(":", 1)
            if key not in wanted:
                continue
            fields = raw.strip().split()
            multiplier = 1024 if len(fields) > 1 and fields[1] == "kB" else 1
            values[key] = int(fields[0]) * multiplier
    return values


def read_process_environment(pid: int, names: Iterable[str]) -> dict[str, str]:
    try:
        entries = Path(f"/proc/{pid}/environ").read_bytes().split(b"\0")
    except OSError as error:
        raise HarnessError(f"cannot read environment for PID {pid}") from error
    wanted = set(names)
    environment: dict[str, str] = {}
    for entry in entries:
        if b"=" not in entry:
            continue
        raw_name, raw_value = entry.split(b"=", 1)
        name = raw_name.decode(errors="replace")
        if name in wanted:
            environment[name] = raw_value.decode(errors="replace")
    return environment


def process_sample(process: dict[str, Any]) -> dict[str, Any] | None:
    pid = process["pid"]
    stat_path = Path(f"/proc/{pid}/stat")
    try:
        stat = stat_path.read_text().split()
    except OSError:
        return None
    return {
        "command": process["command"],
        "io": read_proc_io(pid),
        "pid": pid,
        "start_ticks": int(stat[21]),
        "status": read_proc_status(pid),
        "system_ticks": int(stat[14]),
        "user_ticks": int(stat[13]),
    }


def system_sample() -> dict[str, Any]:
    meminfo = parse_meminfo()
    disk = os.statvfs("/mnt/nvme")
    load = os.getloadavg()
    net: dict[str, dict[str, int]] = {}
    for line in Path("/proc/net/dev").read_text().splitlines()[2:]:
        interface, raw = line.split(":", 1)
        fields = [int(value) for value in raw.split()]
        net[interface.strip()] = {
            "receive_bytes": fields[0],
            "transmit_bytes": fields[8],
        }
    return {
        "disk_free_bytes": disk.f_bavail * disk.f_frsize,
        "load_1": load[0],
        "load_15": load[2],
        "load_5": load[1],
        "memory_available_bytes": meminfo.get("MemAvailable", 0),
        "network": net,
        "swap_free_bytes": meminfo.get("SwapFree", 0),
        "swap_total_bytes": meminfo.get("SwapTotal", 0),
    }


def command_remote_collect(args: argparse.Namespace, _config: dict[str, Any]) -> None:
    output = Path(args.output)
    stop_file = Path(args.stop_file)
    output.parent.mkdir(parents=True, exist_ok=True)
    own_pid = os.getpid()
    started = time.monotonic()
    process_started = os.times()
    with output.open("a", buffering=1) as destination:
        while not stop_file.exists() and time.monotonic() - started <= args.maximum_seconds:
            sample_started = time.monotonic()
            processes = [
                sample
                for process in process_inventory()
                if process["pid"] != own_pid
                for sample in [process_sample(process)]
                if sample is not None
            ]
            record = {
                "collector_pid": own_pid,
                "monotonic_elapsed_seconds": round(time.monotonic() - started, 6),
                "processes": processes,
                "system": system_sample(),
                "timestamp": utc_now(),
            }
            destination.write(canonical_json_bytes(record).decode())
            delay = args.interval - (time.monotonic() - sample_started)
            if delay > 0:
                time.sleep(delay)
    elapsed = max(time.monotonic() - started, 0.000001)
    process_ended = os.times()
    cpu_seconds = (
        process_ended.user
        + process_ended.system
        + process_ended.children_user
        + process_ended.children_system
        - process_started.user
        - process_started.system
        - process_started.children_user
        - process_started.children_system
    )
    summary = {
        "average_cpu_percent": cpu_seconds / elapsed * 100,
        "bytes_per_second": output.stat().st_size / elapsed,
        "elapsed_seconds": elapsed,
        "schema_version": "1.0",
    }
    atomic_write_json(output.with_suffix(".summary.json"), summary)


def start_collector(
    config: dict[str, Any], run_dir: PurePosixPath, maximum_seconds: int
) -> tuple[int, PurePosixPath, PurePosixPath]:
    telemetry = run_dir / "telemetry.jsonl"
    stop_file = run_dir / "collector.stop"
    pid_file = run_dir / "collector.pid"
    remote_config = remote_cse_script(config).parent / "config/baseline.json"
    command = [
        "python3",
        str(remote_cse_script(config)),
        "_remote-collect",
        "--config",
        str(remote_config),
        "--output",
        str(telemetry),
        "--stop-file",
        str(stop_file),
        "--interval",
        str(
            config.get("gate_f1", {}).get(
                "sample_interval_seconds", config["run"]["sample_interval_seconds"]
            )
        ),
        "--maximum-seconds",
        str(maximum_seconds),
    ]
    script = (
        "set -euo pipefail\n"
        f"rm -f {shlex.quote(str(stop_file))}\n"
        f"nohup {shlex.join(command)} >{shlex.quote(str(run_dir / 'collector.stdout'))} "
        f"2>{shlex.quote(str(run_dir / 'collector.stderr'))} </dev/null &\n"
        "pid=$!\n"
        f"printf '%s\\n' \"$pid\" >{shlex.quote(str(pid_file))}\n"
        "printf '%s\\n' \"$pid\"\n"
    )
    result = require_success(remote_command(config, ["bash", "-s"], input_text=script), "start telemetry collector")
    return int(result.stdout.strip()), telemetry, stop_file


def stop_collector(
    config: dict[str, Any], pid: int, stop_file: PurePosixPath, timeout: int = 30
) -> None:
    script = (
        "import os,pathlib,sys,time;"
        "pid=int(sys.argv[1]);pathlib.Path(sys.argv[2]).touch();end=time.monotonic()+int(sys.argv[3]);"
        "alive=True\n"
        "while time.monotonic()<end:\n"
        " try:os.kill(pid,0)\n"
        " except ProcessLookupError:alive=False;break\n"
        " time.sleep(.25)\n"
        "sys.exit(1 if alive else 0)"
    )
    result = remote_command(config, ["python3", "-c", script, str(pid), str(stop_file), str(timeout)], timeout=timeout + 5)
    require_success(result, "stop telemetry collector")


def parse_tpcc_output(output: str) -> dict[str, Any]:
    tpmc: float | None = None
    for pattern in TPMC_PATTERNS:
        matches = pattern.findall(output)
        if matches:
            tpmc = float(matches[-1])
            break
    error_lines = [
        line.strip()
        for line in output.splitlines()
        if re.search(r"\b(?:error|failed|fatal|panic|unexpected EOF)\b", line, re.IGNORECASE)
        and not re.search(r"errors?\s*[:=]\s*0\b", line, re.IGNORECASE)
    ]
    for line in output.splitlines():
        error_summary = re.search(r"\[Summary\]\s+[A-Z_]+_ERR\b.*?Count:\s*([0-9]+)", line)
        if error_summary and int(error_summary.group(1)) > 0 and line.strip() not in error_lines:
            error_lines.append(line.strip())
    counts: dict[str, int] = {}
    error_counts: dict[str, int] = {}
    p99: dict[str, float] = {}
    for line in output.splitlines():
        match = re.search(
            r"\b(new-order|payment|order-status|delivery|stock-level)\b.*?p99\D+([0-9]+(?:\.[0-9]+)?)",
            line,
            re.IGNORECASE,
        )
        if match:
            p99[match.group(1).lower()] = float(match.group(2))
        summary = re.search(
            r"\[Summary\]\s+(DELIVERY|NEW_ORDER|ORDER_STATUS|PAYMENT|STOCK_LEVEL)\b"
            r".*?Count:\s*([0-9]+).*?99th\(ms\):\s*([0-9]+(?:\.[0-9]+)?)",
            line,
        )
        if summary:
            name = summary.group(1).lower().replace("_", "-")
            counts[name] = int(summary.group(2))
            p99[name] = float(summary.group(3))
        error_summary = re.search(
            r"\[Summary\]\s+(DELIVERY|NEW_ORDER|ORDER_STATUS|PAYMENT|STOCK_LEVEL)_ERR\b"
            r".*?Count:\s*([0-9]+)",
            line,
        )
        if error_summary:
            error_counts[error_summary.group(1).lower().replace("_", "-")] = int(
                error_summary.group(2)
            )
    return {
        "counts": counts,
        "error_counts": error_counts,
        "error_lines": error_lines,
        "p99": p99,
        "tpmc": tpmc,
    }


def parse_tpcc_check_output(
    output: str, *, expected_plans: Sequence[int] = TPCC_ALL_CHECK_PLANS
) -> dict[str, Any]:
    """Parses frozen go-tpc progress against one explicit check-plan set."""
    plans = tuple(expected_plans)
    if (
        not plans
        or plans != tuple(sorted(set(plans)))
        or any(
            not isinstance(plan, int)
            or isinstance(plan, bool)
            or plan not in TPCC_ALL_CHECK_PLANS
            for plan in plans
        )
    ):
        raise HarnessError(f"invalid expected TPCC check plans: {plans!r}")

    pairs: list[tuple[int, int]] = []
    for match in TPCC_CHECK_PROGRESS_PATTERN.finditer(output):
        pairs.append((int(match.group(1)), int(match.group(2))))

    seen: set[tuple[int, int]] = set()
    duplicate_pairs: list[list[int]] = []
    invalid_pairs: list[list[int]] = []
    for warehouse, plan in pairs:
        pair = (warehouse, plan)
        if not 1 <= warehouse <= 100 or plan not in plans:
            invalid_pairs.append([warehouse, plan])
        elif pair in seen:
            duplicate_pairs.append([warehouse, plan])
        else:
            seen.add(pair)

    warehouses_by_plan = {
        str(plan): sorted(warehouse for warehouse, observed_plan in seen if observed_plan == plan)
        for plan in TPCC_ALL_CHECK_PLANS
    }
    expected_warehouses = list(range(1, 101))
    executed_plans = [
        plan
        for plan in TPCC_ALL_CHECK_PLANS
        if warehouses_by_plan[str(plan)] == expected_warehouses
    ]
    failure_lines = parse_tpcc_output(output)["error_lines"]
    finished = any(
        re.search(r"(?:^|\s)Finished\s*$", line, re.IGNORECASE)
        for line in output.splitlines()
    )
    valid = (
        len(seen) == 100 * len(plans)
        and not duplicate_pairs
        and not invalid_pairs
        and executed_plans == list(plans)
        and finished
        and not failure_lines
    )
    return {
        "checked_pairs": len(seen),
        "duplicate_pairs": duplicate_pairs,
        "executed_plans": executed_plans,
        "failure_lines": failure_lines,
        "finished": finished,
        "invalid_pairs": invalid_pairs,
        "invalid_rows": 0 if not failure_lines else len(failure_lines),
        "valid": valid,
        "warehouses_by_plan": warehouses_by_plan,
    }


def run_id(context: dict[str, Any], side: str) -> str:
    nonce = {"experiment_id": context["experiment_id"], "side": side, "started_at": utc_now()}
    return f"{side}-{sha256_json(nonce)[:16]}"


def cgroup_memory_events(config: dict[str, Any]) -> dict[str, Any]:
    slice_name = config["resource_policy"]["systemd_slice"]
    control_group = require_success(
        remote_command(
            config,
            ["systemctl", "--user", "show", slice_name, "--property=ControlGroup", "--value"],
        ),
        "resolve experiment cgroup",
    ).stdout.strip()
    if not control_group.startswith("/"):
        raise HarnessError(f"invalid experiment cgroup path: {control_group!r}")
    output = require_success(
        remote_command(config, ["cat", f"/sys/fs/cgroup{control_group}/memory.events"]),
        "read experiment cgroup memory events",
    ).stdout
    events: dict[str, int] = {}
    for line in output.splitlines():
        fields = line.split()
        if len(fields) != 2:
            raise HarnessError(f"invalid cgroup memory event line: {line!r}")
        events[fields[0]] = int(fields[1])
    return {
        "captured_at": utc_now(),
        "control_group": control_group,
        "events": events,
        "schema_version": "1.0",
    }


def cgroup_memory_event_delta(before: dict[str, Any], after: dict[str, Any]) -> dict[str, int]:
    if before.get("control_group") != after.get("control_group"):
        raise HarnessError("experiment cgroup changed during measured run")
    before_events = before.get("events", {})
    after_events = after.get("events", {})
    delta = {
        key: int(after_events.get(key, 0)) - int(before_events.get(key, 0))
        for key in sorted(set(before_events) | set(after_events))
    }
    if any(value < 0 for value in delta.values()):
        raise HarnessError("experiment cgroup memory counters decreased during measured run")
    return delta


def gate_f1_profile(config: dict[str, Any], profile: str) -> dict[str, Any]:
    if profile not in {"smoke", "formal"}:
        raise HarnessError(f"unknown Gate F1 profile: {profile}")
    return config["gate_f1"][profile]


def gate_f1_run_id(profile: str) -> str:
    nonce = {"profile": profile, "started_at": utc_now()}
    return f"gate-f1-{profile}-{sha256_json(nonce)[:16]}"


def gate_f1_bundle(config: dict[str, Any], run: str) -> PurePosixPath:
    root = PurePosixPath(config["gate_f1"]["evidence_root"])
    bundle = safe_remote_path(config["paths"]["remote_root"], str(root / run))
    if root not in bundle.parents:
        raise HarnessError("Gate F1 bundle must be below the configured evidence root")
    return bundle


def gate_f1_remote_config(config: dict[str, Any]) -> PurePosixPath:
    return remote_cse_script(config).parent / "config/gate-f1.json"


def gate_f1_source_manifest(config: dict[str, Any], config_path: Path) -> dict[str, Any]:
    repository = Path(config["paths"]["remote_root"]) / config["paths"]["repositories"]["cse"]["remote"]
    repository = repository.resolve()
    files: list[dict[str, Any]] = []
    seen: set[str] = set()
    for configured_root in config["gate_f1"]["source_roots"]:
        relative_root = safe_relative_path(configured_root)
        source_root = (repository / relative_root).resolve()
        if source_root != repository and repository not in source_root.parents:
            raise HarnessError(f"Gate F1 source root escapes repository: {configured_root}")
        if not source_root.exists():
            raise HarnessError(f"Gate F1 source root is missing: {configured_root}")
        candidates = [source_root] if source_root.is_file() else sorted(source_root.rglob("*"))
        for path in candidates:
            if (
                not path.is_file()
                or ".git" in path.parts
                or "target" in path.parts
                or "__pycache__" in path.parts
                or path.suffix == ".pyc"
            ):
                continue
            relative = path.relative_to(repository).as_posix()
            if relative in seen:
                continue
            seen.add(relative)
            files.append({"path": relative, "sha256": sha256_file(path), "size_bytes": path.stat().st_size})
    files.sort(key=lambda item: item["path"])
    status = require_success(
        run_command(["git", "status", "--porcelain=v1", "--untracked-files=all"], cwd=repository),
        "Gate F1 git status",
    ).stdout
    head = require_success(run_command(["git", "rev-parse", "HEAD"], cwd=repository), "Gate F1 HEAD").stdout.strip()
    return {
        "config_sha256": sha256_json(config),
        "file_count": len(files),
        "files": files,
        "git_head": head,
        "git_status_sha256": sha256_bytes(status.encode()),
        "schema_version": "1.0",
        "source_tree_sha256": sha256_json(files),
    }


def command_gate_f1_source_manifest(args: argparse.Namespace, config: dict[str, Any]) -> None:
    output = Path(args.output)
    manifest = gate_f1_source_manifest(config, args.config)
    atomic_write_json(output, manifest)
    print(json.dumps(manifest, sort_keys=True))


def gate_u6_source_manifest(config: dict[str, Any]) -> dict[str, Any]:
    remote_root = Path(config["paths"]["remote_root"])
    repository_paths = config["paths"]["repositories"]
    cse = (remote_root / repository_paths["cse"]["remote"]).resolve()
    files: list[dict[str, Any]] = []
    seen: set[str] = set()
    for configured_root in config["gate_u6"]["source_roots"]:
        relative_root = safe_relative_path(configured_root)
        source_root = (cse / relative_root).resolve()
        if source_root != cse and cse not in source_root.parents:
            raise HarnessError(f"Gate U6 source root escapes repository: {configured_root}")
        if not source_root.exists():
            raise HarnessError(f"Gate U6 source root is missing: {configured_root}")
        candidates = [source_root] if source_root.is_file() else sorted(source_root.rglob("*"))
        for path in candidates:
            if (
                not path.is_file()
                or ".git" in path.parts
                or "target" in path.parts
                or "__pycache__" in path.parts
                or path.suffix == ".pyc"
            ):
                continue
            relative = path.relative_to(cse).as_posix()
            if relative in seen:
                continue
            seen.add(relative)
            files.append(
                {"path": relative, "sha256": sha256_file(path), "size_bytes": path.stat().st_size}
            )
    files.sort(key=lambda item: item["path"])

    repositories: list[dict[str, Any]] = []
    for name in ("cse", "kvproto", "pd"):
        repository = (remote_root / repository_paths[name]["remote"]).resolve()
        head = require_success(
            run_command(["git", "rev-parse", "HEAD"], cwd=repository),
            f"Gate U6 {name} HEAD",
        ).stdout.strip()
        if head != config["gate_u6"]["source_pins"][name]:
            raise HarnessError(
                f"Gate U6 {name} HEAD is {head}, expected {config['gate_u6']['source_pins'][name]}"
            )
        status = require_success(
            run_command(["git", "status", "--porcelain=v1", "--untracked-files=all"], cwd=repository),
            f"Gate U6 {name} status",
        ).stdout
        repositories.append(
            {"git_head": head, "git_status_sha256": sha256_bytes(status.encode()), "name": name}
        )
    return {
        "config_sha256": sha256_json(config),
        "file_count": len(files),
        "files": files,
        "repositories": repositories,
        "schema_version": "1.0",
        "source_tree_sha256": sha256_json(files),
    }


def command_gate_u6_source_manifest(args: argparse.Namespace, config: dict[str, Any]) -> None:
    manifest = gate_u6_source_manifest(config)
    atomic_write_json(Path(args.output), manifest)
    print(json.dumps(manifest, sort_keys=True))


def gate_u7_source_manifest(config: dict[str, Any]) -> dict[str, Any]:
    compatible = gate_u7_gate_u6_compat_config(config)
    manifest = gate_u6_source_manifest(compatible)
    manifest["config_sha256"] = sha256_json(config)
    return manifest


def encode_memcomparable_bytes(value: bytes) -> bytes:
    """Encodes bytes with the TiDB/TiKV eight-byte memcomparable framing."""
    encoded = bytearray()
    offset = 0
    while True:
        chunk = value[offset : offset + 8]
        offset += len(chunk)
        padding = 8 - len(chunk)
        encoded.extend(chunk)
        encoded.extend(b"\0" * padding)
        encoded.append(0xFF - padding)
        if padding != 0:
            return bytes(encoded)


def api_v2_txn_keyspace_bounds_hex(keyspace_id: int) -> tuple[str, str]:
    """Returns PD HTTP API Region bounds for one ordinary ApiV2 keyspace."""
    if not 0 <= keyspace_id < 0xFFFFFF:
        raise HarnessError("Gate U6 keyspace ID must be below the ApiV2 maximum fencepost")

    def prefix(value: int) -> bytes:
        return b"x" + value.to_bytes(3, byteorder="big")

    return (
        encode_memcomparable_bytes(prefix(keyspace_id)).hex().upper(),
        encode_memcomparable_bytes(prefix(keyspace_id + 1)).hex().upper(),
    )


def gate_u6_keyspace_create_payload(config: dict[str, Any]) -> dict[str, Any]:
    """Returns the exact PD payload for one transactional Gate U6 keyspace."""
    runtime = config["gate_u6"]["runtime"]
    return {
        "config": {"region_bound_type": "txn"},
        "id": runtime["keyspace_id"],
        "name": runtime["keyspace_name"],
    }


def render_gate_u6_pd_config(config: dict[str, Any], runtime_dir: Path) -> bytes:
    runtime = config["gate_u6"]["runtime"]
    content = (
        "[replication]\n"
        "max-replicas = 1\n\n"
        "[log]\n"
        'level = "info"\n\n'
        "[keyspace]\n"
        'wait-region-split-timeout = "60s"\n'
        'check-region-split-interval = "1s"\n'
        f"# runtime-root = {runtime_dir}\n"
        f"# client-url = {runtime['pd_client_url']}\n"
    )
    return content.encode()


def render_gate_u6_cse_config(
    config: dict[str, Any], runtime_dir: Path, *, embedded_sql: bool, region_id: int = 0
) -> bytes:
    runtime = config["gate_u6"]["runtime"]
    grpc_address = runtime["cse_grpc_address"]
    status_address = runtime["cse_status_address"]
    sql_address = runtime["sql_address"]
    tpcc_enabled = "true" if embedded_sql else "false"
    sql_enabled = "true" if embedded_sql else "false"
    max_connections = GATE_U6_TPCC_MAX_CONNECTIONS if embedded_sql else MAX_TPCC_THREADS
    runtime_workers = GATE_U6_TPCC_RUNTIME_WORKERS if embedded_sql else 2
    max_parameters = 135 if embedded_sql else 64
    timestamp_lease = config["gate_u6"].get(
        "timestamp_lease",
        {
            "timestamp_lease_count": GATE_U6_TIMESTAMP_LEASE_COUNT,
            "timestamp_lease_windows": GATE_U6_TIMESTAMP_LEASE_WINDOWS,
        },
    )
    resource_limits = config["gate_u6"]["cse_resource_limits"]
    content = f'''log-level = "info"
memory-usage-limit = "{resource_limits['memory_usage_limit_bytes'] // GIB}GB"

[server]
addr = "{grpc_address}"
advertise-addr = "{grpc_address}"
status-addr = "{status_address}"
advertise-status-addr = "{status_address}"

[pd]
endpoints = ["{runtime['pd_client_url']}"]

[storage]
data-dir = "{runtime_dir / 'cse-data'}"
api-version = 2
enable-ttl = true

[storage.block-cache]
capacity = "{resource_limits['block_cache_bytes'] // GIB}GB"
strict-capacity-limit = true

[storage.local-transaction]
enabled = true
measurement-enabled = false
max-concurrent-transactions = 16
timestamp-lease-windows = {timestamp_lease['timestamp_lease_windows']}
timestamp-lease-count = {timestamp_lease['timestamp_lease_count']}
max-mutations = 4096
max-mutation-bytes = "16MB"
max-key-size = "8KB"
max-value-size = "4MB"
max-scan-keys = 4096
max-scan-bytes = "16MB"

[raftstore]
sync-log = true
hibernate-regions = false
pd-heartbeat-tick-interval = "1s"

[raftstore.table-group]
enabled = true
refresh-interval = "1s"
negative-cache-ttl = "1s"
retry-initial-backoff = "100ms"
retry-max-backoff = "1s"
capacity-sampling-enabled = true
capacity-sample-max-age = "2s"
minimum-recovery-throughput = "16MB"

[rocksdb]
wal-dir = "{runtime_dir / 'cse-rocks-wal'}"

[raftdb]
wal-dir = "{runtime_dir / 'cse-raft-wal'}"

[embedded-sql]
enabled = {sql_enabled}
listen-address = "{sql_address}"
region-id = {region_id}
username = "root"
allow-empty-password = true
max-connections = {max_connections}
runtime-worker-threads = {runtime_workers}
max-prepared-statements = 128
max-sql-bytes = "2MB"
max-parameters = {max_parameters}
max-parameter-bytes = "1MB"

[embedded-sql.tpcc]
enabled = {tpcc_enabled}
scan-page-keys = 4096
aggregate-check-workspace-bytes = "132MB"
retained-memory-budget = "{config['gate_u6']['sql_retained_memory_budget_bytes'] // 1024**2}MB"
'''
    return content.encode()


def gate_u6_cse_ctl_arguments(
    config: dict[str, Any],
    operation: str,
    *,
    table_group_id: int | None = None,
    region_id: int | None = None,
    operation_token_hex: str | None = None,
) -> list[str]:
    """Builds one bounded standalone cse-ctl Table Group command."""
    runtime = config["gate_u6"]["runtime"]
    if operation not in {"create", "show", "inspect"}:
        raise HarnessError(f"unsupported cse-ctl Table Group operation: {operation}")
    arguments = [
        runtime["cse_ctl_binary"],
        "table-group",
        operation,
        "--pd",
        runtime["pd_client_url"],
        "--keyspace-id",
        str(runtime["keyspace_id"]),
    ]
    if operation == "create":
        if not isinstance(region_id, int) or region_id <= 0:
            raise HarnessError("cse-ctl create requires a positive Region ID")
        if not isinstance(operation_token_hex, str) or not re.fullmatch(
            r"[0-9a-f]{64}", operation_token_hex
        ):
            raise HarnessError("cse-ctl create requires a lowercase 32-byte operation token")
        arguments.extend(
            [
                "--region-id",
                str(region_id),
                "--operation-token-hex",
                operation_token_hex,
            ]
        )
    else:
        if not isinstance(table_group_id, int) or table_group_id <= 0:
            raise HarnessError(f"cse-ctl {operation} requires a positive Table Group ID")
        arguments.extend(["--table-group-id", str(table_group_id)])
        if operation == "inspect":
            arguments.extend(["--scan-page-keys", str(runtime["scan_page_keys"])])
    return arguments


def gate_u6_materialize_config_arguments(
    config: dict[str, Any], input_path: Path, output_path: Path
) -> list[str]:
    """Builds the exact release cse-ctl config-validation command."""
    return [
        config["gate_u6"]["runtime"]["cse_ctl_binary"],
        "materialize-config",
        "--config",
        str(input_path),
        "--output",
        str(output_path),
    ]


PROMETHEUS_SAMPLE_PATTERN = re.compile(
    r"^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{(.*)\})?\s+"
    r"([-+]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][-+]?[0-9]+)?|NaN|[+-]Inf)$"
)
PROMETHEUS_LABEL_PATTERN = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:\\.|[^"\\])*)"')


def parse_prometheus_metrics(text_value: str) -> dict[tuple[str, tuple[tuple[str, str], ...]], float]:
    """Parses Prometheus text samples into stable name/label keys."""
    samples: dict[tuple[str, tuple[tuple[str, str], ...]], float] = {}
    for line_number, raw_line in enumerate(text_value.splitlines(), 1):
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        match = PROMETHEUS_SAMPLE_PATTERN.fullmatch(line)
        if match is None:
            raise HarnessError(f"invalid Prometheus sample at line {line_number}")
        labels_text = match.group(2) or ""
        labels: list[tuple[str, str]] = []
        consumed = 0
        for label_match in PROMETHEUS_LABEL_PATTERN.finditer(labels_text):
            if labels_text[consumed : label_match.start()].strip(" ,"):
                raise HarnessError(f"invalid Prometheus labels at line {line_number}")
            decoded = bytes(label_match.group(2), "utf-8").decode("unicode_escape")
            labels.append((label_match.group(1), decoded))
            consumed = label_match.end()
        if labels_text[consumed:].strip(" ,"):
            raise HarnessError(f"invalid Prometheus labels at line {line_number}")
        key = (match.group(1), tuple(sorted(labels)))
        if key in samples:
            raise HarnessError(f"duplicate Prometheus sample at line {line_number}")
        samples[key] = float(match.group(3))
    return samples


def prometheus_value(
    samples: dict[tuple[str, tuple[tuple[str, str], ...]], float],
    name: str,
    **labels: str,
) -> float:
    return samples.get((name, tuple(sorted(labels.items()))), 0.0)


def prometheus_counter_delta(
    before: dict[tuple[str, tuple[tuple[str, str], ...]], float],
    after: dict[tuple[str, tuple[tuple[str, str], ...]], float],
    name: str,
    **labels: str,
) -> int:
    start = prometheus_value(before, name, **labels)
    end = prometheus_value(after, name, **labels)
    delta = end - start
    if not delta.is_integer() or delta < 0:
        raise HarnessError(f"non-monotonic or fractional Prometheus counter {name}")
    return int(delta)


def prometheus_counter_sum(
    samples: dict[tuple[str, tuple[tuple[str, str], ...]], float],
    name: str,
    **required_labels: str,
) -> int:
    total = 0.0
    for (sample_name, sample_labels), value in samples.items():
        labels = dict(sample_labels)
        if sample_name == name and all(labels.get(key) == expected for key, expected in required_labels.items()):
            total += value
    if not total.is_integer() or total < 0:
        raise HarnessError(f"fractional or negative Prometheus counter sum {name}")
    return int(total)


def prometheus_counter_sum_delta(
    before: dict[tuple[str, tuple[tuple[str, str], ...]], float],
    after: dict[tuple[str, tuple[tuple[str, str], ...]], float],
    name: str,
    **required_labels: str,
) -> int:
    start = prometheus_counter_sum(before, name, **required_labels)
    end = prometheus_counter_sum(after, name, **required_labels)
    if end < start:
        raise HarnessError(f"non-monotonic Prometheus counter sum {name}")
    return end - start


def http_request(
    url: str,
    *,
    method: str = "GET",
    payload: dict[str, Any] | None = None,
    timeout: int = 5,
) -> bytes:
    data = canonical_json_bytes(payload) if payload is not None else None
    request = urllib.request.Request(
        url,
        data=data,
        method=method,
        headers={"Content-Type": "application/json"} if data is not None else {},
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            if not 200 <= response.status < 300:
                raise HarnessError(f"HTTP {method} {url} returned {response.status}")
            return response.read()
    except (urllib.error.HTTPError, urllib.error.URLError, TimeoutError) as error:
        raise HarnessError(f"HTTP {method} {url} failed: {error}") from error


def http_json(
    url: str,
    *,
    method: str = "GET",
    payload: dict[str, Any] | None = None,
    timeout: int = 5,
) -> dict[str, Any]:
    try:
        value = json.loads(http_request(url, method=method, payload=payload, timeout=timeout))
    except json.JSONDecodeError as error:
        raise HarnessError(f"HTTP {method} {url} returned malformed JSON") from error
    if not isinstance(value, dict):
        raise HarnessError(f"HTTP {method} {url} JSON root is not an object")
    return value


def wait_for_local_tcp(address: str, should_listen: bool, timeout: int) -> None:
    host, raw_port = address.rsplit(":", 1)
    port = int(raw_port)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        with socket.socket() as connection:
            connection.settimeout(0.5)
            try:
                connection.connect((host, port))
                listening = True
            except OSError:
                listening = False
        if listening == should_listen:
            return
        time.sleep(0.25)
    state = "listen" if should_listen else "close"
    raise HarnessError(f"{address} did not {state} within {timeout} seconds")


def wait_for_http_json(url: str, timeout: int) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    last_error = "no response"
    while time.monotonic() < deadline:
        try:
            return http_json(url)
        except HarnessError as error:
            last_error = str(error)
            time.sleep(0.25)
    raise HarnessError(f"{url} was not ready within {timeout} seconds: {last_error}")


def wait_for_gate_u6_region(config: dict[str, Any]) -> dict[str, Any]:
    runtime = config["gate_u6"]["runtime"]
    expected_start, expected_end = api_v2_txn_keyspace_bounds_hex(runtime["keyspace_id"])
    url = (
        f"{runtime['pd_client_url']}/pd/api/v1/regions/keyspace/id/"
        f"{runtime['keyspace_id']}?limit=16"
    )
    deadline = time.monotonic() + runtime["startup_deadline_seconds"]
    while time.monotonic() < deadline:
        document = http_json(url)
        regions = document.get("regions")
        if isinstance(regions, list):
            matches = [
                region
                for region in regions
                if isinstance(region, dict)
                and str(region.get("start_key", "")).upper() == expected_start
                and str(region.get("end_key", "")).upper() == expected_end
                and isinstance(region.get("id"), int)
                and region["id"] > 0
                and isinstance(region.get("leader"), dict)
                and region["leader"].get("id", 0) > 0
            ]
            if len(matches) == 1:
                return matches[0]
        time.sleep(0.5)
    raise HarnessError("dedicated ApiV2 keyspace did not converge to one exact transaction Region")


def write_local_result_files(directory: Path, name: str, result: CommandResult) -> None:
    stdout_path = directory / f"{name}.stdout"
    stderr_path = directory / f"{name}.stderr"
    atomic_write_bytes(stdout_path, result.stdout.encode())
    atomic_write_bytes(stderr_path, result.stderr.encode())
    metadata = result.metadata()
    metadata.update(
        {
            "input_hash": sha256_json(metadata["argv"]),
            "stderr_sha256": sha256_file(stderr_path),
            "stdout_sha256": sha256_file(stdout_path),
        }
    )
    atomic_write_json(directory / f"{name}.command.json", metadata)


def materialize_gate_u6_config(
    config: dict[str, Any], input_path: Path, output_path: Path
) -> dict[str, Any]:
    """Validates one rendered config and returns bounded, redacted evidence."""
    if not input_path.is_file():
        raise HarnessError(f"Gate U6 config input does not exist: {input_path}")
    if output_path.exists():
        raise HarnessError(f"Gate U6 materialized config already exists: {output_path}")
    result = require_success(
        run_command(
            gate_u6_materialize_config_arguments(config, input_path, output_path),
            timeout=config["gate_u6"]["runtime"]["startup_deadline_seconds"],
        ),
        f"materialize Gate U6 config {input_path.name}",
    )
    if not output_path.is_file() or output_path.stat().st_size == 0:
        raise HarnessError(f"cse-ctl did not materialize a non-empty config: {output_path}")
    return {
        "command": result.metadata(),
        "input_sha256": sha256_file(input_path),
        "output_sha256": sha256_file(output_path),
        "output_size_bytes": output_path.stat().st_size,
        "stderr_sha256": sha256_bytes(result.stderr.encode()),
        "stdout_sha256": sha256_bytes(result.stdout.encode()),
    }


def gate_u6_unit_prefix(run: str) -> str:
    if not re.fullmatch(r"gate-u6-[a-z0-9][a-z0-9-]{0,47}", run):
        raise HarnessError("Gate U6 run must match gate-u6-[a-z0-9-] and fit 56 characters")
    return f"tg-m1-u6-{sha256_bytes(run.encode())[:12]}"


def gate_u7_unit_prefix(run: str) -> str:
    if not re.fullmatch(r"gate-u7-[a-z0-9][a-z0-9-]{0,47}", run):
        raise HarnessError("Gate U7 run must match gate-u7-[a-z0-9-] and fit 56 characters")
    return f"tg-m1-u7-{sha256_bytes(run.encode())[:12]}"


def systemd_show_value(unit: str, property_name: str) -> str:
    result = require_success(
        run_command(
            ["systemctl", "--user", "show", unit, f"--property={property_name}", "--value"]
        ),
        f"read {unit} {property_name}",
    )
    return result.stdout.strip()


def start_gate_u6_service(
    config: dict[str, Any],
    unit: str,
    working_directory: Path,
    arguments: Sequence[str],
    *,
    environment: dict[str, str] | None = None,
) -> int:
    slice_name = config["resource_policy"]["systemd_slice"]
    environment_arguments = [
        f"--setenv={name}={value}" for name, value in sorted((environment or {}).items())
    ]
    result = run_command(
        [
            "systemd-run",
            "--user",
            f"--unit={unit}",
            "--collect",
            f"--slice={slice_name}",
            "--property=LimitNOFILE=1048576",
            *environment_arguments,
            f"--working-directory={working_directory}",
            *arguments,
        ],
        timeout=30,
    )
    require_success(result, f"start {unit}")
    deadline = time.monotonic() + config["gate_u6"]["runtime"]["startup_deadline_seconds"]
    while time.monotonic() < deadline:
        if systemd_show_value(unit, "ActiveState") == "active":
            with contextlib.suppress(ValueError):
                pid = int(systemd_show_value(unit, "MainPID"))
                if pid > 0:
                    return pid
        time.sleep(0.25)
    raise HarnessError(f"{unit} did not become active")


def stop_gate_u6_unit(unit: str, timeout: int = 60) -> None:
    show = run_command(
        ["systemctl", "--user", "show", unit, "--property=LoadState", "--value"]
    )
    if show.exit_code != 0 or show.stdout.strip() == "not-found":
        return
    require_success(
        run_command(["systemctl", "--user", "stop", unit], timeout=timeout), f"stop {unit}"
    )


def local_cgroup_memory_events(config: dict[str, Any]) -> dict[str, Any]:
    slice_name = config["resource_policy"]["systemd_slice"]
    control_group = systemd_show_value(slice_name, "ControlGroup")
    if not control_group.startswith("/"):
        raise HarnessError(f"invalid Gate U6 cgroup path: {control_group!r}")
    path = Path("/sys/fs/cgroup") / control_group.lstrip("/") / "memory.events"
    events: dict[str, int] = {}
    try:
        lines = path.read_text().splitlines()
    except OSError as error:
        raise HarnessError(f"cannot read Gate U6 cgroup memory events: {error}") from error
    for line in lines:
        fields = line.split()
        if len(fields) != 2:
            raise HarnessError(f"invalid Gate U6 cgroup memory event line: {line!r}")
        events[fields[0]] = int(fields[1])
    return {
        "captured_at": utc_now(),
        "control_group": control_group,
        "events": events,
        "schema_version": "1.0",
    }


def gate_u6_process_record(pid: int, expected_command: str) -> dict[str, Any]:
    matches = [process for process in process_inventory() if process["pid"] == pid]
    if len(matches) != 1 or matches[0]["command"] != expected_command:
        raise HarnessError(f"PID {pid} is not the expected {expected_command} process")
    return {**matches[0], "owned": True}


def gate_u6_process_document(pd_pid: int, cse_pid: int) -> dict[str, Any]:
    return {
        "processes": [
            gate_u6_process_record(pd_pid, "pd-server"),
            gate_u6_process_record(cse_pid, "tikv-server"),
        ],
        "schema_version": "1.0",
    }


def gate_u7_cse_process_record(config: dict[str, Any], cse_pid: int) -> dict[str, Any]:
    expected = config["gate_u7"]["cse_environment"]
    observed = read_process_environment(cse_pid, expected)
    if observed != expected:
        raise HarnessError(
            f"Gate U7 CSE environment mismatch: expected {expected!r}, observed {observed!r}"
        )
    return {
        **gate_u6_process_record(cse_pid, "tikv-server"),
        "environment": observed,
    }


def gate_u7_process_document(
    config: dict[str, Any], pd_pid: int, cse_pid: int
) -> dict[str, Any]:
    return {
        "processes": [
            gate_u6_process_record(pd_pid, "pd-server"),
            gate_u7_cse_process_record(config, cse_pid),
        ],
        "schema_version": "1.0",
    }


def scrape_gate_u6_metrics(config: dict[str, Any]) -> dict[tuple[str, tuple[tuple[str, str], ...]], float]:
    status_address = config["gate_u6"]["runtime"]["cse_status_address"]
    return parse_prometheus_metrics(http_request(f"http://{status_address}/metrics").decode())


def run_gate_u6_workload(
    config: dict[str, Any],
    runtime_dir: Path,
    bundle: Path,
    name: str,
    operation: str,
    deadline_seconds: int,
    scope_name: str,
    pd_pid: int,
    cse_pid: int,
) -> tuple[CommandResult, dict[str, Any], list[dict[str, Any]], int]:
    arguments = gate_u6_workload_arguments(config, operation)
    runtime = config["gate_u6"]["runtime"]
    workload_unit, wrapper = gate_u6_workload_service_arguments(config, scope_name, arguments)
    stdout_path = bundle / f"{name}.stdout"
    stderr_path = bundle / f"{name}.stderr"
    started_at = utc_now()
    started = time.monotonic()
    timed_out = False
    samples: list[dict[str, Any]] = []
    workload_processes: dict[int, dict[str, Any]] = {}
    peak_rss = 0
    with stdout_path.open("wb") as stdout, stderr_path.open("wb") as stderr:
        process = subprocess.Popen(
            wrapper,
            cwd=runtime_dir,
            stdout=stdout,
            stderr=stderr,
            start_new_session=True,
        )
        while process.poll() is None:
            elapsed = time.monotonic() - started
            if elapsed > deadline_seconds:
                timed_out = True
                with contextlib.suppress(ProcessLookupError):
                    os.killpg(process.pid, signal.SIGTERM)
                with contextlib.suppress(subprocess.TimeoutExpired):
                    process.wait(timeout=5)
                if process.poll() is None:
                    with contextlib.suppress(ProcessLookupError):
                        os.killpg(process.pid, signal.SIGKILL)
                stop_gate_u6_unit(workload_unit, timeout=10)
                break
            inventory = process_inventory()
            for record in inventory:
                if record["command"] == "go-tpc" and f"--port {runtime['sql_address'].rsplit(':', 1)[1]}" in record["args"]:
                    workload_processes[record["pid"]] = {**record, "owned": True}
            cse_process = process_sample({"command": "tikv-server", "pid": cse_pid})
            if cse_process is not None:
                rss = cse_process.get("status", {}).get("VmRSS", 0)
                peak_rss = max(peak_rss, rss)
            samples.append(
                {
                    "cse": cse_process,
                    "elapsed_seconds": round(elapsed, 6),
                    "go_tpc_pids": sorted(workload_processes),
                    "phase": name,
                    "timestamp": utc_now(),
                }
            )
            time.sleep(1)
        exit_code = process.wait() if process.poll() is None else process.returncode
    elapsed_seconds = time.monotonic() - started
    stdout_text = stdout_path.read_text(errors="replace")
    stderr_text = stderr_path.read_text(errors="replace")
    result = CommandResult(
        argv=arguments,
        started_at=started_at,
        ended_at=utc_now(),
        elapsed_seconds=elapsed_seconds,
        exit_code=124 if timed_out else int(exit_code),
        stdout=stdout_text,
        stderr=stderr_text,
        timed_out=timed_out,
    )
    metadata = result.metadata()
    metadata.update(
        {
            "input_hash": sha256_json(metadata["argv"]),
            "stderr_sha256": sha256_file(stderr_path),
            "stdout_sha256": sha256_file(stdout_path),
        }
    )
    atomic_write_json(bundle / f"{name}.command.json", metadata)
    if not workload_processes and result.exit_code == 0:
        raise HarnessError(f"{name} did not expose an owned go-tpc process")
    processes = [
        gate_u6_process_record(pd_pid, "pd-server"),
        gate_u6_process_record(cse_pid, "tikv-server"),
        *workload_processes.values(),
    ]
    return result, {"processes": processes, "schema_version": "1.0"}, samples, peak_rss


def run_gate_u7_workload(
    config: dict[str, Any],
    runtime_dir: Path,
    bundle: Path,
    name: str,
    operation: str,
    deadline_seconds: int,
    scope_name: str,
    pd_pid: int,
    cse_pid: int,
    duration_seconds: int | None = None,
    *,
    check_all: bool = False,
) -> tuple[CommandResult, dict[str, Any], list[dict[str, Any]], int]:
    arguments = gate_u7_workload_arguments(
        config, operation, duration_seconds, check_all=check_all
    )
    compatible = gate_u7_gate_u6_compat_config(config)
    runtime = config["gate_u7"]["runtime"]
    workload_unit, wrapper = gate_u6_workload_service_arguments(
        compatible, scope_name, arguments
    )
    stdout_path = bundle / f"{name}.stdout"
    stderr_path = bundle / f"{name}.stderr"
    started_at = utc_now()
    started = time.monotonic()
    timed_out = False
    samples: list[dict[str, Any]] = []
    workload_processes: dict[int, dict[str, Any]] = {}
    peak_rss = 0
    with stdout_path.open("wb") as stdout, stderr_path.open("wb") as stderr:
        process = subprocess.Popen(
            wrapper,
            cwd=runtime_dir,
            stdout=stdout,
            stderr=stderr,
            start_new_session=True,
        )
        while process.poll() is None:
            elapsed = time.monotonic() - started
            if elapsed > deadline_seconds:
                timed_out = True
                with contextlib.suppress(ProcessLookupError):
                    os.killpg(process.pid, signal.SIGTERM)
                with contextlib.suppress(subprocess.TimeoutExpired):
                    process.wait(timeout=5)
                if process.poll() is None:
                    with contextlib.suppress(ProcessLookupError):
                        os.killpg(process.pid, signal.SIGKILL)
                stop_gate_u6_unit(workload_unit, timeout=10)
                break
            inventory = process_inventory()
            for record in inventory:
                if (
                    record["command"] == "go-tpc"
                    and f"--port {runtime['sql_address'].rsplit(':', 1)[1]}" in record["args"]
                ):
                    workload_processes[record["pid"]] = {**record, "owned": True}
            cse_process = process_sample({"command": "tikv-server", "pid": cse_pid})
            if cse_process is not None:
                peak_rss = max(peak_rss, cse_process.get("status", {}).get("VmRSS", 0))
            samples.append(
                {
                    "cse": cse_process,
                    "elapsed_seconds": round(elapsed, 6),
                    "go_tpc_pids": sorted(workload_processes),
                    "phase": name,
                    "timestamp": utc_now(),
                }
            )
            time.sleep(1)
        exit_code = process.wait() if process.poll() is None else process.returncode
    result = CommandResult(
        argv=arguments,
        started_at=started_at,
        ended_at=utc_now(),
        elapsed_seconds=time.monotonic() - started,
        exit_code=124 if timed_out else int(exit_code),
        stdout=stdout_path.read_text(errors="replace"),
        stderr=stderr_path.read_text(errors="replace"),
        timed_out=timed_out,
    )
    metadata = result.metadata()
    metadata.update(
        {
            "input_hash": sha256_json(metadata["argv"]),
            "stderr_sha256": sha256_file(stderr_path),
            "stdout_sha256": sha256_file(stdout_path),
        }
    )
    atomic_write_json(bundle / f"{name}.command.json", metadata)
    processes = [
        gate_u6_process_record(pd_pid, "pd-server"),
        gate_u7_cse_process_record(config, cse_pid),
        *workload_processes.values(),
    ]
    return result, {"processes": processes, "schema_version": "1.0"}, samples, peak_rss


def gate_u6_metric_epoch(
    before: dict[tuple[str, tuple[tuple[str, str], ...]], float],
    after: dict[tuple[str, tuple[tuple[str, str], ...]], float],
) -> dict[str, Any]:
    checks = [
        prometheus_counter_delta(
            before,
            after,
            "tikv_embedded_sql_tpcc_checks_total",
            plan=f"check_{plan:02d}",
            outcome="success",
        )
        for plan in range(1, 13)
    ]
    before_two_pc = prometheus_counter_sum(
        before, "tikv_local_transaction_commits_total", protocol="two_pc"
    )
    after_two_pc = prometheus_counter_sum(
        after, "tikv_local_transaction_commits_total", protocol="two_pc"
    )
    return {
        "check_executions": checks,
        "internal_execution_rpcs": 0,
        "pd_refills": {
            "object_id": prometheus_counter_delta(
                before,
                after,
                "tikv_local_transaction_lease_events_total",
                kind="object_id",
                event="refill",
            ),
            "table_group": 0,
            "timestamp": prometheus_counter_delta(
                before,
                after,
                "tikv_local_transaction_lease_events_total",
                kind="timestamp",
                event="refill",
            ),
        },
        "residue": {
            "callbacks": 0,
            "ddl_active": int(prometheus_value(after, "tikv_embedded_sql_ddl_active")),
            "ddl_waiting": int(prometheus_value(after, "tikv_embedded_sql_ddl_queued")),
            "sessions": int(prometheus_value(after, "tikv_embedded_sql_active_connections")),
            "transactions": 0,
        },
        "two_pc_commits": after_two_pc - before_two_pc,
        "u3_ready_regions": 1,
        "valid": True,
    }


def gate_u6_prepare_epoch(
    before: dict[tuple[str, tuple[tuple[str, str], ...]], float],
    after: dict[tuple[str, tuple[tuple[str, str], ...]], float],
    inspection: dict[str, Any],
) -> dict[str, Any]:
    epoch = gate_u6_metric_epoch(before, after)
    one_pc = prometheus_counter_delta(
        before,
        after,
        "tikv_local_transaction_commits_total",
        participant="one",
        protocol="one_pc",
    )
    insert_statements = prometheus_counter_delta(
        before,
        after,
        "tikv_embedded_sql_tpcc_operations_total",
        phase="insert",
        outcome="success",
    )
    epoch.update(
        {
            "catalog_one_pc_commits": one_pc - insert_statements,
            "ddl_commits": prometheus_counter_delta(
                before,
                after,
                "tikv_embedded_sql_ddl_operations_total",
                phase="response",
                outcome="success",
            ),
            "insert_mutations": inspection["keys"]["rows"]
            + inspection["keys"]["secondary_indexes"],
            "insert_rows": inspection["keys"]["rows"],
            "insert_statements": insert_statements,
            "one_participant_commits": one_pc,
            "one_pc_commits": one_pc,
        }
    )
    return epoch


def gate_u7_profile(config: dict[str, Any], profile: str) -> dict[str, Any]:
    profiles = config["gate_u7"]["profiles"]
    if profile not in profiles:
        raise HarnessError(f"unsupported Gate U7 profile: {profile}")
    return profiles[profile]


def gate_u7_workload_summary(result: CommandResult) -> dict[str, Any]:
    parsed = parse_tpcc_output(result.stdout + "\n" + result.stderr)
    return {
        "counts": parsed["counts"],
        "error_counts": parsed["error_counts"],
        "error_lines": parsed["error_lines"],
        "p99_ms": parsed["p99"],
        "schema_version": "1.0",
        "tpmc": parsed["tpmc"],
    }


def gate_u7_metric_epoch(
    before: dict[tuple[str, tuple[tuple[str, str], ...]], float],
    after: dict[tuple[str, tuple[tuple[str, str], ...]], float],
) -> dict[str, Any]:
    transaction_successes = {
        name: prometheus_counter_delta(
            before,
            after,
            "tikv_embedded_sql_tpcc_run_transactions_total",
            transaction=metric_label,
            outcome="success",
        )
        for name, metric_label in TPCC_TRANSACTION_METRIC_LABELS.items()
    }
    transaction_failures = {
        outcome: prometheus_counter_sum_delta(
            before,
            after,
            "tikv_embedded_sql_tpcc_run_transactions_total",
            outcome=outcome,
        )
        for outcome in TPCC_RUN_FAILURE_OUTCOMES
    }
    transaction_rollbacks = {
        name: prometheus_counter_delta(
            before,
            after,
            "tikv_embedded_sql_tpcc_run_transactions_total",
            transaction=metric_label,
            outcome="rollback",
        )
        for name, metric_label in TPCC_TRANSACTION_METRIC_LABELS.items()
    }
    statement_successes = prometheus_counter_sum_delta(
        before,
        after,
        "tikv_embedded_sql_tpcc_run_statements_total",
        outcome="success",
    )
    statement_failures = {
        outcome: prometheus_counter_sum_delta(
            before,
            after,
            "tikv_embedded_sql_tpcc_run_statements_total",
            outcome=outcome,
        )
        for outcome in TPCC_RUN_FAILURE_OUTCOMES
    }
    commits = {
        "one_pc": prometheus_counter_delta(
            before,
            after,
            "tikv_embedded_sql_tpcc_run_commits_total",
            participant="one",
            protocol="one_pc",
            outcome="success",
        ),
        "read_only": prometheus_counter_delta(
            before,
            after,
            "tikv_embedded_sql_tpcc_run_commits_total",
            participant="zero",
            protocol="read_only",
            outcome="success",
        ),
        "two_pc": prometheus_counter_sum_delta(
            before,
            after,
            "tikv_embedded_sql_tpcc_run_commits_total",
            protocol="two_pc",
        ),
    }
    u4_commits = {
        "one_pc": prometheus_counter_delta(
            before,
            after,
            "tikv_local_transaction_commits_total",
            participant="one",
            protocol="one_pc",
        ),
        "read_only": prometheus_counter_delta(
            before,
            after,
            "tikv_local_transaction_commits_total",
            participant="zero",
            protocol="read_only",
        ),
        "two_pc": prometheus_counter_sum_delta(
            before,
            after,
            "tikv_local_transaction_commits_total",
            protocol="two_pc",
        ),
    }
    proof_successes = {
        proof: prometheus_counter_delta(
            before,
            after,
            "tikv_embedded_sql_tpcc_run_proofs_total",
            proof=proof,
            outcome="success",
        )
        for proof in ("apply", "catalog", "cleanup", "group", "locality")
    }
    local_path_misses = {
        path: prometheus_counter_delta(
            before,
            after,
            "tikv_local_transaction_path_total",
            path=path,
        )
        for path in (
            "capacity_reject",
            "capacity_throttle",
            "capacity_unknown",
            "disabled",
            "key_outside_region",
            "lease_exhausted",
            "lease_unavailable",
            "measurement_refill",
            "not_local_leader",
            "not_ready",
            "region_unavailable",
            "registry_unavailable",
            "shutdown",
            "stale_authority",
            "stale_epoch",
            "stale_leader",
            "stale_range",
            "stale_store",
            "wrong_keyspace",
        )
    }
    return {
        "access_successes": prometheus_counter_sum_delta(
            before,
            after,
            "tikv_embedded_sql_tpcc_run_accesses_total",
            outcome="success",
        ),
        "commits": commits,
        "internal_execution_rpcs": 0,
        "local_path_hits": prometheus_counter_delta(
            before, after, "tikv_local_transaction_path_total", path="hit"
        ),
        "local_path_misses": local_path_misses,
        "lock_successes": prometheus_counter_sum_delta(
            before,
            after,
            "tikv_embedded_sql_tpcc_run_locks_total",
            outcome="success",
        ),
        "mutation_successes": prometheus_counter_sum_delta(
            before,
            after,
            "tikv_embedded_sql_tpcc_run_mutations_total",
            outcome="success",
        ),
        "pd_refills": {
            "object_id": prometheus_counter_delta(
                before,
                after,
                "tikv_local_transaction_lease_events_total",
                kind="object_id",
                event="refill",
            ),
            "table_group": 0,
            "timestamp": prometheus_counter_delta(
                before,
                after,
                "tikv_local_transaction_lease_events_total",
                kind="timestamp",
                event="refill",
            ),
        },
        "plan_failures": {
            outcome: prometheus_counter_sum_delta(
                before,
                after,
                "tikv_embedded_sql_tpcc_run_plans_total",
                outcome=outcome,
            )
            for outcome in TPCC_RUN_FAILURE_OUTCOMES
        },
        "plan_successes": prometheus_counter_delta(
            before,
            after,
            "tikv_embedded_sql_tpcc_run_plans_total",
            plan="local",
            outcome="success",
        ),
        "proof_successes": proof_successes,
        "residue": {
            "callbacks": 0,
            "ddl_active": int(prometheus_value(after, "tikv_embedded_sql_ddl_active")),
            "ddl_waiting": int(prometheus_value(after, "tikv_embedded_sql_ddl_queued")),
            "sessions": int(prometheus_value(after, "tikv_embedded_sql_active_connections")),
            "transactions": 0,
        },
        "schema_version": "1.0",
        "statement_failures": statement_failures,
        "statement_successes": statement_successes,
        "transaction_failures": transaction_failures,
        "transaction_rollbacks": transaction_rollbacks,
        "transaction_successes": transaction_successes,
        "u3_ready_regions": 1,
        "u4_commits": u4_commits,
        "valid": True,
    }


def run_gate_u6_json_command(
    bundle: Path,
    name: str,
    arguments: Sequence[str],
    *,
    timeout: int,
) -> dict[str, Any]:
    result = run_command(["env", "LOG_LEVEL=error", *arguments], timeout=timeout)
    write_local_result_files(bundle, name, result)
    require_success(result, name)
    try:
        document = json.loads(result.stdout)
    except json.JSONDecodeError as error:
        raise HarnessError(f"{name} did not return one JSON document") from error
    if not isinstance(document, dict):
        raise HarnessError(f"{name} JSON root is not an object")
    return document


def run_gate_u6_monitored_json_command(
    bundle: Path,
    name: str,
    arguments: Sequence[str],
    *,
    timeout: int,
    cse_pid: int,
) -> tuple[dict[str, Any], list[dict[str, Any]], int]:
    """Runs one JSON command while sampling the complete CSE RSS interval."""
    argv = ["env", "LOG_LEVEL=error", *arguments]
    started_at = utc_now()
    started = time.monotonic()
    timed_out = False
    samples: list[dict[str, Any]] = []
    peak_rss = 0
    process = subprocess.Popen(
        argv,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        start_new_session=True,
    )
    while process.poll() is None:
        elapsed = time.monotonic() - started
        cse_process = process_sample({"command": "tikv-server", "pid": cse_pid})
        if cse_process is not None:
            peak_rss = max(peak_rss, cse_process.get("status", {}).get("VmRSS", 0))
        samples.append(
            {
                "cse": cse_process,
                "elapsed_seconds": round(elapsed, 6),
                "phase": name,
                "timestamp": utc_now(),
            }
        )
        if elapsed > timeout:
            timed_out = True
            with contextlib.suppress(ProcessLookupError):
                os.killpg(process.pid, signal.SIGTERM)
            with contextlib.suppress(subprocess.TimeoutExpired):
                process.wait(timeout=5)
            if process.poll() is None:
                with contextlib.suppress(ProcessLookupError):
                    os.killpg(process.pid, signal.SIGKILL)
            break
        time.sleep(1)
    stdout, stderr = process.communicate()
    result = CommandResult(
        argv=argv,
        started_at=started_at,
        ended_at=utc_now(),
        elapsed_seconds=time.monotonic() - started,
        exit_code=124 if timed_out else int(process.returncode),
        stdout=stdout,
        stderr=stderr,
        timed_out=timed_out,
    )
    write_local_result_files(bundle, name, result)
    require_success(result, name)
    try:
        document = json.loads(result.stdout)
    except json.JSONDecodeError as error:
        raise HarnessError(f"{name} did not return one JSON document") from error
    if not isinstance(document, dict):
        raise HarnessError(f"{name} JSON root is not an object")
    return document, samples, peak_rss


def gate_u6_empty_catalog_inspection_evidence(result: CommandResult) -> dict[str, Any]:
    """Validates the expected bounded inspection failure before TPCC DDL."""
    combined = result.stdout + "\n" + result.stderr
    if (
        result.exit_code != 1
        or result.timed_out
        or "catalog root is missing" not in result.stderr
        or "panicked at" in combined
    ):
        raise HarnessError("empty-catalog inspection did not fail cleanly and deterministically")
    return {
        "error": "catalog root is missing",
        "exit_code": result.exit_code,
        "timed_out": result.timed_out,
    }


def gate_u6_tool_pins(config: dict[str, Any]) -> dict[str, Any]:
    runtime = config["gate_u6"]["runtime"]
    for name in ("cse_binary", "cse_ctl_binary", "go_tpc_binary", "pd_binary", "tiup_binary"):
        path = Path(runtime[name])
        if not path.is_file() or not os.access(path, os.X_OK):
            raise HarnessError(f"Gate U6 executable is missing: {path}")
    go_tpc_hash = sha256_file(Path(runtime["go_tpc_binary"]))
    expected_go_tpc_hash = config["tools"]["benchmark"]["go_tpc"]["binary_sha256"]
    if go_tpc_hash != expected_go_tpc_hash:
        raise HarnessError(
            f"Gate U6 go-tpc SHA-256 is {go_tpc_hash}, expected {expected_go_tpc_hash}"
        )
    return {
        "benchmark_component": config["tools"]["benchmark"]["component"],
        "cse_binary_sha256": sha256_file(Path(runtime["cse_binary"])),
        "cse_ctl_binary_sha256": sha256_file(Path(runtime["cse_ctl_binary"])),
        "go_tpc_binary_sha256": go_tpc_hash,
        "go_tpc_source_sha": config["tools"]["benchmark"]["go_tpc"]["source_sha"],
        "go_tpc_version": config["tools"]["benchmark"]["go_tpc"]["version"],
        "pd_binary_sha256": sha256_file(Path(runtime["pd_binary"])),
        "rust_toolchain": config["tools"]["rust_toolchain"],
        "schema_version": "1.0",
        "tiup_version": config["tools"]["tiup_version"],
    }


def command_gate_u6_remote_smoke(args: argparse.Namespace, config: dict[str, Any]) -> None:
    """Runs the isolated Gate U6 topology without loading TPCC data."""
    runtime = config["gate_u6"]["runtime"]
    prefix = f"{gate_u6_unit_prefix(args.run)}-smoke"
    runtime_dir = Path(runtime["root"]) / "smoke" / args.run
    report_dir = Path(config["gate_u6"]["evidence_root"]) / "smoke" / args.run
    pd_unit = f"{prefix}-pd.service"
    bootstrap_unit = f"{prefix}-cse-bootstrap.service"
    active_unit = f"{prefix}-cse-active.service"
    owned_units = [active_unit, bootstrap_unit, pd_unit]
    candidate_addresses = [
        runtime["pd_client_url"].removeprefix("http://"),
        runtime["pd_peer_url"].removeprefix("http://"),
        runtime["cse_grpc_address"],
        runtime["cse_status_address"],
        runtime["sql_address"],
    ]
    candidate_ports = [int(address.rsplit(":", 1)[1]) for address in candidate_addresses]

    if runtime_dir.exists() or report_dir.exists():
        raise HarnessError("Gate U6 smoke runtime and report directories must be new")
    competing = [
        process
        for process in process_inventory()
        if process["command"] in {"cargo", "clippy-driver", "rustc"}
    ]
    if competing:
        raise HarnessError("Gate U6 smoke refuses to overlap a Cargo, rustc, or clippy process")
    conflicts = reserved_port_owners(candidate_ports)
    if conflicts:
        raise HarnessError(f"Gate U6 smoke candidate ports are occupied: {json.dumps(conflicts)}")

    runtime_dir.mkdir(parents=True, mode=0o755)
    report_dir.mkdir(parents=True, mode=0o755)
    atomic_write_bytes(runtime_dir / "pd.toml", render_gate_u6_pd_config(config, runtime_dir))
    atomic_write_bytes(
        runtime_dir / "cse-bootstrap.toml",
        render_gate_u6_cse_config(config, runtime_dir, embedded_sql=False),
    )
    report: dict[str, Any] = {
        "candidate_ports": candidate_ports,
        "run_id": args.run,
        "schema_version": "1.0",
        "topology": config["gate_u6"]["topology"],
    }
    materialized_configs: dict[str, Any] = {}
    pd_pid = 0
    cse_pid = 0
    owned_pids: set[int] = set()
    cleanup_errors: list[str] = []
    failure: BaseException | None = None
    try:
        bootstrap_config = runtime_dir / "cse-bootstrap.materialized.toml"
        materialized_configs["bootstrap"] = materialize_gate_u6_config(
            config, runtime_dir / "cse-bootstrap.toml", bootstrap_config
        )
        require_success(
            run_command(
                [
                    "systemctl",
                    "--user",
                    "set-property",
                    "--runtime",
                    config["resource_policy"]["systemd_slice"],
                    f"MemoryMax={config['resource_policy']['memory_max_bytes']}",
                    f"CPUQuota={runtime['cpu_quota_percent']}%",
                ],
                timeout=30,
            ),
            "configure Gate U6 smoke resource slice",
        )

        pd_name = f"{prefix}-pd"
        pd_pid = start_gate_u6_service(
            config,
            pd_unit,
            runtime_dir,
            [
                runtime["pd_binary"],
                f"--name={pd_name}",
                f"--data-dir={runtime_dir / 'pd-data'}",
                f"--client-urls={runtime['pd_client_url']}",
                f"--advertise-client-urls={runtime['pd_client_url']}",
                f"--peer-urls={runtime['pd_peer_url']}",
                f"--advertise-peer-urls={runtime['pd_peer_url']}",
                f"--initial-cluster={pd_name}={runtime['pd_peer_url']}",
                f"--config={runtime_dir / 'pd.toml'}",
                f"--log-file={runtime_dir / 'pd.log'}",
            ],
        )
        owned_pids.add(pd_pid)
        wait_for_http_json(
            f"{runtime['pd_client_url']}/pd/api/v1/status", runtime["startup_deadline_seconds"]
        )

        cse_pid = start_gate_u6_service(
            config,
            bootstrap_unit,
            runtime_dir,
            [
                runtime["cse_binary"],
                "--config",
                str(bootstrap_config),
                "--log-file",
                str(runtime_dir / "cse-bootstrap.log"),
            ],
        )
        owned_pids.add(cse_pid)
        wait_for_local_tcp(runtime["cse_grpc_address"], True, runtime["startup_deadline_seconds"])
        http_json(
            f"{runtime['pd_client_url']}/pd/api/v2/keyspaces/id",
            method="POST",
            payload=gate_u6_keyspace_create_payload(config),
            timeout=runtime["startup_deadline_seconds"],
        )
        region = wait_for_gate_u6_region(config)
        region_id = region["id"]
        atomic_write_json(
            report_dir / "keyspace-region.json",
            {"keyspace_id": runtime["keyspace_id"], "region": region, "schema_version": "1.0"},
        )
        created = run_gate_u6_json_command(
            report_dir,
            "table-group-create",
            gate_u6_cse_ctl_arguments(
                config,
                "create",
                region_id=region_id,
                operation_token_hex=os.urandom(32).hex(),
            ),
            timeout=runtime["startup_deadline_seconds"],
        )
        table_group_id = created.get("identity", {}).get("table_group_id")
        if not isinstance(table_group_id, int) or table_group_id <= 0:
            raise HarnessError("Gate U6 smoke create returned no Table Group ID")

        stop_gate_u6_unit(bootstrap_unit)
        wait_for_local_tcp(runtime["cse_grpc_address"], False, runtime["startup_deadline_seconds"])
        wait_for_local_tcp(runtime["cse_status_address"], False, runtime["startup_deadline_seconds"])
        atomic_write_bytes(
            runtime_dir / "cse.toml",
            render_gate_u6_cse_config(
                config, runtime_dir, embedded_sql=True, region_id=region_id
            ),
        )
        active_config = runtime_dir / "cse.materialized.toml"
        materialized_configs["active"] = materialize_gate_u6_config(
            config, runtime_dir / "cse.toml", active_config
        )
        cse_pid = start_gate_u6_service(
            config,
            active_unit,
            runtime_dir,
            [
                runtime["cse_binary"],
                "--config",
                str(active_config),
                "--log-file",
                str(runtime_dir / "cse.log"),
            ],
        )
        owned_pids.add(cse_pid)
        wait_for_local_tcp(runtime["cse_grpc_address"], True, runtime["startup_deadline_seconds"])
        wait_for_local_tcp(runtime["cse_status_address"], True, runtime["startup_deadline_seconds"])
        wait_for_local_tcp(runtime["sql_address"], True, runtime["startup_deadline_seconds"])
        scrape_gate_u6_metrics(config)
        processes = gate_u6_process_document(pd_pid, cse_pid)
        shown = run_gate_u6_json_command(
            report_dir,
            "table-group-show",
            gate_u6_cse_ctl_arguments(config, "show", table_group_id=table_group_id),
            timeout=runtime["startup_deadline_seconds"],
        )
        inspect_result = run_command(
            [
                "env",
                "LOG_LEVEL=error",
                *gate_u6_cse_ctl_arguments(config, "inspect", table_group_id=table_group_id),
            ],
            timeout=runtime["startup_deadline_seconds"],
        )
        write_local_result_files(report_dir, "table-group-inspect", inspect_result)
        inspected = gate_u6_empty_catalog_inspection_evidence(inspect_result)
        report.update(
            {
                "created": created,
                "inspected": inspected,
                "materialized_configs": materialized_configs,
                "processes": processes["processes"],
                "shown": shown,
                "status": "complete",
            }
        )
    except BaseException as error:
        failure = error
        report.update(
            {
                "error": str(error),
                "materialized_configs": materialized_configs,
                "status": "failed",
            }
        )
    finally:
        for unit in owned_units:
            try:
                stop_gate_u6_unit(unit)
            except BaseException as error:
                cleanup_errors.append(f"{unit}: {error}")
        ports_released = True
        for address in candidate_addresses:
            try:
                wait_for_local_tcp(address, False, 30)
            except BaseException as error:
                ports_released = False
                cleanup_errors.append(f"{address}: {error}")
        remaining = [
            process for process in process_inventory() if process["pid"] in owned_pids
        ]
        cleanup = {
            "complete": not cleanup_errors and not remaining and ports_released,
            "errors": cleanup_errors,
            "owned_processes_remaining": remaining,
            "ports_released": ports_released,
        }
        report["cleanup"] = cleanup
        atomic_write_json(report_dir / "smoke-report.json", report)

    print(json.dumps(report, sort_keys=True))
    if failure is not None:
        raise failure
    if not report["cleanup"]["complete"]:
        raise HarnessError("Gate U6 smoke cleanup is incomplete")


def command_gate_u6_remote_run(args: argparse.Namespace, config: dict[str, Any]) -> None:
    runtime = config["gate_u6"]["runtime"]
    bundle = Path(gate_u6_bundle(config, args.run))
    runtime_dir = Path(runtime["root"]) / args.run
    prefix = gate_u6_unit_prefix(args.run)
    pd_unit = f"{prefix}-pd.service"
    bootstrap_unit = f"{prefix}-cse-bootstrap.service"
    active_unit = f"{prefix}-cse-active.service"
    restarted_unit = f"{prefix}-cse-restarted.service"
    workload_scope_names = {
        "prepare": f"{prefix}-prepare",
        "check": f"{prefix}-check",
        "restart-check": f"{prefix}-restart-check",
    }
    owned_units = [
        *(f"{name}.service" for name in workload_scope_names.values()),
        restarted_unit,
        active_unit,
        bootstrap_unit,
        pd_unit,
    ]
    candidate_ports = [
        int(runtime["pd_client_url"].rsplit(":", 1)[1]),
        int(runtime["pd_peer_url"].rsplit(":", 1)[1]),
        int(runtime["cse_grpc_address"].rsplit(":", 1)[1]),
        int(runtime["cse_status_address"].rsplit(":", 1)[1]),
        int(runtime["sql_address"].rsplit(":", 1)[1]),
    ]

    if bundle.exists() or runtime_dir.exists():
        raise HarnessError("Gate U6 run and runtime directories must be new and immutable")
    competing = [
        process
        for process in process_inventory()
        if process["command"] in {"cargo", "clippy-driver", "rustc"}
    ]
    if competing:
        raise HarnessError("Gate U6 refuses to overlap a Cargo, rustc, or clippy process")
    conflicts = reserved_port_owners(candidate_ports)
    if conflicts:
        raise HarnessError(f"Gate U6 candidate ports are occupied: {json.dumps(conflicts)}")

    bundle.mkdir(parents=True, mode=0o755)
    runtime_dir.mkdir(parents=True, mode=0o755)
    atomic_write_json(bundle / "gate-config.json", config)
    preflight = {
        "candidate_ports": candidate_ports,
        "competing_build_processes": [],
        "cse_environment": gate["cse_environment"],
        "materialized_configs": {},
        "schema_version": "1.0",
        "valid": False,
    }
    source_manifest = gate_u6_source_manifest(config)
    tools = gate_u6_tool_pins(config)
    atomic_write_json(bundle / "source-manifest.json", source_manifest)
    atomic_write_json(bundle / "tool-pins.json", tools)
    atomic_write_bytes(runtime_dir / "pd.toml", render_gate_u6_pd_config(config, runtime_dir))
    atomic_write_bytes(
        runtime_dir / "cse-bootstrap.toml",
        render_gate_u6_cse_config(config, runtime_dir, embedded_sql=False),
    )
    bootstrap_config = runtime_dir / "cse-bootstrap.materialized.toml"
    preflight["materialized_configs"]["bootstrap"] = materialize_gate_u6_config(
        config, runtime_dir / "cse-bootstrap.toml", bootstrap_config
    )
    atomic_write_json(bundle / "preflight.json", preflight)

    configure_slice = run_command(
        [
            "systemctl",
            "--user",
            "set-property",
            "--runtime",
            config["resource_policy"]["systemd_slice"],
            f"MemoryMax={config['resource_policy']['memory_max_bytes']}",
            f"CPUQuota={runtime['cpu_quota_percent']}%",
        ],
        timeout=30,
    )
    require_success(configure_slice, "configure Gate U6 resource slice")
    if int(systemd_show_value(config["resource_policy"]["systemd_slice"], "MemoryMax")) != config[
        "resource_policy"
    ]["memory_max_bytes"]:
        raise HarnessError("Gate U6 systemd slice did not retain the exact memory limit")
    cgroup_before = local_cgroup_memory_events(config)

    pd_pid = 0
    cse_pid = 0
    old_cse_pid = 0
    table_group_id = 0
    region_id = 0
    telemetry: list[dict[str, Any]] = []
    peak_rss = 0
    idle_rss = 0
    cleanup_errors: list[str] = []
    failure: BaseException | None = None
    completed = False
    try:
        pd_name = f"{prefix}-pd"
        pd_pid = start_gate_u6_service(
            config,
            pd_unit,
            runtime_dir,
            [
                runtime["pd_binary"],
                f"--name={pd_name}",
                f"--data-dir={runtime_dir / 'pd-data'}",
                f"--client-urls={runtime['pd_client_url']}",
                f"--advertise-client-urls={runtime['pd_client_url']}",
                f"--peer-urls={runtime['pd_peer_url']}",
                f"--advertise-peer-urls={runtime['pd_peer_url']}",
                f"--initial-cluster={pd_name}={runtime['pd_peer_url']}",
                f"--config={runtime_dir / 'pd.toml'}",
                f"--log-file={runtime_dir / 'pd.log'}",
            ],
        )
        wait_for_http_json(
            f"{runtime['pd_client_url']}/pd/api/v1/status", runtime["startup_deadline_seconds"]
        )

        cse_pid = start_gate_u6_service(
            config,
            bootstrap_unit,
            runtime_dir,
            [
                runtime["cse_binary"],
                "--config",
                str(bootstrap_config),
                "--log-file",
                str(runtime_dir / "cse-bootstrap.log"),
            ],
        )
        wait_for_local_tcp(runtime["cse_grpc_address"], True, runtime["startup_deadline_seconds"])
        http_json(
            f"{runtime['pd_client_url']}/pd/api/v2/keyspaces/id",
            method="POST",
            payload=gate_u6_keyspace_create_payload(config),
            timeout=runtime["startup_deadline_seconds"],
        )
        region = wait_for_gate_u6_region(config)
        region_id = region["id"]
        atomic_write_json(
            bundle / "keyspace-region.json",
            {"keyspace_id": runtime["keyspace_id"], "region": region, "schema_version": "1.0"},
        )

        create = run_gate_u6_json_command(
            bundle,
            "table-group-create",
            gate_u6_cse_ctl_arguments(
                config,
                "create",
                region_id=region_id,
                operation_token_hex=os.urandom(32).hex(),
            ),
            timeout=runtime["startup_deadline_seconds"],
        )
        table_group_id = create.get("identity", {}).get("table_group_id", 0)
        if not isinstance(table_group_id, int) or table_group_id <= 0:
            raise HarnessError("cse-ctl create returned no Table Group ID")
        atomic_write_json(bundle / "table-group-created.json", create)

        stop_gate_u6_unit(bootstrap_unit)
        wait_for_local_tcp(runtime["cse_grpc_address"], False, runtime["startup_deadline_seconds"])
        atomic_write_bytes(
            runtime_dir / "cse.toml",
            render_gate_u6_cse_config(
                config, runtime_dir, embedded_sql=True, region_id=region_id
            ),
        )
        active_config = runtime_dir / "cse.materialized.toml"
        preflight["materialized_configs"]["active"] = materialize_gate_u6_config(
            config, runtime_dir / "cse.toml", active_config
        )
        preflight["valid"] = True
        atomic_write_json(bundle / "preflight.json", preflight)
        cse_pid = start_gate_u6_service(
            config,
            active_unit,
            runtime_dir,
            [
                runtime["cse_binary"],
                "--config",
                str(active_config),
                "--log-file",
                str(runtime_dir / "cse.log"),
            ],
        )
        wait_for_local_tcp(runtime["sql_address"], True, runtime["startup_deadline_seconds"])
        wait_for_local_tcp(
            runtime["cse_status_address"], True, runtime["startup_deadline_seconds"]
        )
        scrape_gate_u6_metrics(config)
        atomic_write_json(bundle / "processes-active.json", gate_u6_process_document(pd_pid, cse_pid))
        idle_sample = process_sample({"command": "tikv-server", "pid": cse_pid})
        if idle_sample is None:
            raise HarnessError("cannot sample idle CSE RSS")
        idle_rss = idle_sample.get("status", {}).get("VmRSS", 0)
        if idle_rss <= 0:
            raise HarnessError("idle CSE RSS is unavailable")

        prepare_metrics_before = scrape_gate_u6_metrics(config)
        prepare_result, workload_processes, samples, observed_peak = run_gate_u6_workload(
            config,
            runtime_dir,
            bundle,
            "prepare",
            "prepare",
            config["gate_u6"]["prepare_deadline_seconds"],
            workload_scope_names["prepare"],
            pd_pid,
            cse_pid,
        )
        telemetry.extend(samples)
        peak_rss = max(peak_rss, observed_peak)
        atomic_write_json(bundle / "processes-workload.json", workload_processes)
        require_success(prepare_result, "Gate U6 TPCC prepare")
        automatic_checks = parse_tpcc_check_output(
            prepare_result.stdout + "\n" + prepare_result.stderr
        )
        if not automatic_checks["valid"]:
            raise HarnessError("Gate U6 automatic prepare checks are incomplete or invalid")
        prepare_metrics_after = scrape_gate_u6_metrics(config)

        check_result, _, samples, observed_peak = run_gate_u6_workload(
            config,
            runtime_dir,
            bundle,
            "check",
            "check",
            config["gate_u6"]["check_deadline_seconds"],
            workload_scope_names["check"],
            pd_pid,
            cse_pid,
        )
        telemetry.extend(samples)
        peak_rss = max(peak_rss, observed_peak)
        require_success(check_result, "Gate U6 standalone TPCC check")
        standalone_checks = parse_tpcc_check_output(check_result.stdout + "\n" + check_result.stderr)
        if not standalone_checks["valid"]:
            raise HarnessError("Gate U6 standalone check is incomplete or invalid")
        check_metrics_after = scrape_gate_u6_metrics(config)

        authority_before = run_gate_u6_json_command(
            bundle,
            "table-group-show-before",
            gate_u6_cse_ctl_arguments(config, "show", table_group_id=table_group_id),
            timeout=runtime["startup_deadline_seconds"],
        )
        inspection_before, samples, observed_peak = run_gate_u6_monitored_json_command(
            bundle,
            "table-group-inspect-before",
            gate_u6_cse_ctl_arguments(config, "inspect", table_group_id=table_group_id),
            timeout=runtime["inspection_deadline_seconds"],
            cse_pid=cse_pid,
        )
        telemetry.extend(samples)
        peak_rss = max(peak_rss, observed_peak)
        atomic_write_json(bundle / "authority-before-restart.json", authority_before)
        atomic_write_json(bundle / "inspection-before-restart.json", inspection_before)

        old_cse_pid = cse_pid
        restart_started = time.monotonic()
        stop_gate_u6_unit(active_unit)
        wait_for_local_tcp(runtime["sql_address"], False, runtime["restart_deadline_seconds"])
        cse_pid = start_gate_u6_service(
            config,
            restarted_unit,
            runtime_dir,
            [
                runtime["cse_binary"],
                "--config",
                str(active_config),
                "--log-file",
                str(runtime_dir / "cse-restarted.log"),
            ],
        )
        wait_for_local_tcp(runtime["sql_address"], True, runtime["restart_deadline_seconds"])
        wait_for_local_tcp(
            runtime["cse_status_address"], True, runtime["restart_deadline_seconds"]
        )
        scrape_gate_u6_metrics(config)
        recovery_seconds = time.monotonic() - restart_started
        atomic_write_json(bundle / "processes-restarted.json", gate_u6_process_document(pd_pid, cse_pid))
        restart_metrics_before = scrape_gate_u6_metrics(config)

        restart_check_result, _, samples, observed_peak = run_gate_u6_workload(
            config,
            runtime_dir,
            bundle,
            "restart-check",
            "check",
            config["gate_u6"]["check_deadline_seconds"],
            workload_scope_names["restart-check"],
            pd_pid,
            cse_pid,
        )
        telemetry.extend(samples)
        peak_rss = max(peak_rss, observed_peak)
        require_success(restart_check_result, "Gate U6 post-restart TPCC check")
        restart_checks = parse_tpcc_check_output(
            restart_check_result.stdout + "\n" + restart_check_result.stderr
        )
        if not restart_checks["valid"]:
            raise HarnessError("Gate U6 post-restart check is incomplete or invalid")
        restart_metrics_after = scrape_gate_u6_metrics(config)

        authority_after = run_gate_u6_json_command(
            bundle,
            "table-group-show-after",
            gate_u6_cse_ctl_arguments(config, "show", table_group_id=table_group_id),
            timeout=runtime["startup_deadline_seconds"],
        )
        inspection_after, samples, observed_peak = run_gate_u6_monitored_json_command(
            bundle,
            "table-group-inspect-after",
            gate_u6_cse_ctl_arguments(config, "inspect", table_group_id=table_group_id),
            timeout=runtime["inspection_deadline_seconds"],
            cse_pid=cse_pid,
        )
        telemetry.extend(samples)
        peak_rss = max(peak_rss, observed_peak)
        atomic_write_json(bundle / "authority-after-restart.json", authority_after)
        atomic_write_json(bundle / "inspection-after-restart.json", inspection_after)
        atomic_write_json(
            bundle / "check-results.json",
            {
                "after_restart": restart_checks,
                "automatic": automatic_checks,
                "schema_version": "1.0",
                "standalone": standalone_checks,
            },
        )
        prepare_epoch = gate_u6_prepare_epoch(
            prepare_metrics_before, prepare_metrics_after, inspection_before
        )
        atomic_write_json(
            bundle / "counter-evidence.json",
            {
                "after_restart_check": gate_u6_metric_epoch(
                    restart_metrics_before, restart_metrics_after
                ),
                "prepare": prepare_epoch,
                "schema_version": "1.0",
                "standalone_check": gate_u6_metric_epoch(
                    prepare_metrics_after, check_metrics_after
                ),
            },
        )
        capacity_admits = prometheus_counter_delta(
            prepare_metrics_before,
            prepare_metrics_after,
            "tikv_rfstore_table_group_capacity_decision_total",
            decision="admit",
            dimension="none",
        )
        cgroup_after = local_cgroup_memory_events(config)
        cgroup_delta = cgroup_memory_event_delta(cgroup_before, cgroup_after)
        peak_rss = max(peak_rss, idle_rss)
        atomic_write_json(
            bundle / "resource-evidence.json",
            {
                "capacity": {"admitted": capacity_admits > 0, "state": "fresh"},
                "cgroup": {
                    "events_after": cgroup_after["events"],
                    "events_before": cgroup_before["events"],
                    "events_delta": cgroup_delta,
                    "memory_max_bytes": config["resource_policy"]["memory_max_bytes"],
                },
                "rss": {
                    "idle_bytes": idle_rss,
                    "increment_bytes": peak_rss - idle_rss,
                    "stress_peak_bytes": peak_rss,
                },
                "schema_version": "1.0",
                "sql_retained_memory": {
                    "budget_bytes": config["gate_u6"]["sql_retained_memory_budget_bytes"],
                    "evidence": "validated_config_bounds",
                },
                "stress": {"batch_rows": 1024, "completed": True, "threads": 16},
                "telemetry_samples": len(telemetry),
            },
        )
        with (bundle / "telemetry.jsonl").open("wb") as destination:
            for sample in telemetry:
                destination.write(canonical_json_bytes(sample))
        atomic_write_json(
            bundle / "restart-manifest.json",
            {
                "catalog_recovered": True,
                "exit_code": 0,
                "graceful_stop": True,
                "listener_ready": True,
                "new_pid": cse_pid,
                "old_pid": old_cse_pid,
                "recovery_seconds": recovery_seconds,
                "same_binary_sha256": True,
                "same_data_directory": True,
                "schema_version": "1.0",
            },
        )
        completed = True
    except BaseException as error:
        failure = error
    finally:
        for unit in owned_units:
            try:
                stop_gate_u6_unit(unit)
            except BaseException as error:
                cleanup_errors.append(f"{unit}: {error}")
        ports_released = True
        for address in (
            runtime["sql_address"],
            runtime["cse_status_address"],
            runtime["cse_grpc_address"],
            runtime["pd_client_url"].removeprefix("http://"),
            runtime["pd_peer_url"].removeprefix("http://"),
        ):
            try:
                wait_for_local_tcp(address, False, 30)
            except BaseException as error:
                ports_released = False
                cleanup_errors.append(f"{address}: {error}")
        owned_pids = {pid for pid in (pd_pid, cse_pid, old_cse_pid) if pid > 0}
        remaining = [
            {**process, "owned": True}
            for process in process_inventory()
            if process["pid"] in owned_pids
        ]
        atomic_write_json(
            bundle / "processes-cleanup.json",
            {"processes": remaining, "schema_version": "1.0"},
        )
        cleanup = {
            "collectors_stopped": True,
            "complete": not cleanup_errors and not remaining and ports_released,
            "errors": cleanup_errors,
            "owned_processes_remaining": len(remaining),
            "ports_released": ports_released,
            "schema_version": "1.0",
        }
        atomic_write_json(bundle / "cleanup-manifest.json", cleanup)

    if failure is not None:
        atomic_write_json(
            bundle / "run-manifest.json",
            {
                "config_sha256": sha256_json(config),
                "error": str(failure),
                "run_id": args.run,
                "schema_version": "1.0",
                "source_manifest_sha256": sha256_json(source_manifest),
                "status": "failed",
                "threads": 16,
                "tool_pins_sha256": sha256_json(tools),
                "topology": config["gate_u6"]["topology"],
                "warehouses": 100,
            },
        )
        raise failure
    if not completed or cleanup_errors:
        raise HarnessError(f"Gate U6 cleanup failed: {cleanup_errors}")

    atomic_write_json(
        bundle / "run-manifest.json",
        {
            "config_sha256": sha256_json(config),
            "run_id": args.run,
            "schema_version": "1.0",
            "source_manifest_sha256": sha256_json(source_manifest),
            "status": "complete",
            "threads": 16,
            "tool_pins_sha256": sha256_json(tools),
            "topology": config["gate_u6"]["topology"],
            "warehouses": 100,
        },
    )
    atomic_write_json(bundle / "bundle-index.json", build_bundle_index(bundle))
    issues = gate_u6_bundle_validation_issues(bundle, config)
    if issues:
        (bundle / "bundle-index.json").unlink(missing_ok=True)
        raise HarnessError(f"Gate U6 generated invalid evidence: {json.dumps(issues, sort_keys=True)}")
    print(json.dumps(read_json(bundle / "bundle-index.json"), sort_keys=True))


def _command_gate_u7_remote_run(args: argparse.Namespace, config: dict[str, Any]) -> None:
    gate = config["gate_u7"]
    runtime = gate["runtime"]
    profile = gate_u7_profile(config, args.profile)
    compatible = gate_u7_gate_u6_compat_config(config)
    bundle = Path(gate_u7_bundle(config, args.run))
    runtime_dir = Path(runtime["root"]) / args.run
    prefix = gate_u7_unit_prefix(args.run)
    pd_unit = f"{prefix}-pd.service"
    bootstrap_unit = f"{prefix}-cse-bootstrap.service"
    active_unit = f"{prefix}-cse-active.service"
    lease_refreshed_unit = f"{prefix}-cse-lease-refreshed.service"
    restarted_unit = f"{prefix}-cse-restarted.service"
    command_names = (
        "prepare",
        "precheck",
        "warmup",
        "benchmark",
        "postcheck",
        "restart-check",
    )
    workload_scope_names = {name: f"{prefix}-{name}" for name in command_names}
    owned_units = [
        *(f"{name}.service" for name in workload_scope_names.values()),
        restarted_unit,
        lease_refreshed_unit,
        active_unit,
        bootstrap_unit,
        pd_unit,
    ]
    candidate_ports = [
        int(runtime["pd_client_url"].rsplit(":", 1)[1]),
        int(runtime["pd_peer_url"].rsplit(":", 1)[1]),
        int(runtime["cse_grpc_address"].rsplit(":", 1)[1]),
        int(runtime["cse_status_address"].rsplit(":", 1)[1]),
        int(runtime["sql_address"].rsplit(":", 1)[1]),
    ]

    if bundle.exists() or runtime_dir.exists():
        raise HarnessError("Gate U7 run and runtime directories must be new and immutable")
    competing = [
        process
        for process in process_inventory()
        if process["command"] in {"cargo", "clippy-driver", "rustc"}
    ]
    if competing:
        raise HarnessError("Gate U7 refuses to overlap a Cargo, rustc, or clippy process")
    conflicts = reserved_port_owners(candidate_ports)
    if conflicts:
        raise HarnessError(f"Gate U7 candidate ports are occupied: {json.dumps(conflicts)}")

    bundle.mkdir(parents=True, mode=0o755)
    runtime_dir.mkdir(parents=True, mode=0o755)
    atomic_write_json(bundle / "gate-config.json", config)
    preflight = {
        "candidate_ports": candidate_ports,
        "competing_build_processes": [],
        "cse_environment": gate["cse_environment"],
        "materialized_configs": {},
        "schema_version": "1.0",
        "valid": False,
    }
    source_manifest = gate_u7_source_manifest(config)
    tools = gate_u6_tool_pins(compatible)
    atomic_write_json(bundle / "source-manifest.json", source_manifest)
    atomic_write_json(bundle / "tool-pins.json", tools)
    atomic_write_bytes(
        runtime_dir / "pd.toml", render_gate_u6_pd_config(compatible, runtime_dir)
    )
    atomic_write_bytes(
        runtime_dir / "cse-bootstrap.toml",
        render_gate_u6_cse_config(compatible, runtime_dir, embedded_sql=False),
    )
    bootstrap_config = runtime_dir / "cse-bootstrap.materialized.toml"
    preflight["materialized_configs"]["bootstrap"] = materialize_gate_u6_config(
        compatible, runtime_dir / "cse-bootstrap.toml", bootstrap_config
    )
    atomic_write_json(bundle / "preflight.json", preflight)

    configure_slice = run_command(
        [
            "systemctl",
            "--user",
            "set-property",
            "--runtime",
            config["resource_policy"]["systemd_slice"],
            f"MemoryMax={config['resource_policy']['memory_max_bytes']}",
            f"CPUQuota={runtime['cpu_quota_percent']}%",
        ],
        timeout=30,
    )
    require_success(configure_slice, "configure Gate U7 resource slice")
    if int(systemd_show_value(config["resource_policy"]["systemd_slice"], "MemoryMax")) != config[
        "resource_policy"
    ]["memory_max_bytes"]:
        raise HarnessError("Gate U7 systemd slice did not retain the exact memory limit")
    cgroup_before = local_cgroup_memory_events(compatible)

    pd_pid = 0
    cse_pid = 0
    current_cse_unit = active_unit
    old_cse_pid = 0
    cse_pids: set[int] = set()
    table_group_id = 0
    region_id = 0
    telemetry: list[dict[str, Any]] = []
    workload_pids: set[int] = set()
    peak_rss = 0
    idle_rss = 0
    cleanup_errors: list[str] = []
    failure: BaseException | None = None
    completed = False

    def run_workload(
        name: str,
        operation: str,
        deadline_seconds: int,
        duration_seconds: int | None = None,
        *,
        check_all: bool = False,
    ) -> tuple[CommandResult, dict[tuple[str, tuple[tuple[str, str], ...]], float], dict[tuple[str, tuple[tuple[str, str], ...]], float]]:
        nonlocal peak_rss
        before = scrape_gate_u6_metrics(compatible)
        result, processes, samples, observed_peak = run_gate_u7_workload(
            config,
            runtime_dir,
            bundle,
            name,
            operation,
            deadline_seconds,
            workload_scope_names[name],
            pd_pid,
            cse_pid,
            duration_seconds,
            check_all=check_all,
        )
        telemetry.extend(samples)
        peak_rss = max(peak_rss, observed_peak)
        for process in processes["processes"]:
            if process.get("command") == "go-tpc" and isinstance(process.get("pid"), int):
                workload_pids.add(process["pid"])
        atomic_write_json(bundle / f"processes-{name}.json", processes)
        require_success(result, f"Gate U7 {name}")
        workload_errors = parse_tpcc_output(result.stdout + "\n" + result.stderr)["error_lines"]
        if workload_errors:
            raise HarnessError(f"Gate U7 {name} emitted workload errors: {workload_errors!r}")
        go_tpc_processes = [
            process for process in processes["processes"] if process.get("command") == "go-tpc"
        ]
        if len(go_tpc_processes) != 1:
            raise HarnessError(
                f"Gate U7 {name} exposed {len(go_tpc_processes)} owned go-tpc processes"
            )
        after = scrape_gate_u6_metrics(compatible)
        return result, before, after

    try:
        pd_name = f"{prefix}-pd"
        pd_pid = start_gate_u6_service(
            compatible,
            pd_unit,
            runtime_dir,
            [
                runtime["pd_binary"],
                f"--name={pd_name}",
                f"--data-dir={runtime_dir / 'pd-data'}",
                f"--client-urls={runtime['pd_client_url']}",
                f"--advertise-client-urls={runtime['pd_client_url']}",
                f"--peer-urls={runtime['pd_peer_url']}",
                f"--advertise-peer-urls={runtime['pd_peer_url']}",
                f"--initial-cluster={pd_name}={runtime['pd_peer_url']}",
                f"--config={runtime_dir / 'pd.toml'}",
                f"--log-file={runtime_dir / 'pd.log'}",
            ],
        )
        wait_for_http_json(
            f"{runtime['pd_client_url']}/pd/api/v1/status", runtime["startup_deadline_seconds"]
        )

        cse_pid = start_gate_u6_service(
            compatible,
            bootstrap_unit,
            runtime_dir,
            [
                runtime["cse_binary"],
                "--config",
                str(bootstrap_config),
                "--log-file",
                str(runtime_dir / "cse-bootstrap.log"),
            ],
            environment=gate["cse_environment"],
        )
        cse_pids.add(cse_pid)
        wait_for_local_tcp(runtime["cse_grpc_address"], True, runtime["startup_deadline_seconds"])
        http_json(
            f"{runtime['pd_client_url']}/pd/api/v2/keyspaces/id",
            method="POST",
            payload=gate_u6_keyspace_create_payload(compatible),
            timeout=runtime["startup_deadline_seconds"],
        )
        region = wait_for_gate_u6_region(compatible)
        region_id = region["id"]
        atomic_write_json(
            bundle / "keyspace-region.json",
            {"keyspace_id": runtime["keyspace_id"], "region": region, "schema_version": "1.0"},
        )

        create = run_gate_u6_json_command(
            bundle,
            "table-group-create",
            gate_u6_cse_ctl_arguments(
                compatible,
                "create",
                region_id=region_id,
                operation_token_hex=os.urandom(32).hex(),
            ),
            timeout=runtime["startup_deadline_seconds"],
        )
        table_group_id = create.get("identity", {}).get("table_group_id", 0)
        if not isinstance(table_group_id, int) or table_group_id <= 0:
            raise HarnessError("cse-ctl create returned no Table Group ID")
        atomic_write_json(bundle / "table-group-created.json", create)

        stop_gate_u6_unit(bootstrap_unit)
        wait_for_local_tcp(runtime["cse_grpc_address"], False, runtime["startup_deadline_seconds"])
        atomic_write_bytes(
            runtime_dir / "cse.toml",
            render_gate_u6_cse_config(
                compatible, runtime_dir, embedded_sql=True, region_id=region_id
            ),
        )
        active_config = runtime_dir / "cse.materialized.toml"
        preflight["materialized_configs"]["active"] = materialize_gate_u6_config(
            compatible, runtime_dir / "cse.toml", active_config
        )
        preflight["valid"] = True
        atomic_write_json(bundle / "preflight.json", preflight)
        cse_pid = start_gate_u6_service(
            compatible,
            active_unit,
            runtime_dir,
            [
                runtime["cse_binary"],
                "--config",
                str(active_config),
                "--log-file",
                str(runtime_dir / "cse.log"),
            ],
            environment=gate["cse_environment"],
        )
        cse_pids.add(cse_pid)
        wait_for_local_tcp(runtime["sql_address"], True, runtime["startup_deadline_seconds"])
        wait_for_local_tcp(runtime["cse_status_address"], True, runtime["startup_deadline_seconds"])
        scrape_gate_u6_metrics(compatible)
        atomic_write_json(
            bundle / "processes-active.json",
            gate_u7_process_document(config, pd_pid, cse_pid),
        )
        idle_sample = process_sample({"command": "tikv-server", "pid": cse_pid})
        if idle_sample is None:
            raise HarnessError("cannot sample idle CSE RSS")
        idle_rss = idle_sample.get("status", {}).get("VmRSS", 0)
        if idle_rss <= 0:
            raise HarnessError("idle CSE RSS is unavailable")

        prepare_result, prepare_metrics_before, prepare_metrics_after = run_workload(
            "prepare", "prepare", gate["prepare_deadline_seconds"]
        )
        automatic_checks = parse_tpcc_check_output(
            prepare_result.stdout + "\n" + prepare_result.stderr
        )
        if not automatic_checks["valid"]:
            raise HarnessError("Gate U7 automatic prepare checks are incomplete or invalid")

        inspection_after_prepare, samples, observed_peak = run_gate_u6_monitored_json_command(
            bundle,
            "table-group-inspect-after-prepare",
            gate_u6_cse_ctl_arguments(compatible, "inspect", table_group_id=table_group_id),
            timeout=runtime["inspection_deadline_seconds"],
            cse_pid=cse_pid,
        )
        telemetry.extend(samples)
        peak_rss = max(peak_rss, observed_peak)
        atomic_write_json(bundle / "inspection-after-prepare.json", inspection_after_prepare)

        lease_refresh_old_pid = cse_pid
        lease_refresh_started = time.monotonic()
        stop_gate_u6_unit(current_cse_unit)
        wait_for_local_tcp(runtime["sql_address"], False, runtime["restart_deadline_seconds"])
        cse_pid = start_gate_u6_service(
            compatible,
            lease_refreshed_unit,
            runtime_dir,
            [
                runtime["cse_binary"],
                "--config",
                str(active_config),
                "--log-file",
                str(runtime_dir / "cse-lease-refreshed.log"),
            ],
            environment=gate["cse_environment"],
        )
        cse_pids.add(cse_pid)
        current_cse_unit = lease_refreshed_unit
        wait_for_local_tcp(runtime["sql_address"], True, runtime["restart_deadline_seconds"])
        wait_for_local_tcp(runtime["cse_status_address"], True, runtime["restart_deadline_seconds"])
        scrape_gate_u6_metrics(compatible)
        lease_refresh_recovery_seconds = time.monotonic() - lease_refresh_started
        lease_refresh_sample = process_sample({"command": "tikv-server", "pid": cse_pid})
        if lease_refresh_sample is None:
            raise HarnessError("cannot sample lease-refreshed CSE RSS")
        peak_rss = max(peak_rss, lease_refresh_sample.get("status", {}).get("VmRSS", 0))
        telemetry.append(
            {
                "cse": lease_refresh_sample,
                "elapsed_seconds": lease_refresh_recovery_seconds,
                "go_tpc_pids": [],
                "phase": "lease-refresh",
                "timestamp": utc_now(),
            }
        )
        atomic_write_json(
            bundle / "processes-lease-refreshed.json",
            gate_u7_process_document(config, pd_pid, cse_pid),
        )
        atomic_write_json(
            bundle / "lease-refresh-manifest.json",
            {
                "catalog_recovered": True,
                "exit_code": 0,
                "graceful_stop": True,
                "listener_ready": True,
                "new_pid": cse_pid,
                "old_pid": lease_refresh_old_pid,
                "reason": "post_inspection_timestamp_lease_refresh",
                "recovery_seconds": lease_refresh_recovery_seconds,
                "same_binary_sha256": True,
                "same_data_directory": True,
                "schema_version": "1.0",
            },
        )

        precheck_result, precheck_metrics_before, precheck_metrics_after = run_workload(
            "precheck", "check", gate["check_deadline_seconds"], check_all=True
        )
        precheck = parse_tpcc_check_output(precheck_result.stdout + "\n" + precheck_result.stderr)
        if not precheck["valid"]:
            raise HarnessError("Gate U7 pre-run check is incomplete or invalid")

        warmup_result, warmup_metrics_before, warmup_metrics_after = run_workload(
            "warmup",
            "run",
            profile["warmup_seconds"] + gate["run_deadline_grace_seconds"],
            profile["warmup_seconds"],
        )
        warmup_summary = gate_u7_workload_summary(warmup_result)

        benchmark_result, benchmark_metrics_before, benchmark_metrics_after = run_workload(
            "benchmark",
            "run",
            profile["measured_seconds"] + gate["run_deadline_grace_seconds"],
            profile["measured_seconds"],
        )
        benchmark_summary = gate_u7_workload_summary(benchmark_result)

        postcheck_result, postcheck_metrics_before, postcheck_metrics_after = run_workload(
            "postcheck", "check", gate["check_deadline_seconds"]
        )
        postcheck = parse_tpcc_check_output(
            postcheck_result.stdout + "\n" + postcheck_result.stderr,
            expected_plans=TPCC_DEFAULT_CHECK_PLANS,
        )
        if not postcheck["valid"]:
            raise HarnessError("Gate U7 post-run check is incomplete or invalid")

        authority_before = run_gate_u6_json_command(
            bundle,
            "table-group-show-before",
            gate_u6_cse_ctl_arguments(compatible, "show", table_group_id=table_group_id),
            timeout=runtime["startup_deadline_seconds"],
        )
        inspection_before, samples, observed_peak = run_gate_u6_monitored_json_command(
            bundle,
            "table-group-inspect-before",
            gate_u6_cse_ctl_arguments(compatible, "inspect", table_group_id=table_group_id),
            timeout=runtime["inspection_deadline_seconds"],
            cse_pid=cse_pid,
        )
        telemetry.extend(samples)
        peak_rss = max(peak_rss, observed_peak)
        atomic_write_json(bundle / "authority-before-restart.json", authority_before)
        atomic_write_json(bundle / "inspection-before-restart.json", inspection_before)

        old_cse_pid = cse_pid
        restart_started = time.monotonic()
        stop_gate_u6_unit(current_cse_unit)
        wait_for_local_tcp(runtime["sql_address"], False, runtime["restart_deadline_seconds"])
        cse_pid = start_gate_u6_service(
            compatible,
            restarted_unit,
            runtime_dir,
            [
                runtime["cse_binary"],
                "--config",
                str(active_config),
                "--log-file",
                str(runtime_dir / "cse-restarted.log"),
            ],
            environment=gate["cse_environment"],
        )
        cse_pids.add(cse_pid)
        wait_for_local_tcp(runtime["sql_address"], True, runtime["restart_deadline_seconds"])
        wait_for_local_tcp(runtime["cse_status_address"], True, runtime["restart_deadline_seconds"])
        scrape_gate_u6_metrics(compatible)
        recovery_seconds = time.monotonic() - restart_started
        atomic_write_json(
            bundle / "processes-restarted.json",
            gate_u7_process_document(config, pd_pid, cse_pid),
        )

        restart_result, restart_metrics_before, restart_metrics_after = run_workload(
            "restart-check", "check", gate["check_deadline_seconds"]
        )
        restart_check = parse_tpcc_check_output(
            restart_result.stdout + "\n" + restart_result.stderr,
            expected_plans=TPCC_DEFAULT_CHECK_PLANS,
        )
        if not restart_check["valid"]:
            raise HarnessError("Gate U7 post-restart check is incomplete or invalid")

        authority_after = run_gate_u6_json_command(
            bundle,
            "table-group-show-after",
            gate_u6_cse_ctl_arguments(compatible, "show", table_group_id=table_group_id),
            timeout=runtime["startup_deadline_seconds"],
        )
        inspection_after, samples, observed_peak = run_gate_u6_monitored_json_command(
            bundle,
            "table-group-inspect-after",
            gate_u6_cse_ctl_arguments(compatible, "inspect", table_group_id=table_group_id),
            timeout=runtime["inspection_deadline_seconds"],
            cse_pid=cse_pid,
        )
        telemetry.extend(samples)
        peak_rss = max(peak_rss, observed_peak)
        atomic_write_json(bundle / "authority-after-restart.json", authority_after)
        atomic_write_json(bundle / "inspection-after-restart.json", inspection_after)

        atomic_write_json(
            bundle / "check-results.json",
            {
                "after_restart": restart_check,
                "automatic": automatic_checks,
                "post_run": postcheck,
                "pre_run": precheck,
                "schema_version": "1.0",
            },
        )
        atomic_write_json(
            bundle / "workload-results.json",
            {
                "benchmark": benchmark_summary,
                "profile": args.profile,
                "schema_version": "1.0",
                "warmup": warmup_summary,
            },
        )
        atomic_write_json(
            bundle / "counter-evidence.json",
            {
                "after_restart_check": gate_u6_metric_epoch(
                    restart_metrics_before, restart_metrics_after
                ),
                "benchmark": gate_u7_metric_epoch(
                    benchmark_metrics_before, benchmark_metrics_after
                ),
                "post_run_check": gate_u6_metric_epoch(
                    postcheck_metrics_before, postcheck_metrics_after
                ),
                "pre_run_check": gate_u6_metric_epoch(
                    precheck_metrics_before, precheck_metrics_after
                ),
                "prepare": gate_u6_prepare_epoch(
                    prepare_metrics_before, prepare_metrics_after, inspection_after_prepare
                ),
                "schema_version": "1.0",
                "warmup": gate_u7_metric_epoch(warmup_metrics_before, warmup_metrics_after),
            },
        )

        capacity_admits = prometheus_counter_delta(
            prepare_metrics_before,
            prepare_metrics_after,
            "tikv_rfstore_table_group_capacity_decision_total",
            decision="admit",
            dimension="none",
        )
        cgroup_after = local_cgroup_memory_events(compatible)
        cgroup_delta = cgroup_memory_event_delta(cgroup_before, cgroup_after)
        peak_rss = max(peak_rss, idle_rss)
        atomic_write_json(
            bundle / "resource-evidence.json",
            {
                "capacity": {"admitted": capacity_admits > 0, "state": "fresh"},
                "cgroup": {
                    "events_after": cgroup_after["events"],
                    "events_before": cgroup_before["events"],
                    "events_delta": cgroup_delta,
                    "memory_max_bytes": config["resource_policy"]["memory_max_bytes"],
                },
                "rss": {
                    "idle_bytes": idle_rss,
                    "increment_bytes": peak_rss - idle_rss,
                    "stress_peak_bytes": peak_rss,
                },
                "schema_version": "1.0",
                "sql_retained_memory": {
                    "budget_bytes": gate["sql_retained_memory_budget_bytes"],
                    "evidence": "validated_config_bounds",
                },
                "stress": {"batch_rows": 1024, "completed": True, "threads": 16},
                "telemetry_samples": len(telemetry),
            },
        )
        with (bundle / "telemetry.jsonl").open("wb") as destination:
            for sample in telemetry:
                destination.write(canonical_json_bytes(sample))
        atomic_write_json(
            bundle / "restart-manifest.json",
            {
                "catalog_recovered": True,
                "exit_code": 0,
                "graceful_stop": True,
                "listener_ready": True,
                "new_pid": cse_pid,
                "old_pid": old_cse_pid,
                "recovery_seconds": recovery_seconds,
                "same_binary_sha256": True,
                "same_data_directory": True,
                "schema_version": "1.0",
            },
        )
        completed = True
    except BaseException as error:
        failure = error
    finally:
        for unit in owned_units:
            try:
                stop_gate_u6_unit(unit)
            except BaseException as error:
                cleanup_errors.append(f"{unit}: {error}")
        ports_released = True
        for address in (
            runtime["sql_address"],
            runtime["cse_status_address"],
            runtime["cse_grpc_address"],
            runtime["pd_client_url"].removeprefix("http://"),
            runtime["pd_peer_url"].removeprefix("http://"),
        ):
            try:
                wait_for_local_tcp(address, False, 30)
            except BaseException as error:
                ports_released = False
                cleanup_errors.append(f"{address}: {error}")
        owned_pids = {pid for pid in (pd_pid, *cse_pids, *workload_pids) if pid > 0}
        remaining = [
            {**process, "owned": True}
            for process in process_inventory()
            if process["pid"] in owned_pids
        ]
        atomic_write_json(
            bundle / "processes-cleanup.json",
            {"processes": remaining, "schema_version": "1.0"},
        )
        cleanup = {
            "collectors_stopped": True,
            "complete": not cleanup_errors and not remaining and ports_released,
            "errors": cleanup_errors,
            "owned_processes_remaining": len(remaining),
            "ports_released": ports_released,
            "schema_version": "1.0",
        }
        atomic_write_json(bundle / "cleanup-manifest.json", cleanup)

    manifest = {
        "config_sha256": sha256_json(config),
        "gate_eligible": profile["gate_eligible"],
        "measured_seconds": profile["measured_seconds"],
        "profile": args.profile,
        "run_id": args.run,
        "schema_version": "1.0",
        "source_manifest_sha256": sha256_json(source_manifest),
        "status": "failed" if failure is not None else "complete",
        "threads": 16,
        "tool_pins_sha256": sha256_json(tools),
        "topology": gate["topology"],
        "warehouses": 100,
        "warmup_seconds": profile["warmup_seconds"],
    }
    if failure is not None:
        manifest["error"] = str(failure)
        atomic_write_json(bundle / "run-manifest.json", manifest)
        raise failure
    if not completed or cleanup_errors:
        raise HarnessError(f"Gate U7 cleanup failed: {cleanup_errors}")

    atomic_write_json(bundle / "run-manifest.json", manifest)
    atomic_write_json(bundle / "bundle-index.json", build_bundle_index(bundle))
    issues = gate_u7_bundle_validation_issues(bundle, config)
    if issues:
        (bundle / "bundle-index.json").unlink(missing_ok=True)
        raise HarnessError(f"Gate U7 generated invalid evidence: {json.dumps(issues, sort_keys=True)}")
    print(json.dumps(read_json(bundle / "bundle-index.json"), sort_keys=True))


def command_gate_u7_remote_run(args: argparse.Namespace, config: dict[str, Any]) -> None:
    termination_signals = (signal.SIGHUP, signal.SIGTERM)
    previous_handlers = {
        termination_signal: signal.getsignal(termination_signal)
        for termination_signal in termination_signals
    }

    def handle_termination(received_signal: int, _frame: Any) -> None:
        for termination_signal in termination_signals:
            signal.signal(termination_signal, signal.SIG_IGN)
        name = signal.Signals(received_signal).name
        raise GateU7TerminationError(f"Gate U7 remote run interrupted by {name}")

    for termination_signal in termination_signals:
        signal.signal(termination_signal, handle_termination)
    try:
        _command_gate_u7_remote_run(args, config)
    finally:
        for termination_signal, previous_handler in previous_handlers.items():
            signal.signal(termination_signal, previous_handler)


def command_gate_f1_run(args: argparse.Namespace, config: dict[str, Any]) -> None:
    verify_remote_host(config)
    profile = gate_f1_profile(config, args.profile)
    if profile["clients"] != MAX_TPCC_THREADS:
        raise HarnessError("Gate F1 run requires exactly 16 clients")
    active_build = remote_command(
        config,
        ["bash", "-lc", "pgrep -x cargo || pgrep -x rustc || pgrep -x clippy-driver || true"],
    )
    require_success(active_build, "inspect remote build processes")
    if active_build.stdout.strip():
        raise HarnessError("another Cargo, rustc, or clippy process is active")

    identifier = gate_f1_run_id(args.profile)
    run_dir = gate_f1_bundle(config, identifier)
    create = remote_command(config, ["install", "-d", "-m", "0755", str(run_dir)])
    require_success(create, "create Gate F1 run directory")
    remote_write_json(config, run_dir / "gate-config.json", config)
    remote_config = gate_f1_remote_config(config)
    source = require_success(
        remote_command(
            config,
            [
                "python3",
                str(remote_cse_script(config)),
                "_gate-f1-source-manifest",
                "--config",
                str(remote_config),
                "--output",
                str(run_dir / "source-manifest.json"),
            ],
        ),
        "collect Gate F1 source manifest",
    )
    del source
    source_manifest = remote_read_json(config, run_dir / "source-manifest.json")
    remote_write_json(config, run_dir / "processes-before.json", process_inventory_via_remote(config))

    total_seconds = profile["warm_up_seconds"] + profile["measurement_seconds"]
    collector_pid, telemetry_path, stop_file = start_collector(config, run_dir, total_seconds + 900)
    remote_repository = PurePosixPath(config["paths"]["remote_root"]) / config["paths"]["repositories"]["cse"]["remote"]
    command_timeout = total_seconds + 1_800
    cargo = [
        "systemd-run",
        "--user",
        "--scope",
        "--quiet",
        "--collect",
        f"--slice={config['resource_policy']['systemd_slice']}",
        "env",
        "PATH=/home/ubuntu/.cargo/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
        "CXXFLAGS=-include cstdint",
        "CARGO_BUILD_JOBS=12",
        f"TG_M1_GATE_F1_PROFILE={args.profile}",
        f"TG_M1_GATE_F1_CLIENTS={profile['clients']}",
        f"TG_M1_GATE_F1_WAREHOUSES={profile['warehouses']}",
        f"TG_M1_GATE_F1_WARM_UP_SECONDS={profile['warm_up_seconds']}",
        f"TG_M1_GATE_F1_MEASUREMENT_SECONDS={profile['measurement_seconds']}",
        f"TG_M1_GATE_F1_LOAD_CAP_PER_MINUTE={config['gate_f1']['load_cap_per_minute']}",
        f"TG_M1_GATE_F1_RAW_SAMPLE_LIMIT={config['gate_f1']['raw_sample_limit']}",
        f"TG_M1_GATE_F1_OUTPUT={run_dir / 'gate-result.json'}",
        "cargo",
        f"+{config['tools']['rust_toolchain']}",
        "--config",
        f'patch."{KVPROTO_GIT_SOURCE}".kvproto.path="/mnt/nvme/table-group-m1/src/kvproto"',
        "test",
        "--manifest-path",
        str(remote_repository / "Cargo.toml"),
        "--package",
        "tests",
        "--test",
        "cloud_engine",
        "--features",
        "testexport",
        config["gate_f1"]["test_filter"],
        "--",
        "--ignored",
        "--exact",
        "--nocapture",
        "--test-threads=1",
    ]
    try:
        result = remote_command(
            config,
            ["timeout", "--signal=TERM", f"{command_timeout}s", *cargo],
            timeout=command_timeout + 60,
        )
    finally:
        stop_collector(config, collector_pid, stop_file, timeout=60)
    command_paths = remote_result_files(config, run_dir, "gate", result)
    remote_write_json(config, run_dir / "processes-after.json", process_inventory_via_remote(config))
    gate_result: dict[str, Any] = {}
    with contextlib.suppress(HarnessError):
        gate_result = remote_read_json(config, run_dir / "gate-result.json")
    manifest = {
        "artifacts": {
            "command": command_paths,
            "result": str(run_dir / "gate-result.json"),
            "source_manifest": str(run_dir / "source-manifest.json"),
            "telemetry": str(telemetry_path),
            "telemetry_summary": str(telemetry_path.with_suffix(".summary.json")),
        },
        "clients": profile["clients"],
        "command_elapsed_seconds": result.elapsed_seconds,
        "command_exit_code": result.exit_code,
        "command_timed_out": result.timed_out,
        "config_sha256": sha256_json(config),
        "gate_eligible": args.profile == "formal",
        "measurement_seconds": profile["measurement_seconds"],
        "profile": args.profile,
        "result_sha256": sha256_json(gate_result) if gate_result else None,
        "run_id": identifier,
        "schema_version": "1.0",
        "source_manifest_sha256": sha256_json(source_manifest),
        "warm_up_seconds": profile["warm_up_seconds"],
        "warehouses": profile["warehouses"],
    }
    remote_write_json(config, run_dir / "run-manifest.json", manifest)
    print(json.dumps({"run_dir": str(run_dir), "run_manifest": manifest}, indent=2, sort_keys=True))
    if result.exit_code != 0:
        raise HarnessError(f"Gate F1 {args.profile} command failed with exit {result.exit_code}")


def command_run(args: argparse.Namespace, config: dict[str, Any]) -> None:
    verify_remote_host(config)
    if args.side != "baseline":
        raise HarnessError("U0 can execute only the baseline side")
    if args.threads != MAX_TPCC_THREADS:
        raise HarnessError("the U0 primary run must use exactly 16 threads")
    context = ensure_experiment(config)
    active = remote_command(config, ["systemctl", "--user", "is-active", "--quiet", systemd_unit(context)])
    require_success(active, "verify baseline topology is active")

    identifier = run_id(context, args.side)
    run_dir = PurePosixPath(context["artifact_root"]) / "runs" / identifier
    require_success(remote_command(config, ["install", "-d", "-m", "0755", str(run_dir)]), "create run directory")
    topology_manifest = remote_read_json(config, topology_paths(context)["manifest"])
    remote_write_json(config, run_dir / "experiment.json", context)
    remote_write_json(config, run_dir / "topology.json", topology_manifest)
    background_profile = remote_read_json(
        config, PurePosixPath(config["paths"]["remote_root"]) / "control/host-profile.json"
    )
    preflight = collect_remote_preflight(config, topology_active=True)
    if preflight.get("reserved_port_owners") != background_profile.get("reserved_port_owners"):
        preflight["violations"].append(
            {
                "code": "background_allowlist_drift",
                "detail": json.dumps(
                    {
                        "actual": preflight.get("reserved_port_owners"),
                        "expected": background_profile.get("reserved_port_owners"),
                    },
                    sort_keys=True,
                ),
            }
        )
        preflight["valid"] = False
    remote_write_json(config, run_dir / "background-profile.json", background_profile)
    if preflight["violations"]:
        remote_write_json(config, run_dir / "preflight.json", preflight)
        raise HarnessError("run preflight failed: " + ", ".join(item["code"] for item in preflight["violations"]))
    remote_write_json(config, run_dir / "preflight.json", preflight)
    before_processes = process_inventory_via_remote(config)
    remote_write_json(config, run_dir / "processes-before.json", before_processes)

    dataset_manifest_path = PurePosixPath(context["artifact_root"]) / "data/baseline/prepare/dataset-manifest.json"
    dataset_manifest = remote_read_json(config, dataset_manifest_path)
    if dataset_manifest.get("warehouses") != config["dataset"]["warehouses"]:
        raise HarnessError("prepared dataset warehouse count does not match the active experiment")
    if dataset_manifest.get("threads", 0) > MAX_TPCC_THREADS:
        raise HarnessError("prepared dataset manifest exceeds the 16-thread cap")
    remote_write_json(config, run_dir / "dataset-manifest.json", dataset_manifest)

    precheck, precheck_paths = run_remote_workload(
        config, context, "check", args.threads, run_dir, "precheck", 2 * 3600
    )
    require_success(precheck, "pre-run TPCC check")

    total_seconds = config["run"]["warm_up_seconds"] + config["run"]["measurement_seconds"]
    memory_events_before = cgroup_memory_events(config)
    remote_write_json(config, run_dir / "cgroup-memory-events-before.json", memory_events_before)
    collector_pid, telemetry_path, stop_file = start_collector(config, run_dir, total_seconds + 300)
    benchmark_started_at = utc_now()
    benchmark_start = time.monotonic()
    try:
        warmup, warmup_paths = run_remote_workload(
            config,
            context,
            "run",
            args.threads,
            run_dir,
            "warmup",
            config["run"]["warm_up_seconds"] + 300,
            config["run"]["warm_up_seconds"],
        )
        require_success(warmup, "TPCC warm-up")
        measurement_started_at = utc_now()
        benchmark, benchmark_paths = run_remote_workload(
            config,
            context,
            "run",
            args.threads,
            run_dir,
            "benchmark",
            config["run"]["measurement_seconds"] + 600,
            config["run"]["measurement_seconds"],
        )
    finally:
        stop_collector(config, collector_pid, stop_file)
        memory_events_after = cgroup_memory_events(config)
        remote_write_json(config, run_dir / "cgroup-memory-events-after.json", memory_events_after)
    benchmark_elapsed = time.monotonic() - benchmark_start
    memory_events_delta = cgroup_memory_event_delta(memory_events_before, memory_events_after)
    parsed = parse_tpcc_output(benchmark.stdout + "\n" + benchmark.stderr)

    postcheck, postcheck_paths = run_remote_workload(
        config, context, "check", args.threads, run_dir, "postcheck", 2 * 3600
    )
    after_processes = process_inventory_via_remote(config)
    remote_write_json(config, run_dir / "processes-after.json", after_processes)
    manifest = {
        "artifacts": {
            "benchmark": benchmark_paths,
            "cgroup_memory_events_after": str(run_dir / "cgroup-memory-events-after.json"),
            "cgroup_memory_events_before": str(run_dir / "cgroup-memory-events-before.json"),
            "postcheck": postcheck_paths,
            "precheck": precheck_paths,
            "telemetry": str(telemetry_path),
            "telemetry_summary": str(telemetry_path.with_suffix(".summary.json")),
            "warmup": warmup_paths,
        },
        "benchmark_elapsed_seconds": round(benchmark_elapsed, 6),
        "benchmark_ended_at": benchmark.ended_at,
        "benchmark_exit_code": benchmark.exit_code,
        "benchmark_started_at": benchmark_started_at,
        "cgroup_memory_events_delta": memory_events_delta,
        "experiment_id": context["experiment_id"],
        "measurement_seconds": config["run"]["measurement_seconds"],
        "measurement_started_at": measurement_started_at,
        "parsed_result": parsed,
        "postcheck_exit_code": postcheck.exit_code,
        "precheck_exit_code": precheck.exit_code,
        "run_id": identifier,
        "schema_version": "1.0",
        "side": args.side,
        "threads": args.threads,
        "topology_manifest_sha256": sha256_json(topology_manifest),
        "warmup_exit_code": warmup.exit_code,
        "warm_up_seconds": config["run"]["warm_up_seconds"],
        "warehouses": config["dataset"]["warehouses"],
    }
    remote_write_json(config, run_dir / "run-manifest.json", manifest)
    if benchmark.exit_code != 0:
        raise HarnessError(f"TPCC benchmark failed with exit {benchmark.exit_code}")
    if postcheck.exit_code != 0:
        raise HarnessError(f"post-run TPCC check failed with exit {postcheck.exit_code}")
    print(json.dumps({"run_dir": str(run_dir), "run_manifest": manifest}, indent=2, sort_keys=True))


def bundle_files(bundle: Path) -> list[Path]:
    excluded = {"bundle-index.json"}
    return sorted(
        path
        for path in bundle.rglob("*")
        if path.is_file() and path.name not in excluded and not path.name.endswith(".part")
    )


def build_bundle_index(bundle: Path) -> dict[str, Any]:
    artifacts = []
    for path in bundle_files(bundle):
        relative = path.relative_to(bundle).as_posix()
        artifacts.append(
            {
                "path": relative,
                "sha256": sha256_file(path),
                "size_bytes": path.stat().st_size,
                "type": path.suffix.removeprefix(".") or "raw",
            }
        )
    return {"artifacts": artifacts, "created_at": utc_now(), "schema_version": "1.0"}


def bundle_validation_issues(bundle: Path) -> list[dict[str, str]]:
    issues: list[dict[str, str]] = []

    def issue(code: str, detail: str) -> None:
        issues.append({"code": code, "detail": detail})

    index_path = bundle / "bundle-index.json"
    manifest_path = bundle / "run-manifest.json"
    if not index_path.is_file():
        issue("missing_bundle_index", "bundle-index.json is missing")
        return issues
    try:
        index = read_json(index_path)
    except HarnessError as error:
        issue("invalid_bundle_index", str(error))
        return issues
    if schema_major(index.get("schema_version")) != SCHEMA_MAJOR:
        issue("unknown_schema", f"bundle schema is {index.get('schema_version')!r}")
    artifacts = index.get("artifacts")
    if not isinstance(artifacts, list):
        issue("invalid_bundle_index", "artifacts must be a list")
        return issues
    indexed_paths: set[str] = set()
    for artifact in artifacts:
        if not isinstance(artifact, dict):
            issue("invalid_artifact", repr(artifact))
            continue
        relative = artifact.get("path")
        if not isinstance(relative, str):
            issue("invalid_artifact", "artifact path is missing")
            continue
        try:
            path = bundle / safe_relative_path(relative)
        except HarnessError as error:
            issue("unsafe_artifact_path", str(error))
            continue
        indexed_paths.add(relative)
        if not path.is_file():
            issue("missing_artifact", relative)
            continue
        if path.stat().st_size != artifact.get("size_bytes"):
            issue("artifact_size_mismatch", relative)
        if sha256_file(path) != artifact.get("sha256"):
            issue("artifact_checksum_mismatch", relative)
    actual_paths = {path.relative_to(bundle).as_posix() for path in bundle_files(bundle)}
    for relative in sorted(actual_paths - indexed_paths):
        issue("unindexed_artifact", relative)

    if not manifest_path.is_file():
        issue("missing_run_manifest", "run-manifest.json is missing")
        return issues
    try:
        manifest = read_json(manifest_path)
    except HarnessError as error:
        issue("invalid_run_manifest", str(error))
        return issues
    if schema_major(manifest.get("schema_version")) != SCHEMA_MAJOR:
        issue("unknown_schema", f"run schema is {manifest.get('schema_version')!r}")
    expected = {
        "benchmark_exit_code": 0,
        "measurement_seconds": 1800,
        "postcheck_exit_code": 0,
        "precheck_exit_code": 0,
        "side": "baseline",
        "threads": 16,
        "warm_up_seconds": 600,
        "warmup_exit_code": 0,
        "warehouses": 100,
    }
    for key, value in expected.items():
        if manifest.get(key) != value:
            issue(f"invalid_{key}", f"expected {value!r}, got {manifest.get(key)!r}")
    minimum_elapsed = manifest.get("warm_up_seconds", 0) + manifest.get("measurement_seconds", 0)
    if manifest.get("benchmark_elapsed_seconds", 0) + 5 < minimum_elapsed:
        issue("benchmark_too_short", f"elapsed {manifest.get('benchmark_elapsed_seconds')}")
    oom_delta = manifest.get("cgroup_memory_events_delta", {})
    unexpected_oom = {
        key: oom_delta.get(key)
        for key in ("oom", "oom_kill", "oom_group_kill")
        if oom_delta.get(key) != 0
    }
    if unexpected_oom:
        issue("cgroup_oom_delta", json.dumps(unexpected_oom, sort_keys=True))
    before_events_path = bundle / "cgroup-memory-events-before.json"
    after_events_path = bundle / "cgroup-memory-events-after.json"
    if before_events_path.is_file() and after_events_path.is_file():
        try:
            calculated_delta = cgroup_memory_event_delta(
                read_json(before_events_path), read_json(after_events_path)
            )
            if calculated_delta != oom_delta:
                issue(
                    "cgroup_memory_event_delta_mismatch",
                    json.dumps(
                        {"calculated": calculated_delta, "manifest": oom_delta}, sort_keys=True
                    ),
                )
        except (HarnessError, TypeError, ValueError) as error:
            issue("invalid_cgroup_memory_events", str(error))
    parsed = manifest.get("parsed_result", {})
    if parsed.get("error_lines"):
        issue("workload_errors", json.dumps(parsed["error_lines"], sort_keys=True))
    expected_transactions = {"delivery", "new-order", "order-status", "payment", "stock-level"}
    if set(parsed.get("p99", {})) != expected_transactions:
        issue("missing_transaction_p99", json.dumps(parsed.get("p99", {}), sort_keys=True))
    topology_path = bundle / "topology.json"
    if topology_path.is_file():
        try:
            topology = read_json(topology_path)
            if sha256_json(topology) != manifest.get("topology_manifest_sha256"):
                issue("topology_manifest_mismatch", "run manifest hash does not match topology.json")
            durability = topology.get("durability", {})
            if durability.get("raft_sync_log") is not True or durability.get("wal_enabled") is not True:
                issue("durability_mismatch", json.dumps(durability, sort_keys=True))
            if topology.get("replicas") != 1:
                issue("replica_mismatch", f"replicas: {topology.get('replicas')!r}")
            launch_command = topology.get("launch_command", [])
            if "playground:v1.16.5" not in launch_command:
                issue("playground_component_mismatch", json.dumps(launch_command))
        except HarnessError as error:
            issue("invalid_topology_manifest", str(error))
    experiment_path = bundle / "experiment.json"
    if experiment_path.is_file():
        try:
            experiment = read_json(experiment_path)
            benchmark_tool = experiment.get("identity", {}).get("tools", {}).get("benchmark", {})
            expected_benchmark_tool = {
                "component": "bench:v1.12.0",
                "go_tpc_archive_sha256": "481f53dfc25bd97c4983f2ec7277fc907803739e3804cced22991c01d546fe6a",
                "go_tpc_binary_sha256": "864cf82c57ffdfb74a8d75644dcf3b4943ca264e16f684618f340bb0e9ce719d",
                "go_tpc_source_sha": "688d62f3be7ea6b68c2bb5fbbeb925bde681fb05",
            }
            for key, expected_value in expected_benchmark_tool.items():
                if benchmark_tool.get(key) != expected_value:
                    issue(
                        "benchmark_tool_mismatch",
                        f"{key}: expected {expected_value!r}, got {benchmark_tool.get(key)!r}",
                    )
        except HarnessError as error:
            issue("invalid_experiment_manifest", str(error))
    preflight_path = bundle / "preflight.json"
    if preflight_path.is_file():
        try:
            preflight = read_json(preflight_path)
            unexpected = [
                item for item in preflight.get("violations", []) if item.get("code") != "port_conflict"
            ]
            if unexpected:
                issue("preflight_violation", json.dumps(unexpected, sort_keys=True))
        except HarnessError as error:
            issue("invalid_preflight", str(error))
    background_path = bundle / "background-profile.json"
    if background_path.is_file() and preflight_path.is_file():
        try:
            background = read_json(background_path)
            preflight = read_json(preflight_path)
            if background.get("reserved_port_owners") != preflight.get("reserved_port_owners"):
                issue("background_allowlist_drift", "reserved port owner identities changed")
        except HarnessError as error:
            issue("invalid_background_profile", str(error))
    collector_summary_path = bundle / "telemetry.summary.json"
    if collector_summary_path.is_file():
        try:
            collector_summary = read_json(collector_summary_path)
            if collector_summary.get("average_cpu_percent", float("inf")) >= 2:
                issue("collector_cpu_overhead", str(collector_summary.get("average_cpu_percent")))
            if collector_summary.get("bytes_per_second", float("inf")) >= 1024 * 1024:
                issue("collector_io_overhead", str(collector_summary.get("bytes_per_second")))
        except HarnessError as error:
            issue("invalid_collector_summary", str(error))
    compare_component_processes(bundle, issue)
    validate_command_artifacts(bundle, issue)
    required = {
        "benchmark.command.json",
        "benchmark.stderr",
        "benchmark.stdout",
        "background-profile.json",
        "cgroup-memory-events-after.json",
        "cgroup-memory-events-before.json",
        "experiment.json",
        "postcheck.command.json",
        "postcheck.stderr",
        "postcheck.stdout",
        "precheck.command.json",
        "precheck.stderr",
        "precheck.stdout",
        "preflight.json",
        "processes-after.json",
        "processes-before.json",
        "run-manifest.json",
        "telemetry.jsonl",
        "telemetry.summary.json",
        "topology.json",
        "warmup.command.json",
        "warmup.stderr",
        "warmup.stdout",
    }
    for relative in sorted(required - actual_paths):
        issue("missing_required_artifact", relative)
    return issues


def gate_f1_bundle_validation_issues(
    bundle: Path, config: dict[str, Any]
) -> list[dict[str, str]]:
    issues: list[dict[str, str]] = []

    def issue(code: str, detail: str) -> None:
        issues.append({"code": code, "detail": detail})

    index_path = bundle / "bundle-index.json"
    if not index_path.is_file():
        issue("missing_bundle_index", "bundle-index.json is missing")
        return issues
    try:
        index = read_json(index_path)
    except HarnessError as error:
        issue("invalid_bundle_index", str(error))
        return issues
    if schema_major(index.get("schema_version")) != SCHEMA_MAJOR:
        issue("unknown_schema", f"bundle schema is {index.get('schema_version')!r}")
    artifacts = index.get("artifacts")
    if not isinstance(artifacts, list):
        issue("invalid_bundle_index", "artifacts must be a list")
        return issues
    indexed_paths: set[str] = set()
    for artifact in artifacts:
        if not isinstance(artifact, dict) or not isinstance(artifact.get("path"), str):
            issue("invalid_artifact", repr(artifact))
            continue
        relative = artifact["path"]
        try:
            path = bundle / safe_relative_path(relative)
        except HarnessError as error:
            issue("unsafe_artifact_path", str(error))
            continue
        indexed_paths.add(relative)
        if not path.is_file():
            issue("missing_artifact", relative)
            continue
        if path.stat().st_size != artifact.get("size_bytes"):
            issue("artifact_size_mismatch", relative)
        if sha256_file(path) != artifact.get("sha256"):
            issue("artifact_checksum_mismatch", relative)
    actual_paths = {path.relative_to(bundle).as_posix() for path in bundle_files(bundle)}
    for relative in sorted(actual_paths - indexed_paths):
        issue("unindexed_artifact", relative)

    required = {
        "gate-config.json",
        "gate-result.json",
        "gate.command.json",
        "gate.stderr",
        "gate.stdout",
        "processes-after.json",
        "processes-before.json",
        "run-manifest.json",
        "source-manifest.json",
        "telemetry.jsonl",
        "telemetry.summary.json",
    }
    for relative in sorted(required - actual_paths):
        issue("missing_required_artifact", relative)
    if required - actual_paths:
        return issues

    documents: dict[str, Any] = {}
    for name in (
        "gate-config.json",
        "gate-result.json",
        "gate.command.json",
        "run-manifest.json",
        "source-manifest.json",
        "telemetry.summary.json",
    ):
        try:
            documents[name] = read_json(bundle / name)
        except HarnessError as error:
            issue("invalid_json_artifact", f"{name}: {error}")
    if len(documents) != 6:
        return issues
    manifest = documents["run-manifest.json"]
    result = documents["gate-result.json"]
    bundled_config = documents["gate-config.json"]
    source = documents["source-manifest.json"]
    command = documents["gate.command.json"]
    telemetry_summary = documents["telemetry.summary.json"]
    for name, document in documents.items():
        if name != "gate.command.json" and schema_major(document.get("schema_version")) != SCHEMA_MAJOR:
            issue("unknown_schema", f"{name}: {document.get('schema_version')!r}")

    if bundled_config != config:
        issue("gate_config_mismatch", "bundled Gate F1 configuration differs from validator input")
    config_hash = sha256_json(bundled_config)
    if manifest.get("config_sha256") != config_hash or source.get("config_sha256") != config_hash:
        issue("config_hash_mismatch", config_hash)
    if manifest.get("source_manifest_sha256") != sha256_json(source):
        issue("source_manifest_mismatch", "run manifest hash differs from source-manifest.json")
    files = source.get("files")
    if not isinstance(files, list) or not files:
        issue("missing_source_hashes", "source manifest has no files")
    elif source.get("source_tree_sha256") != sha256_json(files):
        issue("source_tree_hash_mismatch", "source file hash list does not match tree hash")
    else:
        paths: set[str] = set()
        for record in files:
            if (
                not isinstance(record, dict)
                or not isinstance(record.get("path"), str)
                or not re.fullmatch(r"[0-9a-f]{64}", str(record.get("sha256", "")))
                or not isinstance(record.get("size_bytes"), int)
            ):
                issue("invalid_source_hash", repr(record))
                continue
            if record["path"] in paths:
                issue("duplicate_source_path", record["path"])
            paths.add(record["path"])
    if manifest.get("result_sha256") != sha256_json(result):
        issue("result_hash_mismatch", "run manifest hash differs from gate-result.json")

    profile_name = manifest.get("profile")
    if profile_name not in {"smoke", "formal"}:
        issue("invalid_profile", repr(profile_name))
        return issues
    expected_profile = gate_f1_profile(config, profile_name)
    expected_manifest = {
        "clients": MAX_TPCC_THREADS,
        "command_exit_code": 0,
        "command_timed_out": False,
        "measurement_seconds": expected_profile["measurement_seconds"],
        "warm_up_seconds": expected_profile["warm_up_seconds"],
        "warehouses": 100,
    }
    for key, expected in expected_manifest.items():
        if manifest.get(key) != expected:
            issue(f"invalid_{key}", f"expected {expected!r}, got {manifest.get(key)!r}")
    expected_result = {
        "clients": MAX_TPCC_THREADS,
        "profile": profile_name,
        "warehouses": 100,
    }
    for key, expected in expected_result.items():
        if result.get(key) != expected:
            issue(f"result_{key}_mismatch", f"expected {expected!r}, got {result.get(key)!r}")
    formal = profile_name == "formal"
    if manifest.get("gate_eligible") is not formal or result.get("gate_eligible") is not formal:
        issue("gate_eligibility_mismatch", "only the exact formal profile is Gate F1 eligible")

    for phase_name, expected_seconds in (
        ("warm_up", expected_profile["warm_up_seconds"]),
        ("measurement", expected_profile["measurement_seconds"]),
    ):
        phase = result.get(phase_name, {})
        if phase.get("requested_seconds") != expected_seconds:
            issue(f"{phase_name}_duration_mismatch", repr(phase.get("requested_seconds")))
        if phase.get("elapsed_seconds", 0) + 1 < expected_seconds:
            issue(f"{phase_name}_too_short", repr(phase.get("elapsed_seconds")))
        if phase.get("errors") != 0:
            issue(f"{phase_name}_errors", repr(phase.get("errors")))

    evidence = result.get("evidence", {})
    measurement = result.get("measurement", {})
    committed = measurement.get("transactions")
    if not isinstance(committed, int) or committed < 1:
        issue("missing_commits", repr(committed))
        committed = 0
    if evidence.get("measurement_valid") is not True:
        issue("measurement_invalid", repr(evidence.get("measurement_valid")))
    if evidence.get("errors") != 0:
        issue("measurement_evidence_errors", repr(evidence.get("errors")))
    if evidence.get("lease_refills") != 0:
        issue("lease_refill", repr(evidence.get("lease_refills")))
    if evidence.get("transactions_committed") != committed:
        issue("committed_count_mismatch", repr(evidence.get("transactions_committed")))
    if evidence.get("one_pc_commits") != committed:
        issue("one_pc_count_mismatch", repr(evidence.get("one_pc_commits")))
    if evidence.get("participant_total") != committed:
        issue("participant_count_mismatch", repr(evidence.get("participant_total")))
    if evidence.get("two_pc_commits") != 0:
        issue("successful_two_pc", repr(evidence.get("two_pc_commits")))
    if evidence.get("non_raft_internal_rpcs") != 0:
        issue("non_raft_internal_rpc", repr(evidence.get("non_raft_internal_rpcs")))
    if result.get("applied_commits") != committed or measurement.get("applied_commits") != committed:
        issue("applied_count_mismatch", repr(result.get("applied_commits")))

    lease_budget = result.get("lease_budget", {})
    timestamp_values = lease_budget.get("timestamp_values")
    warm_up_transactions = result.get("warm_up", {}).get("transactions", 0)
    if (
        not isinstance(timestamp_values, int)
        or timestamp_values < 2 * (committed + int(warm_up_transactions))
    ):
        issue("timestamp_budget_too_small", repr(timestamp_values))
    if not isinstance(lease_budget.get("object_ids"), int) or lease_budget.get("object_ids") < 1:
        issue("missing_object_id_budget", repr(lease_budget.get("object_ids")))

    capacity = result.get("capacity", {})
    if capacity.get("state") != "fresh":
        issue("capacity_not_fresh", repr(capacity.get("state")))
    if capacity.get("stale_observations") != 0:
        issue("capacity_stale_observations", repr(capacity.get("stale_observations")))
    if capacity.get("missing_observations") != 0:
        issue("capacity_missing_observations", repr(capacity.get("missing_observations")))
    max_age = capacity.get("max_age_millis")
    observed_age = capacity.get("max_observed_age_millis")
    if not isinstance(max_age, (int, float)) or not isinstance(observed_age, (int, float)):
        issue("capacity_age_missing", json.dumps({"max": max_age, "observed": observed_age}))
    elif observed_age > max_age:
        issue("capacity_age_exceeded", json.dumps({"max": max_age, "observed": observed_age}))
    dimensions = capacity.get("dimensions", {})
    required_dimensions = {
        "data_bytes",
        "raft_log_bytes",
        "recovery_seconds",
        "requests_per_second",
        "snapshot_bytes",
        "write_bytes_per_second",
    }
    if set(dimensions) != required_dimensions or any(
        not isinstance(value, int) or value < 0 for value in dimensions.values()
    ):
        issue("capacity_dimensions_missing", json.dumps(dimensions, sort_keys=True))

    raw_samples = result.get("raw_commit_latency_ns")
    if (
        not isinstance(raw_samples, list)
        or not raw_samples
        or len(raw_samples) > config["gate_f1"]["raw_sample_limit"]
        or any(not isinstance(sample, int) or sample < 0 for sample in raw_samples)
    ):
        issue("invalid_raw_latency_samples", repr(type(raw_samples)))
    stage_p99 = result.get("stage_p99_ms", {})
    if set(stage_p99) != GATE_F1_STAGES:
        issue("missing_stage_p99", json.dumps(stage_p99, sort_keys=True))
    else:
        for stage, value in stage_p99.items():
            if not isinstance(value, (int, float)) or not value >= 0:
                issue("invalid_stage_p99", f"{stage}: {value!r}")
    if formal:
        throughput = result.get("throughput_per_minute")
        if not isinstance(throughput, (int, float)) or throughput <= config["gate_f1"]["thresholds"][
            "transactions_per_minute"
        ]:
            issue("throughput_below_gate", repr(throughput))
        total_commit = stage_p99.get("total_commit")
        if not isinstance(total_commit, (int, float)) or total_commit > config["gate_f1"][
            "thresholds"
        ]["total_commit_p99_ms"]:
            issue("commit_p99_above_gate", repr(total_commit))

    stdout_path = bundle / "gate.stdout"
    stderr_path = bundle / "gate.stderr"
    for field, path in (("stdout_sha256", stdout_path), ("stderr_sha256", stderr_path)):
        if command.get(field) != sha256_file(path):
            issue(f"gate_{field}_mismatch", str(path.name))
    if command.get("exit_code") != 0 or command.get("timed_out") is not False:
        issue("gate_command_failed", json.dumps(command, sort_keys=True))
    minimum_elapsed = expected_profile["warm_up_seconds"] + expected_profile["measurement_seconds"]
    if command.get("elapsed_seconds", 0) + 5 < minimum_elapsed:
        issue("gate_command_too_short", repr(command.get("elapsed_seconds")))
    flattened = " ".join(str(value) for value in command.get("argv", []))
    if config["gate_f1"]["test_filter"] not in flattened or "--test-threads=1" not in flattened:
        issue("gate_command_mismatch", flattened)

    telemetry_lines = (bundle / "telemetry.jsonl").read_text().splitlines()
    telemetry: list[Any] = []
    for line in telemetry_lines:
        try:
            telemetry.append(json.loads(line))
        except json.JSONDecodeError as error:
            issue("invalid_resource_telemetry", str(error))
    if not telemetry:
        issue("missing_resource_telemetry", "telemetry.jsonl is empty")
    else:
        has_process_resources = any(
            isinstance(process.get("io"), dict)
            and isinstance(process.get("status"), dict)
            and "VmRSS" in process["status"]
            for sample in telemetry
            if isinstance(sample, dict)
            for process in sample.get("processes", [])
            if isinstance(process, dict)
        )
        has_system_resources = all(
            isinstance(sample, dict)
            and isinstance(sample.get("system", {}).get("network"), dict)
            and isinstance(sample.get("system", {}).get("memory_available_bytes"), int)
            for sample in telemetry
        )
        if not has_process_resources or not has_system_resources:
            issue("incomplete_resource_telemetry", "CPU/RSS/IO/network evidence is incomplete")
    for field in ("average_cpu_percent", "bytes_per_second", "elapsed_seconds"):
        if not isinstance(telemetry_summary.get(field), (int, float)):
            issue("invalid_telemetry_summary", field)
    return issues


def gate_u6_bundle_validation_issues(
    bundle: Path, config: dict[str, Any]
) -> list[dict[str, str]]:
    issues: list[dict[str, str]] = []

    def issue(code: str, detail: str) -> None:
        issues.append({"code": code, "detail": detail})

    index_path = bundle / "bundle-index.json"
    if not index_path.is_file():
        issue("missing_bundle_index", "bundle-index.json is missing")
        return issues
    try:
        index = read_json(index_path)
    except HarnessError as error:
        issue("invalid_bundle_index", str(error))
        return issues
    if schema_major(index.get("schema_version")) != SCHEMA_MAJOR:
        issue("unknown_schema", f"bundle schema is {index.get('schema_version')!r}")
    artifacts = index.get("artifacts")
    if not isinstance(artifacts, list):
        issue("invalid_bundle_index", "artifacts must be a list")
        return issues
    indexed_paths: set[str] = set()
    for artifact in artifacts:
        if not isinstance(artifact, dict) or not isinstance(artifact.get("path"), str):
            issue("invalid_artifact", repr(artifact))
            continue
        relative = artifact["path"]
        try:
            path = bundle / safe_relative_path(relative)
        except HarnessError as error:
            issue("unsafe_artifact_path", str(error))
            continue
        indexed_paths.add(relative)
        if not path.is_file():
            issue("missing_artifact", relative)
            continue
        if path.stat().st_size != artifact.get("size_bytes"):
            issue("artifact_size_mismatch", relative)
        if sha256_file(path) != artifact.get("sha256"):
            issue("artifact_checksum_mismatch", relative)
    actual_paths = {path.relative_to(bundle).as_posix() for path in bundle_files(bundle)}
    for relative in sorted(actual_paths - indexed_paths):
        issue("unindexed_artifact", relative)

    command_names = ("prepare", "check", "restart-check")
    required = {
        "check-results.json",
        "cleanup-manifest.json",
        "counter-evidence.json",
        "gate-config.json",
        "inspection-after-restart.json",
        "inspection-before-restart.json",
        "processes-active.json",
        "processes-cleanup.json",
        "processes-restarted.json",
        "processes-workload.json",
        "preflight.json",
        "resource-evidence.json",
        "restart-manifest.json",
        "run-manifest.json",
        "source-manifest.json",
        "telemetry.jsonl",
        "tool-pins.json",
    }
    for name in command_names:
        required.update({f"{name}.command.json", f"{name}.stderr", f"{name}.stdout"})
    for relative in sorted(required - actual_paths):
        issue("missing_required_artifact", relative)
    if required - actual_paths:
        return issues

    json_names = required - {
        "telemetry.jsonl",
        *(f"{name}.stderr" for name in command_names),
        *(f"{name}.stdout" for name in command_names),
    }
    documents: dict[str, Any] = {}
    for name in sorted(json_names):
        try:
            document = read_json(bundle / name)
            if not isinstance(document, dict):
                raise HarnessError("document root is not an object")
            documents[name] = document
        except HarnessError as error:
            issue("invalid_json_artifact", f"{name}: {error}")
    if len(documents) != len(json_names):
        return issues
    for name, document in documents.items():
        if name.endswith(".command.json"):
            continue
        if schema_major(document.get("schema_version")) != SCHEMA_MAJOR:
            issue("unknown_schema", f"{name}: {document.get('schema_version')!r}")

    bundled_config = documents["gate-config.json"]
    source = documents["source-manifest.json"]
    tools = documents["tool-pins.json"]
    manifest = documents["run-manifest.json"]
    if bundled_config != config:
        issue("gate_config_mismatch", "bundled Gate U6 configuration differs from validator input")
    config_hash = sha256_json(config)
    if manifest.get("config_sha256") != config_hash or source.get("config_sha256") != config_hash:
        issue("config_hash_mismatch", config_hash)
    if manifest.get("source_manifest_sha256") != sha256_json(source):
        issue("source_manifest_mismatch", "run manifest hash differs from source-manifest.json")
    if manifest.get("tool_pins_sha256") != sha256_json(tools):
        issue("tool_pins_mismatch", "run manifest hash differs from tool-pins.json")

    files = source.get("files")
    if not isinstance(files, list) or not files:
        issue("missing_source_hashes", "source manifest has no files")
    elif source.get("file_count") != len(files) or source.get("source_tree_sha256") != sha256_json(
        files
    ):
        issue("source_tree_hash_mismatch", "source file count or tree hash differs")
    else:
        paths: set[str] = set()
        for record in files:
            if (
                not isinstance(record, dict)
                or not isinstance(record.get("path"), str)
                or not re.fullmatch(r"[0-9a-f]{64}", str(record.get("sha256", "")))
                or not isinstance(record.get("size_bytes"), int)
                or record.get("size_bytes", -1) < 0
            ):
                issue("invalid_source_hash", repr(record))
                continue
            if record["path"] in paths:
                issue("duplicate_source_path", record["path"])
            paths.add(record["path"])
    repositories = source.get("repositories")
    expected_pins = config["gate_u6"]["source_pins"]
    if not isinstance(repositories, list) or {item.get("name") for item in repositories} != set(
        expected_pins
    ):
        issue("source_repository_set_mismatch", repr(repositories))
    else:
        for repository in repositories:
            name = repository["name"]
            if repository.get("git_head") != expected_pins[name]:
                issue("source_pin_mismatch", f"{name}: {repository.get('git_head')!r}")
            if not re.fullmatch(r"[0-9a-f]{64}", str(repository.get("git_status_sha256", ""))):
                issue("invalid_source_status_hash", name)

    go_tpc = config["tools"]["benchmark"]["go_tpc"]
    expected_tools = {
        "benchmark_component": config["tools"]["benchmark"]["component"],
        "go_tpc_binary_sha256": go_tpc["binary_sha256"],
        "go_tpc_source_sha": go_tpc["source_sha"],
        "go_tpc_version": go_tpc["version"],
        "rust_toolchain": config["tools"]["rust_toolchain"],
        "tiup_version": config["tools"]["tiup_version"],
    }
    for field, expected in expected_tools.items():
        if tools.get(field) != expected:
            issue("tool_pin_mismatch", f"{field}: expected {expected!r}, got {tools.get(field)!r}")
    for field in ("cse_binary_sha256", "cse_ctl_binary_sha256", "pd_binary_sha256"):
        if not re.fullmatch(r"[0-9a-f]{64}", str(tools.get(field, ""))):
            issue("missing_binary_pin", field)

    expected_manifest = {
        "status": "complete",
        "threads": MAX_TPCC_THREADS,
        "warehouses": 100,
        "topology": config["gate_u6"]["topology"],
    }
    for field, expected in expected_manifest.items():
        if manifest.get(field) != expected:
            issue(f"invalid_{field}", f"expected {expected!r}, got {manifest.get(field)!r}")
    if not isinstance(manifest.get("run_id"), str) or not manifest["run_id"].startswith("gate-u6-"):
        issue("invalid_run_id", repr(manifest.get("run_id")))

    for name, operation, deadline in (
        ("prepare", "prepare", config["gate_u6"]["prepare_deadline_seconds"]),
        ("check", "check", config["gate_u6"]["check_deadline_seconds"]),
        ("restart-check", "check", config["gate_u6"]["check_deadline_seconds"]),
    ):
        validate_gate_u6_command(
            bundle,
            name,
            operation,
            deadline,
            documents[f"{name}.command.json"],
            config,
            issue,
        )

    check_results = documents["check-results.json"]
    expected_warehouses_by_plan = {str(plan): list(range(1, 101)) for plan in range(1, 13)}
    for phase in ("automatic", "standalone", "after_restart"):
        result = check_results.get(phase, {})
        if result.get("valid") is not True:
            issue("check_invalid", f"{phase}: {result.get('valid')!r}")
        if result.get("executed_plans") != list(range(1, 13)):
            issue("check_plan_mismatch", f"{phase}: {result.get('executed_plans')!r}")
        if result.get("invalid_rows") != 0:
            issue("check_invalid_rows", f"{phase}: {result.get('invalid_rows')!r}")
        if result.get("failure_lines") != []:
            issue("check_failure_lines", f"{phase}: {result.get('failure_lines')!r}")
        if result.get("checked_pairs") != 1_200:
            issue("check_pair_count_mismatch", f"{phase}: {result.get('checked_pairs')!r}")
        if result.get("duplicate_pairs") != [] or result.get("invalid_pairs") != []:
            issue("check_pair_invalid", f"{phase}: duplicate or out-of-range pair")
        if result.get("finished") is not True:
            issue("check_not_finished", phase)
        if result.get("warehouses_by_plan") != expected_warehouses_by_plan:
            issue("check_warehouse_coverage_mismatch", phase)

    before = documents["inspection-before-restart.json"]
    after = documents["inspection-after-restart.json"]
    validate_gate_u6_preflight(documents["preflight.json"], manifest, before, config, issue)
    validate_gate_u6_inspection(before, "before_restart", config, issue)
    validate_gate_u6_inspection(after, "after_restart", config, issue)
    stable_fields = ("identity", "catalog", "keys", "rows_by_table", "region")
    for field in stable_fields:
        if before.get(field) != after.get(field):
            issue("restart_inspection_drift", field)
    before_membership = dict(before.get("membership", {}))
    after_membership = dict(after.get("membership", {}))
    before_membership.pop("status_version", None)
    after_membership.pop("status_version", None)
    if before_membership != after_membership:
        issue("restart_membership_drift", "authority changed across CSE restart")

    validate_gate_u6_counters(documents["counter-evidence.json"], before, config, issue)
    validate_gate_u6_resources(documents["resource-evidence.json"], config, issue)
    validate_gate_u6_telemetry(
        bundle,
        documents["resource-evidence.json"],
        issue,
    )
    validate_gate_u6_processes(documents, issue)

    restart = documents["restart-manifest.json"]
    if restart.get("graceful_stop") is not True or restart.get("exit_code") != 0:
        issue("restart_not_graceful", json.dumps(restart, sort_keys=True))
    old_pid = restart.get("old_pid")
    new_pid = restart.get("new_pid")
    if not isinstance(old_pid, int) or not isinstance(new_pid, int) or old_pid <= 0 or new_pid <= 0:
        issue("restart_pid_missing", json.dumps({"new": new_pid, "old": old_pid}))
    elif old_pid == new_pid:
        issue("restart_pid_reused", str(old_pid))
    if restart.get("same_binary_sha256") is not True or restart.get("same_data_directory") is not True:
        issue("restart_identity_drift", json.dumps(restart, sort_keys=True))
    recovery_seconds = restart.get("recovery_seconds")
    if not isinstance(recovery_seconds, (int, float)) or not 0 <= recovery_seconds <= 60:
        issue("restart_recovery_deadline", repr(recovery_seconds))
    if restart.get("catalog_recovered") is not True or restart.get("listener_ready") is not True:
        issue("restart_recovery_incomplete", json.dumps(restart, sort_keys=True))

    cleanup = documents["cleanup-manifest.json"]
    cleanup_expected = {
        "collectors_stopped": True,
        "complete": True,
        "errors": [],
        "owned_processes_remaining": 0,
        "ports_released": True,
    }
    for field, expected in cleanup_expected.items():
        if cleanup.get(field) != expected:
            issue("cleanup_incomplete", f"{field}: {cleanup.get(field)!r}")
    return issues


def validate_gate_u7_command(
    bundle: Path,
    name: str,
    operation: str,
    deadline_seconds: int,
    metadata: dict[str, Any],
    config: dict[str, Any],
    issue: Any,
    duration_seconds: int | None = None,
    *,
    check_all: bool = False,
) -> None:
    stdout_path = bundle / f"{name}.stdout"
    stderr_path = bundle / f"{name}.stderr"
    if metadata.get("stdout_sha256") != sha256_file(stdout_path):
        issue("command_output_hash_mismatch", f"{name}.stdout")
    if metadata.get("stderr_sha256") != sha256_file(stderr_path):
        issue("command_output_hash_mismatch", f"{name}.stderr")
    if metadata.get("exit_code") != 0:
        issue("command_failed", f"{name}: exit {metadata.get('exit_code')!r}")
    if metadata.get("timed_out") is not False:
        issue("command_timeout", f"{name}: {metadata.get('timed_out')!r}")
    elapsed = metadata.get("elapsed_seconds")
    if not isinstance(elapsed, (int, float)) or isinstance(elapsed, bool):
        issue("command_deadline", f"{name}: invalid elapsed time {elapsed!r}")
    else:
        if not 0 < elapsed <= deadline_seconds:
            issue("command_deadline", f"{name}: {elapsed!r} > {deadline_seconds}")
        if duration_seconds is not None and elapsed + 5 < duration_seconds:
            issue("command_too_short", f"{name}: {elapsed!r} < {duration_seconds}")

    expected_argv = gate_u7_workload_arguments(
        config, operation, duration_seconds, check_all=check_all
    )
    argv = metadata.get("argv")
    if argv != expected_argv:
        issue("invalid_workload_command", f"{name}: expected {expected_argv!r}, got {argv!r}")
    if metadata.get("input_hash") != sha256_json(argv):
        issue("command_input_hash_mismatch", name)
    if not isinstance(argv, list):
        return
    if any(str(value).startswith("--threads=") for value in argv):
        issue("nonliteral_threads", f"{name}: --threads must be a separate literal flag")
    thread_positions = [index for index, value in enumerate(argv) if value == "--threads"]
    if len(thread_positions) != 1 or thread_positions[0] + 1 >= len(argv):
        issue("invalid_threads", f"{name}: exactly one --threads 16 pair is required")
    elif argv[thread_positions[0] + 1] != str(MAX_TPCC_THREADS):
        issue("invalid_threads", f"{name}: {argv[thread_positions[0] + 1]!r}")

    output = stdout_path.read_text(errors="replace") + "\n" + stderr_path.read_text(
        errors="replace"
    )
    failure_lines = parse_tpcc_output(output)["error_lines"]
    if failure_lines:
        issue("go_tpc_failure_lines", f"{name}: {failure_lines!r}")


def validate_gate_u7_check_epoch(
    evidence: dict[str, Any],
    phase: str,
    expected_plans: Sequence[int],
    issue: Any,
) -> None:
    if not isinstance(evidence, dict):
        issue("invalid_counter_epoch", f"{phase}: object required")
        return
    if evidence.get("valid") is not True:
        issue("counter_epoch_invalid", f"{phase}: {evidence.get('valid')!r}")
    if evidence.get("u3_ready_regions") != 1:
        issue("u3_region_count_mismatch", f"{phase}: {evidence.get('u3_ready_regions')!r}")
    if evidence.get("two_pc_commits") != 0:
        issue("successful_two_pc", f"{phase}: {evidence.get('two_pc_commits')!r}")
    if evidence.get("internal_execution_rpcs") != 0:
        issue("non_raft_internal_rpc", f"{phase}: {evidence.get('internal_execution_rpcs')!r}")
    if evidence.get("pd_refills") != {"object_id": 0, "table_group": 0, "timestamp": 0}:
        issue("pd_refill", f"{phase}: {evidence.get('pd_refills')!r}")
    if evidence.get("residue") != {
        "callbacks": 0,
        "ddl_active": 0,
        "ddl_waiting": 0,
        "sessions": 0,
        "transactions": 0,
    }:
        issue("runtime_residue", f"{phase}: {evidence.get('residue')!r}")
    expected_executions = [100 if plan in expected_plans else 0 for plan in TPCC_ALL_CHECK_PLANS]
    if evidence.get("check_executions") != expected_executions:
        issue("check_counter_mismatch", f"{phase}: {evidence.get('check_executions')!r}")


def validate_gate_u7_run_epoch(
    evidence: dict[str, Any],
    summary: dict[str, Any],
    phase: str,
    issue: Any,
) -> None:
    if not isinstance(evidence, dict):
        issue("invalid_counter_epoch", f"{phase}: object required")
        return
    if evidence.get("valid") is not True:
        issue("counter_epoch_invalid", f"{phase}: {evidence.get('valid')!r}")
    counts = summary.get("counts", {})
    successes = evidence.get("transaction_successes", {})
    rollbacks = evidence.get("transaction_rollbacks", {})
    expected_transactions = set(TPCC_TRANSACTION_NAMES)

    def valid_transaction_counter(values: Any) -> bool:
        return (
            isinstance(values, dict)
            and set(values) == expected_transactions
            and all(
                isinstance(value, int) and not isinstance(value, bool) and value >= 0
                for value in values.values()
            )
        )

    for label, values in (
        ("summary", counts),
        ("success", successes),
        ("rollback", rollbacks),
    ):
        if not valid_transaction_counter(values):
            issue("transaction_counter_invalid", f"{phase}.{label}: {values!r}")
    valid_counts = valid_transaction_counter(counts)
    valid_successes = valid_transaction_counter(successes)
    valid_rollbacks = valid_transaction_counter(rollbacks)
    if valid_counts and valid_successes and valid_rollbacks:
        for transaction in TPCC_TRANSACTION_NAMES:
            sample_count = counts[transaction]
            success_count = successes[transaction]
            rollback_count = rollbacks[transaction]
            if transaction != "new-order" and rollback_count != 0:
                issue(
                    "unexpected_transaction_rollback",
                    f"{phase}.{transaction}: {rollback_count}",
                )
            completed_count = success_count + rollback_count
            # Pinned go-tpc v1.0.12 can orphan measurements when the first
            # worker cohort concurrently initializes an operation histogram.
            # Server counters remain authoritative and bound accepted drift.
            if not 0 <= completed_count - sample_count <= MAX_TPCC_THREADS:
                issue(
                    "transaction_counter_mismatch",
                    f"{phase}.{transaction}: summary={sample_count}, completed={completed_count}",
                )

    rollback_total = (
        sum(rollbacks.values()) if valid_rollbacks else 0
    )
    failures = evidence.get("transaction_failures", {})
    if not isinstance(failures, dict):
        issue("transaction_failure_counter", f"{phase}: object required")
    elif set(failures) != set(TPCC_RUN_FAILURE_OUTCOMES):
        issue("transaction_failure_counter", f"{phase}: {failures!r}")
    else:
        expected_failures = {outcome: 0 for outcome in TPCC_RUN_FAILURE_OUTCOMES}
        expected_failures["rollback"] = rollback_total
        if failures != expected_failures:
            issue("transaction_failure_counter", f"{phase}: {failures!r}")
    statement_failures = evidence.get("statement_failures", {})
    if not isinstance(statement_failures, dict):
        issue("statement_failure_counter", f"{phase}: object required")
    elif set(statement_failures) != set(TPCC_RUN_FAILURE_OUTCOMES) or any(
        statement_failures.values()
    ):
        issue("statement_failure_counter", f"{phase}: {statement_failures!r}")
    plan_failures = evidence.get("plan_failures", {})
    if not isinstance(plan_failures, dict):
        issue("plan_failure_counter", f"{phase}: object required")
    elif set(plan_failures) != set(TPCC_RUN_FAILURE_OUTCOMES) or any(
        plan_failures.values()
    ):
        issue("plan_failure_counter", f"{phase}: {plan_failures!r}")

    statement_successes = evidence.get("statement_successes")
    if (
        not isinstance(statement_successes, int)
        or isinstance(statement_successes, bool)
        or statement_successes <= 0
    ):
        issue("missing_statement_successes", f"{phase}: {statement_successes!r}")
    if evidence.get("plan_successes") != statement_successes:
        issue("local_plan_counter_mismatch", f"{phase}: {evidence.get('plan_successes')!r}")
    if evidence.get("lock_successes") != statement_successes:
        issue("lock_counter_mismatch", f"{phase}: {evidence.get('lock_successes')!r}")
    if evidence.get("mutation_successes") != statement_successes:
        issue("mutation_counter_mismatch", f"{phase}: {evidence.get('mutation_successes')!r}")
    access_successes = evidence.get("access_successes")
    total_transactions = (
        sum(successes.values()) if valid_successes else 0
    )
    if (
        not isinstance(access_successes, int)
        or isinstance(access_successes, bool)
        or not total_transactions <= access_successes <= statement_successes
    ):
        issue("access_counter_mismatch", f"{phase}: {access_successes!r}")

    commits = evidence.get("commits", {})
    if not isinstance(commits, dict) or set(commits) != {"one_pc", "read_only", "two_pc"}:
        issue("commit_counter_invalid", f"{phase}: {commits!r}")
        commits = {}
    else:
        if commits.get("two_pc") != 0:
            issue("successful_two_pc", f"{phase}: {commits.get('two_pc')!r}")
        if commits.get("one_pc", 0) + commits.get("read_only", 0) != total_transactions:
            issue("commit_counter_mismatch", f"{phase}: {commits!r}")
        minimum_one_pc = (
            successes.get("new-order", 0) + successes.get("payment", 0)
            if valid_successes
            else 0
        )
        minimum_read_only = (
            successes.get("order-status", 0) + successes.get("stock-level", 0)
            if valid_successes
            else 0
        )
        if commits.get("one_pc", -1) < minimum_one_pc:
            issue("one_pc_counter_mismatch", f"{phase}: {commits!r}")
        if commits.get("read_only", -1) < minimum_read_only:
            issue("read_only_counter_mismatch", f"{phase}: {commits!r}")
    if evidence.get("u4_commits") != commits:
        issue("u4_u7_commit_mismatch", f"{phase}: {evidence.get('u4_commits')!r} != {commits!r}")

    local_path_hits = evidence.get("local_path_hits")
    if (
        not isinstance(local_path_hits, int)
        or isinstance(local_path_hits, bool)
        or local_path_hits < 1
    ):
        issue("missing_local_path_hits", f"{phase}: {local_path_hits!r}")

    proofs = evidence.get("proof_successes", {})
    if not isinstance(proofs, dict):
        issue("proof_counter_mismatch", f"{phase}: object required")
        proofs = {}
    authority_proofs = [proofs.get(proof) for proof in ("catalog", "group", "locality")]
    if (
        not authority_proofs[0] == authority_proofs[1] == authority_proofs[2]
        or not isinstance(authority_proofs[0], int)
        or isinstance(authority_proofs[0], bool)
        or not isinstance(statement_successes, int)
        or not isinstance(local_path_hits, int)
        or not statement_successes <= authority_proofs[0] <= local_path_hits
    ):
        issue("proof_counter_mismatch", f"{phase}: {proofs!r}")
    if proofs.get("apply") != commits.get("one_pc"):
        issue("apply_counter_mismatch", f"{phase}: {proofs.get('apply')!r}")
    if proofs.get("cleanup") != rollback_total:
        issue(
            "cleanup_counter_mismatch",
            f"{phase}: {proofs.get('cleanup')!r} != {rollback_total}",
        )
    if evidence.get("u3_ready_regions") != 1:
        issue("u3_region_count_mismatch", f"{phase}: {evidence.get('u3_ready_regions')!r}")
    if evidence.get("internal_execution_rpcs") != 0:
        issue("non_raft_internal_rpc", f"{phase}: {evidence.get('internal_execution_rpcs')!r}")
    if evidence.get("pd_refills") != {"object_id": 0, "table_group": 0, "timestamp": 0}:
        issue("pd_refill", f"{phase}: {evidence.get('pd_refills')!r}")
    local_path_misses = evidence.get("local_path_misses", {})
    if not isinstance(local_path_misses, dict) or any(local_path_misses.values()):
        issue("local_path_miss", f"{phase}: {local_path_misses!r}")
    if evidence.get("residue") != {
        "callbacks": 0,
        "ddl_active": 0,
        "ddl_waiting": 0,
        "sessions": 0,
        "transactions": 0,
    }:
        issue("runtime_residue", f"{phase}: {evidence.get('residue')!r}")


def validate_gate_u7_inspection_growth(
    prepared: dict[str, Any],
    final: dict[str, Any],
    counters: dict[str, Any],
    issue: Any,
) -> None:
    """Validates the exact and bounded logical growth caused by successful TPCC work."""
    final_region = final.get("region")
    if (
        not isinstance(final_region, dict)
        or final_region.get("contains_complete_group_range") is not True
        or final_region.get("split_count") != 0
    ):
        issue("group_locality_mismatch", "post_workload")
    for field in ("identity", "catalog", "region"):
        if prepared.get(field) != final.get(field):
            issue("post_workload_metadata_drift", field)
    prepared_membership = prepared.get("membership")
    final_membership = final.get("membership")
    if not isinstance(prepared_membership, dict) or not isinstance(final_membership, dict):
        issue("invalid_inspection_shape", "membership must be an object")
    else:
        prepared_authority = dict(prepared_membership)
        final_authority = dict(final_membership)
        prepared_authority.pop("status_version", None)
        final_authority.pop("status_version", None)
        if prepared_authority != final_authority:
            issue("post_workload_membership_drift", "authority changed during workload")

    success_totals = {transaction: 0 for transaction in TPCC_TRANSACTION_NAMES}
    for phase in ("warmup", "benchmark"):
        epoch = counters.get(phase)
        successes = epoch.get("transaction_successes") if isinstance(epoch, dict) else None
        if (
            not isinstance(successes, dict)
            or set(successes) != set(TPCC_TRANSACTION_NAMES)
            or any(
                not isinstance(value, int) or isinstance(value, bool) or value < 0
                for value in successes.values()
            )
        ):
            issue("transaction_counter_invalid", f"{phase}.success: {successes!r}")
            return
        for transaction, count in successes.items():
            success_totals[transaction] += count

    prepared_rows = prepared.get("rows_by_table")
    final_rows = final.get("rows_by_table")
    if not isinstance(prepared_rows, dict) or not isinstance(final_rows, dict):
        issue("invalid_inspection_shape", "rows_by_table must be an object")
        return
    if set(prepared_rows) != set(final_rows):
        issue("post_workload_row_growth_mismatch", "table set changed")
        return
    if any(
        not isinstance(value, int) or isinstance(value, bool) or value < 0
        for value in (*prepared_rows.values(), *final_rows.values())
    ):
        issue("invalid_inspection_shape", "row counts must be non-negative integers")
        return

    delivery = success_totals["delivery"]
    new_order = success_totals["new-order"]
    payment = success_totals["payment"]
    expected_deltas = {
        "customer": 0,
        "district": 0,
        "history": payment,
        "item": 0,
        "new_order": new_order - 10 * delivery,
        "orders": new_order,
        "stock": 0,
        "warehouse": 0,
    }
    for table, expected_delta in expected_deltas.items():
        actual_delta = final_rows.get(table, -1) - prepared_rows.get(table, -1)
        if actual_delta != expected_delta:
            issue(
                "post_workload_row_growth_mismatch",
                f"{table}: {actual_delta} != {expected_delta}",
            )
    order_line_delta = final_rows.get("order_line", -1) - prepared_rows.get("order_line", -1)
    if not 5 * new_order <= order_line_delta <= 15 * new_order:
        issue(
            "post_workload_order_line_growth_mismatch",
            f"{order_line_delta} is outside [{5 * new_order}, {15 * new_order}]",
        )

    prepared_keys = prepared.get("keys")
    final_keys = final.get("keys")
    if not isinstance(prepared_keys, dict) or not isinstance(final_keys, dict):
        issue("invalid_inspection_shape", "keys must be an object")
        return
    expected_secondary_delta = 2 * payment + new_order
    secondary_delta = final_keys.get("secondary_indexes", -1) - prepared_keys.get(
        "secondary_indexes", -1
    )
    if secondary_delta != expected_secondary_delta:
        issue(
            "post_workload_index_growth_mismatch",
            f"{secondary_delta} != {expected_secondary_delta}",
        )

    final_row_count = sum(final_rows.values())
    final_secondary_count = final_keys.get("secondary_indexes")
    final_catalog_count = final_keys.get("catalog")
    final_total = final_keys.get("total")
    if final_keys.get("rows") != final_row_count:
        issue("post_workload_key_count_mismatch", "row-key count differs from table sum")
    if (
        not isinstance(final_secondary_count, int)
        or not isinstance(final_catalog_count, int)
        or not isinstance(final_total, int)
        or final_total != final_row_count + final_secondary_count + final_catalog_count
    ):
        issue("post_workload_key_count_mismatch", "total-key count is inconsistent")
    if final_keys.get("decoded") != final_total:
        issue("post_workload_key_count_mismatch", "decoded-key count differs from total")
    for field, expected in (
        ("catalog", prepared_keys.get("catalog")),
        ("decode_rejections", 0),
        ("outside_region", 0),
        ("region_ids", prepared_keys.get("region_ids")),
    ):
        if final_keys.get(field) != expected:
            issue("post_workload_key_invariant_mismatch", f"{field}: {final_keys.get(field)!r}")


def validate_gate_u7_telemetry(
    bundle: Path, resources: dict[str, Any], issue: Any
) -> None:
    samples: list[dict[str, Any]] = []
    for line_number, line in enumerate((bundle / "telemetry.jsonl").read_text().splitlines(), 1):
        try:
            sample = json.loads(line)
        except json.JSONDecodeError as error:
            issue("invalid_resource_telemetry", f"line {line_number}: {error}")
            continue
        if not isinstance(sample, dict):
            issue("invalid_resource_telemetry", f"line {line_number}: object required")
            continue
        samples.append(sample)
    if resources.get("telemetry_samples") != len(samples):
        issue(
            "telemetry_sample_count_mismatch",
            f"{resources.get('telemetry_samples')!r} != {len(samples)}",
        )

    required_phases = {
        "benchmark",
        "lease-refresh",
        "postcheck",
        "precheck",
        "prepare",
        "restart-check",
        "table-group-inspect-after",
        "table-group-inspect-after-prepare",
        "table-group-inspect-before",
        "warmup",
    }
    observed_phases: set[str] = set()
    rss_values: list[int] = []
    for index, sample in enumerate(samples, 1):
        phase = sample.get("phase")
        if isinstance(phase, str):
            observed_phases.add(phase)
        else:
            issue("invalid_resource_telemetry", f"sample {index}: phase")
        cse = sample.get("cse")
        status = cse.get("status") if isinstance(cse, dict) else None
        rss = status.get("VmRSS") if isinstance(status, dict) else None
        if not isinstance(rss, int) or isinstance(rss, bool) or rss <= 0:
            issue("invalid_resource_telemetry", f"sample {index}: CSE VmRSS")
        else:
            rss_values.append(rss)
    missing_phases = sorted(required_phases - observed_phases)
    if missing_phases:
        issue("incomplete_resource_telemetry", repr(missing_phases))
    if not rss_values:
        issue("missing_resource_telemetry", "no positive CSE RSS sample")
        return
    sealed_peak = resources.get("rss", {}).get("stress_peak_bytes")
    observed_peak = max(rss_values)
    if sealed_peak != observed_peak:
        issue("rss_telemetry_peak_mismatch", f"{sealed_peak!r} != {observed_peak}")


def validate_gate_u7_processes(
    documents: dict[str, Any], expected_cse_environment: dict[str, str], issue: Any
) -> None:
    prohibited = {"tidb-server", "tiproxy"}

    def counts(name: str) -> dict[str, int]:
        processes = documents[name].get("processes")
        if not isinstance(processes, list):
            issue("invalid_process_inventory", name)
            return {}
        result: dict[str, int] = {}
        for process in processes:
            if not isinstance(process, dict) or not isinstance(process.get("command"), str):
                issue("invalid_process_record", f"{name}: {process!r}")
                continue
            command = process["command"]
            result[command] = result.get(command, 0) + 1
            if (
                command == "tikv-server"
                and process.get("environment") != expected_cse_environment
            ):
                issue("cse_environment_mismatch", f"{name}: {process.get('environment')!r}")
            if command in prohibited:
                issue("prohibited_process", f"{name}: {command}")
        return result

    for name in (
        "processes-active.json",
        "processes-lease-refreshed.json",
        "processes-restarted.json",
    ):
        inventory = counts(name)
        if inventory.get("pd-server") != 1 or inventory.get("tikv-server") != 1:
            issue("topology_process_count", f"{name}: {inventory!r}")
        if inventory.get("go-tpc", 0) != 0:
            issue("residual_load_generator", f"{name}: {inventory.get('go-tpc')}")
    for phase in ("benchmark", "postcheck", "precheck", "prepare", "restart-check", "warmup"):
        name = f"processes-{phase}.json"
        inventory = counts(name)
        if inventory.get("pd-server") != 1 or inventory.get("tikv-server") != 1:
            issue("topology_process_count", f"{name}: {inventory!r}")
        if inventory.get("go-tpc") != 1:
            issue("load_generator_count", f"{name}: {inventory.get('go-tpc')!r}")

    cleanup = documents["processes-cleanup.json"].get("processes")
    if not isinstance(cleanup, list):
        issue("invalid_process_inventory", "processes-cleanup.json")
    else:
        remaining = [
            process
            for process in cleanup
            if isinstance(process, dict) and process.get("owned") is True
        ]
        if remaining:
            issue("owned_process_residue", json.dumps(remaining, sort_keys=True))


def gate_u7_bundle_validation_issues(
    bundle: Path, config: dict[str, Any]
) -> list[dict[str, str]]:
    issues: list[dict[str, str]] = []

    def issue(code: str, detail: str) -> None:
        issues.append({"code": code, "detail": detail})

    index_path = bundle / "bundle-index.json"
    if not index_path.is_file():
        issue("missing_bundle_index", "bundle-index.json is missing")
        return issues
    try:
        index = read_json(index_path)
    except HarnessError as error:
        issue("invalid_bundle_index", str(error))
        return issues
    if not isinstance(index, dict):
        issue("invalid_bundle_index", "index root must be an object")
        return issues
    if schema_major(index.get("schema_version")) != SCHEMA_MAJOR:
        issue("unknown_schema", f"bundle schema is {index.get('schema_version')!r}")
    artifacts = index.get("artifacts")
    if not isinstance(artifacts, list):
        issue("invalid_bundle_index", "artifacts must be a list")
        return issues
    indexed_paths: set[str] = set()
    for artifact in artifacts:
        if not isinstance(artifact, dict) or not isinstance(artifact.get("path"), str):
            issue("invalid_artifact", repr(artifact))
            continue
        relative = artifact["path"]
        try:
            path = bundle / safe_relative_path(relative)
        except HarnessError as error:
            issue("unsafe_artifact_path", str(error))
            continue
        if relative in indexed_paths:
            issue("duplicate_artifact", relative)
        indexed_paths.add(relative)
        if not path.is_file():
            issue("missing_artifact", relative)
            continue
        if path.stat().st_size != artifact.get("size_bytes"):
            issue("artifact_size_mismatch", relative)
        if sha256_file(path) != artifact.get("sha256"):
            issue("artifact_checksum_mismatch", relative)
    actual_paths = {path.relative_to(bundle).as_posix() for path in bundle_files(bundle)}
    for relative in sorted(actual_paths - indexed_paths):
        issue("unindexed_artifact", relative)

    workload_names = (
        "benchmark",
        "postcheck",
        "precheck",
        "prepare",
        "restart-check",
        "warmup",
    )
    control_names = (
        "table-group-create",
        "table-group-inspect-after",
        "table-group-inspect-after-prepare",
        "table-group-inspect-before",
        "table-group-show-after",
        "table-group-show-before",
    )
    required = {
        "authority-after-restart.json",
        "authority-before-restart.json",
        "check-results.json",
        "cleanup-manifest.json",
        "counter-evidence.json",
        "gate-config.json",
        "inspection-after-restart.json",
        "inspection-after-prepare.json",
        "inspection-before-restart.json",
        "keyspace-region.json",
        "lease-refresh-manifest.json",
        "preflight.json",
        "processes-active.json",
        "processes-cleanup.json",
        "processes-lease-refreshed.json",
        "processes-restarted.json",
        "resource-evidence.json",
        "restart-manifest.json",
        "run-manifest.json",
        "source-manifest.json",
        "table-group-created.json",
        "telemetry.jsonl",
        "tool-pins.json",
        "workload-results.json",
    }
    for name in workload_names:
        required.update(
            {
                f"{name}.command.json",
                f"{name}.stderr",
                f"{name}.stdout",
                f"processes-{name}.json",
            }
        )
    for name in control_names:
        required.update({f"{name}.command.json", f"{name}.stderr", f"{name}.stdout"})
    for relative in sorted(required - actual_paths):
        issue("missing_required_artifact", relative)
    if required - actual_paths:
        return issues

    non_json_names = {
        "telemetry.jsonl",
        *(f"{name}.stderr" for name in (*workload_names, *control_names)),
        *(f"{name}.stdout" for name in (*workload_names, *control_names)),
    }
    documents: dict[str, Any] = {}
    for name in sorted(required - non_json_names):
        try:
            document = read_json(bundle / name)
            if not isinstance(document, dict):
                raise HarnessError("document root is not an object")
            documents[name] = document
        except HarnessError as error:
            issue("invalid_json_artifact", f"{name}: {error}")
    if len(documents) != len(required - non_json_names):
        return issues
    for name, document in documents.items():
        if name.endswith(".command.json"):
            continue
        if schema_major(document.get("schema_version")) != SCHEMA_MAJOR:
            issue("unknown_schema", f"{name}: {document.get('schema_version')!r}")

    bundled_config = documents["gate-config.json"]
    source = documents["source-manifest.json"]
    tools = documents["tool-pins.json"]
    manifest = documents["run-manifest.json"]
    gate = config["gate_u7"]
    if bundled_config != config:
        issue("gate_config_mismatch", "bundled Gate U7 configuration differs from validator input")
    config_hash = sha256_json(config)
    if manifest.get("config_sha256") != config_hash or source.get("config_sha256") != config_hash:
        issue("config_hash_mismatch", config_hash)
    if manifest.get("source_manifest_sha256") != sha256_json(source):
        issue("source_manifest_mismatch", "run manifest hash differs from source-manifest.json")
    if manifest.get("tool_pins_sha256") != sha256_json(tools):
        issue("tool_pins_mismatch", "run manifest hash differs from tool-pins.json")

    files = source.get("files")
    if not isinstance(files, list) or not files:
        issue("missing_source_hashes", "source manifest has no files")
    elif source.get("file_count") != len(files) or source.get("source_tree_sha256") != sha256_json(
        files
    ):
        issue("source_tree_hash_mismatch", "source file count or tree hash differs")
    else:
        paths: set[str] = set()
        for record in files:
            if (
                not isinstance(record, dict)
                or not isinstance(record.get("path"), str)
                or not re.fullmatch(r"[0-9a-f]{64}", str(record.get("sha256", "")))
                or not isinstance(record.get("size_bytes"), int)
                or isinstance(record.get("size_bytes"), bool)
                or record.get("size_bytes", -1) < 0
            ):
                issue("invalid_source_hash", repr(record))
                continue
            if record["path"] in paths:
                issue("duplicate_source_path", record["path"])
            paths.add(record["path"])
    repositories = source.get("repositories")
    expected_pins = gate["source_pins"]
    if not isinstance(repositories, list) or any(
        not isinstance(item, dict) for item in repositories
    ):
        issue("source_repository_set_mismatch", repr(repositories))
    elif {item.get("name") for item in repositories} != set(expected_pins):
        issue("source_repository_set_mismatch", repr(repositories))
    else:
        for repository in repositories:
            name = repository["name"]
            if repository.get("git_head") != expected_pins[name]:
                issue("source_pin_mismatch", f"{name}: {repository.get('git_head')!r}")
            if not re.fullmatch(r"[0-9a-f]{64}", str(repository.get("git_status_sha256", ""))):
                issue("invalid_source_status_hash", name)

    go_tpc = config["tools"]["benchmark"]["go_tpc"]
    expected_tools = {
        "benchmark_component": config["tools"]["benchmark"]["component"],
        "go_tpc_binary_sha256": go_tpc["binary_sha256"],
        "go_tpc_source_sha": go_tpc["source_sha"],
        "go_tpc_version": go_tpc["version"],
        "rust_toolchain": config["tools"]["rust_toolchain"],
        "tiup_version": config["tools"]["tiup_version"],
    }
    for field, expected in expected_tools.items():
        if tools.get(field) != expected:
            issue("tool_pin_mismatch", f"{field}: expected {expected!r}, got {tools.get(field)!r}")
    for field in ("cse_binary_sha256", "cse_ctl_binary_sha256", "pd_binary_sha256"):
        if not re.fullmatch(r"[0-9a-f]{64}", str(tools.get(field, ""))):
            issue("missing_binary_pin", field)

    profile_name = manifest.get("profile")
    if profile_name not in gate["profiles"]:
        issue("invalid_profile", repr(profile_name))
        profile = gate["profiles"]["mechanics"]
    else:
        profile = gate["profiles"][profile_name]
    expected_manifest = {
        "gate_eligible": profile["gate_eligible"],
        "measured_seconds": profile["measured_seconds"],
        "status": "complete",
        "threads": MAX_TPCC_THREADS,
        "topology": gate["topology"],
        "warehouses": 100,
        "warmup_seconds": profile["warmup_seconds"],
    }
    for field, expected in expected_manifest.items():
        if manifest.get(field) != expected:
            issue(f"invalid_{field}", f"expected {expected!r}, got {manifest.get(field)!r}")
    if not isinstance(manifest.get("run_id"), str) or not manifest["run_id"].startswith(
        "gate-u7-"
    ):
        issue("invalid_run_id", repr(manifest.get("run_id")))

    command_specs = (
        ("prepare", "prepare", gate["prepare_deadline_seconds"], None, False),
        ("precheck", "check", gate["check_deadline_seconds"], None, True),
        (
            "warmup",
            "run",
            profile["warmup_seconds"] + gate["run_deadline_grace_seconds"],
            profile["warmup_seconds"],
            False,
        ),
        (
            "benchmark",
            "run",
            profile["measured_seconds"] + gate["run_deadline_grace_seconds"],
            profile["measured_seconds"],
            False,
        ),
        ("postcheck", "check", gate["check_deadline_seconds"], None, False),
        ("restart-check", "check", gate["check_deadline_seconds"], None, False),
    )
    for name, operation, deadline, duration, check_all in command_specs:
        validate_gate_u7_command(
            bundle,
            name,
            operation,
            deadline,
            documents[f"{name}.command.json"],
            config,
            issue,
            duration,
            check_all=check_all,
        )

    for name in control_names:
        metadata = documents[f"{name}.command.json"]
        for stream in ("stderr", "stdout"):
            path = bundle / f"{name}.{stream}"
            if metadata.get(f"{stream}_sha256") != sha256_file(path):
                issue("command_output_hash_mismatch", f"{name}.{stream}")
        if metadata.get("exit_code") != 0 or metadata.get("timed_out") is not False:
            issue("control_command_failed", name)

    check_results = documents["check-results.json"]
    check_sources = {
        "automatic": "prepare",
        "pre_run": "precheck",
        "post_run": "postcheck",
        "after_restart": "restart-check",
    }
    for phase, command_name in check_sources.items():
        expected_plans = (
            TPCC_ALL_CHECK_PLANS
            if phase in {"automatic", "pre_run"}
            else TPCC_DEFAULT_CHECK_PLANS
        )
        reparsed = parse_tpcc_check_output(
            (bundle / f"{command_name}.stdout").read_text(errors="replace")
            + "\n"
            + (bundle / f"{command_name}.stderr").read_text(errors="replace"),
            expected_plans=expected_plans,
        )
        result = check_results.get(phase)
        if result != reparsed:
            issue("check_summary_mismatch", phase)
            result = reparsed
        if result.get("valid") is not True:
            issue("check_invalid", f"{phase}: {result.get('valid')!r}")
        if result.get("executed_plans") != list(expected_plans):
            issue("check_plan_mismatch", f"{phase}: {result.get('executed_plans')!r}")
        if result.get("invalid_rows") != 0 or result.get("failure_lines") != []:
            issue("check_invalid_rows", phase)
        if result.get("checked_pairs") != 100 * len(expected_plans):
            issue("check_pair_count_mismatch", f"{phase}: {result.get('checked_pairs')!r}")
        if result.get("duplicate_pairs") != [] or result.get("invalid_pairs") != []:
            issue("check_pair_invalid", phase)
        if result.get("finished") is not True:
            issue("check_not_finished", phase)
        expected_warehouses_by_plan = {
            str(plan): list(range(1, 101)) if plan in expected_plans else []
            for plan in TPCC_ALL_CHECK_PLANS
        }
        if result.get("warehouses_by_plan") != expected_warehouses_by_plan:
            issue("check_warehouse_coverage_mismatch", phase)

    workload_results = documents["workload-results.json"]
    if workload_results.get("profile") != profile_name:
        issue("workload_profile_mismatch", repr(workload_results.get("profile")))
    summaries: dict[str, dict[str, Any]] = {}
    for phase in ("warmup", "benchmark"):
        parsed = parse_tpcc_output(
            (bundle / f"{phase}.stdout").read_text(errors="replace")
            + "\n"
            + (bundle / f"{phase}.stderr").read_text(errors="replace")
        )
        reparsed = {
            "counts": parsed["counts"],
            "error_counts": parsed["error_counts"],
            "error_lines": parsed["error_lines"],
            "p99_ms": parsed["p99"],
            "schema_version": "1.0",
            "tpmc": parsed["tpmc"],
        }
        summary = workload_results.get(phase)
        if summary != reparsed:
            issue("workload_summary_mismatch", phase)
        summaries[phase] = reparsed
        if reparsed["error_lines"] or any(reparsed["error_counts"].values()):
            issue("workload_errors", f"{phase}: {reparsed!r}")

    benchmark_summary = summaries["benchmark"]
    if profile.get("gate_eligible") is True:
        expected_types = set(TPCC_TRANSACTION_NAMES)
        counts = benchmark_summary["counts"]
        p99 = benchmark_summary["p99_ms"]
        if set(counts) != expected_types:
            issue("transaction_type_coverage", repr(sorted(counts)))
        for transaction in TPCC_TRANSACTION_NAMES:
            if counts.get(transaction, -1) < gate["benchmark"][
                "minimum_successes_per_transaction"
            ]:
                issue("insufficient_transaction_samples", f"{transaction}: {counts.get(transaction)!r}")
            observed_p99 = p99.get(transaction)
            ceiling = gate["benchmark"]["baseline_p99_ms"][transaction]
            if not isinstance(observed_p99, (int, float)) or observed_p99 > ceiling:
                issue("p99_exceeded", f"{transaction}: {observed_p99!r} > {ceiling}")
        tpmc = benchmark_summary.get("tpmc")
        if not isinstance(tpmc, (int, float)) or isinstance(tpmc, bool) or tpmc <= 0:
            issue("missing_tpmc", repr(tpmc))
        elif tpmc <= gate["benchmark"]["minimum_tpmc"]:
            issue("throughput_below_gate", repr(tpmc))

    compatible = gate_u7_gate_u6_compat_config(config)
    prepared = documents["inspection-after-prepare.json"]
    before = documents["inspection-before-restart.json"]
    after = documents["inspection-after-restart.json"]
    try:
        validate_gate_u6_preflight(
            documents["preflight.json"], manifest, prepared, compatible, issue
        )
        if documents["preflight.json"].get("cse_environment") != gate["cse_environment"]:
            issue(
                "cse_environment_mismatch",
                f"preflight: {documents['preflight.json'].get('cse_environment')!r}",
            )
    except (AttributeError, TypeError, ValueError) as error:
        issue("invalid_preflight_shape", str(error))
    try:
        validate_gate_u6_inspection(prepared, "after_prepare", compatible, issue)
    except (AttributeError, TypeError, ValueError) as error:
        issue("invalid_inspection_shape", str(error))
    for field in ("identity", "catalog", "keys", "rows_by_table", "region"):
        if before.get(field) != after.get(field):
            issue("restart_inspection_drift", field)
    raw_before_membership = before.get("membership", {})
    raw_after_membership = after.get("membership", {})
    if not isinstance(raw_before_membership, dict) or not isinstance(
        raw_after_membership, dict
    ):
        issue("invalid_inspection_shape", "membership must be an object")
    before_membership = (
        dict(raw_before_membership) if isinstance(raw_before_membership, dict) else {}
    )
    after_membership = (
        dict(raw_after_membership) if isinstance(raw_after_membership, dict) else {}
    )
    before_membership.pop("status_version", None)
    after_membership.pop("status_version", None)
    if before_membership != after_membership:
        issue("restart_membership_drift", "authority changed across CSE restart")
    keyspace_region = documents["keyspace-region.json"]
    if keyspace_region.get("keyspace_id") != gate["runtime"]["keyspace_id"]:
        issue("keyspace_identity_mismatch", repr(keyspace_region.get("keyspace_id")))
    keyspace_region_value = keyspace_region.get("region", {})
    before_region = before.get("region", {})
    if not isinstance(keyspace_region_value, dict) or not isinstance(before_region, dict):
        issue("keyspace_region_mismatch", "Region documents must be objects")
        keyspace_region_value = {}
        before_region = {}
    if keyspace_region_value.get("id") != before_region.get("region_id"):
        issue("keyspace_region_mismatch", repr(keyspace_region.get("region")))
    created_identity = documents["table-group-created.json"].get("identity", {})
    before_identity = before.get("identity", {})
    if not isinstance(created_identity, dict) or not isinstance(before_identity, dict):
        issue("table_group_identity_mismatch", "identity documents must be objects")
        created_identity = {}
        before_identity = {}
    if created_identity.get("table_group_id") != before_identity.get("table_group_id"):
        issue("table_group_identity_mismatch", repr(created_identity))

    counters = documents["counter-evidence.json"]
    try:
        validate_gate_u6_counters(
            {
                "after_restart_check": counters.get("after_restart_check", {}),
                "prepare": counters.get("prepare", {}),
                "standalone_check": counters.get("pre_run_check", {}),
            },
            prepared,
            compatible,
            issue,
            expected_check_executions={
                "after_restart_check": [
                    100 if plan in TPCC_DEFAULT_CHECK_PLANS else 0
                    for plan in TPCC_ALL_CHECK_PLANS
                ]
            },
        )
    except (AttributeError, TypeError, ValueError) as error:
        issue("invalid_counter_evidence_shape", str(error))
    validate_gate_u7_check_epoch(
        counters.get("post_run_check", {}),
        "post_run_check",
        TPCC_DEFAULT_CHECK_PLANS,
        issue,
    )
    validate_gate_u7_check_epoch(
        counters.get("after_restart_check", {}),
        "after_restart_check",
        TPCC_DEFAULT_CHECK_PLANS,
        issue,
    )
    validate_gate_u7_run_epoch(counters.get("warmup", {}), summaries["warmup"], "warmup", issue)
    validate_gate_u7_run_epoch(
        counters.get("benchmark", {}), summaries["benchmark"], "benchmark", issue
    )
    try:
        validate_gate_u7_inspection_growth(prepared, before, counters, issue)
    except (AttributeError, TypeError, ValueError) as error:
        issue("invalid_inspection_shape", str(error))
    if profile.get("gate_eligible") is True:
        benchmark_epoch = counters.get("benchmark")
        benchmark_successes = (
            benchmark_epoch.get("transaction_successes", {})
            if isinstance(benchmark_epoch, dict)
            else {}
        )
        for transaction in TPCC_TRANSACTION_NAMES:
            count = benchmark_successes.get(transaction) if isinstance(benchmark_successes, dict) else None
            if (
                not isinstance(count, int)
                or isinstance(count, bool)
                or count < gate["benchmark"]["minimum_successes_per_transaction"]
            ):
                issue("insufficient_transaction_successes", f"{transaction}: {count!r}")

    resources = documents["resource-evidence.json"]
    try:
        validate_gate_u6_resources(resources, compatible, issue)
    except (AttributeError, TypeError, ValueError) as error:
        issue("invalid_resource_evidence_shape", str(error))
    validate_gate_u7_telemetry(bundle, resources, issue)
    validate_gate_u7_processes(documents, gate["cse_environment"], issue)

    lease_refresh = documents["lease-refresh-manifest.json"]
    expected_lease_refresh = {
        "catalog_recovered": True,
        "exit_code": 0,
        "graceful_stop": True,
        "listener_ready": True,
        "reason": "post_inspection_timestamp_lease_refresh",
        "same_binary_sha256": True,
        "same_data_directory": True,
    }
    for field, expected in expected_lease_refresh.items():
        if lease_refresh.get(field) != expected:
            issue("lease_refresh_incomplete", f"{field}: {lease_refresh.get(field)!r}")
    lease_old_pid = lease_refresh.get("old_pid")
    lease_new_pid = lease_refresh.get("new_pid")
    if (
        not isinstance(lease_old_pid, int)
        or not isinstance(lease_new_pid, int)
        or lease_old_pid <= 0
        or lease_new_pid <= 0
    ):
        issue("lease_refresh_pid_missing", json.dumps({"new": lease_new_pid, "old": lease_old_pid}))
    elif lease_old_pid == lease_new_pid:
        issue("lease_refresh_pid_reused", str(lease_old_pid))
    lease_recovery_seconds = lease_refresh.get("recovery_seconds")
    if (
        not isinstance(lease_recovery_seconds, (int, float))
        or isinstance(lease_recovery_seconds, bool)
        or not 0 <= lease_recovery_seconds <= gate["runtime"]["restart_deadline_seconds"]
    ):
        issue("lease_refresh_recovery_deadline", repr(lease_recovery_seconds))

    def process_pid(document_name: str, command: str) -> int | None:
        processes = documents[document_name].get("processes")
        matches = (
            [process.get("pid") for process in processes if isinstance(process, dict) and process.get("command") == command]
            if isinstance(processes, list)
            else []
        )
        return matches[0] if len(matches) == 1 and isinstance(matches[0], int) else None

    if process_pid("processes-active.json", "tikv-server") != lease_old_pid:
        issue("lease_refresh_process_mismatch", "old CSE PID")
    if process_pid("processes-lease-refreshed.json", "tikv-server") != lease_new_pid:
        issue("lease_refresh_process_mismatch", "new CSE PID")

    restart = documents["restart-manifest.json"]
    if restart.get("graceful_stop") is not True or restart.get("exit_code") != 0:
        issue("restart_not_graceful", json.dumps(restart, sort_keys=True))
    old_pid = restart.get("old_pid")
    new_pid = restart.get("new_pid")
    if not isinstance(old_pid, int) or not isinstance(new_pid, int) or old_pid <= 0 or new_pid <= 0:
        issue("restart_pid_missing", json.dumps({"new": new_pid, "old": old_pid}))
    elif old_pid == new_pid:
        issue("restart_pid_reused", str(old_pid))
    if old_pid != lease_new_pid:
        issue("restart_process_mismatch", "final restart did not stop the lease-refreshed CSE")
    if restart.get("same_binary_sha256") is not True or restart.get("same_data_directory") is not True:
        issue("restart_identity_drift", json.dumps(restart, sort_keys=True))
    recovery_seconds = restart.get("recovery_seconds")
    if not isinstance(recovery_seconds, (int, float)) or not 0 <= recovery_seconds <= gate[
        "runtime"
    ]["restart_deadline_seconds"]:
        issue("restart_recovery_deadline", repr(recovery_seconds))
    if restart.get("catalog_recovered") is not True or restart.get("listener_ready") is not True:
        issue("restart_recovery_incomplete", json.dumps(restart, sort_keys=True))

    cleanup = documents["cleanup-manifest.json"]
    cleanup_expected = {
        "collectors_stopped": True,
        "complete": True,
        "errors": [],
        "owned_processes_remaining": 0,
        "ports_released": True,
    }
    for field, expected in cleanup_expected.items():
        if cleanup.get(field) != expected:
            issue("cleanup_incomplete", f"{field}: {cleanup.get(field)!r}")
    return issues


def validate_gate_u6_preflight(
    preflight: dict[str, Any],
    manifest: dict[str, Any],
    inspection: dict[str, Any],
    config: dict[str, Any],
    issue: Any,
) -> None:
    runtime = config["gate_u6"]["runtime"]
    expected_ports = [
        int(runtime["pd_client_url"].rsplit(":", 1)[1]),
        int(runtime["pd_peer_url"].rsplit(":", 1)[1]),
        int(runtime["cse_grpc_address"].rsplit(":", 1)[1]),
        int(runtime["cse_status_address"].rsplit(":", 1)[1]),
        int(runtime["sql_address"].rsplit(":", 1)[1]),
    ]
    if preflight.get("valid") is not True:
        issue("preflight_invalid", repr(preflight.get("valid")))
    if preflight.get("candidate_ports") != expected_ports:
        issue("preflight_port_mismatch", repr(preflight.get("candidate_ports")))
    if preflight.get("competing_build_processes") != []:
        issue("preflight_build_overlap", repr(preflight.get("competing_build_processes")))

    run_id = manifest.get("run_id")
    region_id = inspection.get("region", {}).get("region_id")
    if not isinstance(run_id, str) or not isinstance(region_id, int) or region_id <= 0:
        issue("config_materialization_mismatch", "run or Region identity is unavailable")
        return
    runtime_dir = Path(runtime["root"]) / run_id
    records = preflight.get("materialized_configs")
    if not isinstance(records, dict) or set(records) != {"active", "bootstrap"}:
        issue("config_materialization_mismatch", "exact bootstrap and active records are required")
        return

    for name, embedded_sql, input_name, output_name in (
        ("bootstrap", False, "cse-bootstrap.toml", "cse-bootstrap.materialized.toml"),
        ("active", True, "cse.toml", "cse.materialized.toml"),
    ):
        record = records.get(name, {})
        input_path = runtime_dir / input_name
        output_path = runtime_dir / output_name
        expected_input_hash = sha256_bytes(
            render_gate_u6_cse_config(
                config,
                runtime_dir,
                embedded_sql=embedded_sql,
                region_id=region_id if embedded_sql else 0,
            )
        )
        if record.get("input_sha256") != expected_input_hash:
            issue("config_materialization_mismatch", f"{name}: input hash")
        if not re.fullmatch(r"[0-9a-f]{64}", str(record.get("output_sha256", ""))):
            issue("config_materialization_mismatch", f"{name}: output hash")
        output_size = record.get("output_size_bytes")
        if not isinstance(output_size, int) or isinstance(output_size, bool) or output_size <= 0:
            issue("config_materialization_mismatch", f"{name}: output size")
        for field in ("stderr_sha256", "stdout_sha256"):
            if not re.fullmatch(r"[0-9a-f]{64}", str(record.get(field, ""))):
                issue("config_materialization_mismatch", f"{name}: {field}")
        command = record.get("command", {})
        if not isinstance(command, dict):
            issue("config_materialization_mismatch", f"{name}: command")
            continue
        if command.get("argv") != gate_u6_materialize_config_arguments(
            config, input_path, output_path
        ):
            issue("config_materialization_mismatch", f"{name}: argv")
        if command.get("exit_code") != 0 or command.get("timed_out") is not False:
            issue("config_materialization_mismatch", f"{name}: command outcome")
        elapsed = command.get("elapsed_seconds")
        if (
            not isinstance(elapsed, (int, float))
            or isinstance(elapsed, bool)
            or not 0 <= elapsed <= runtime["startup_deadline_seconds"]
        ):
            issue("config_materialization_mismatch", f"{name}: elapsed time")


def validate_gate_u6_command(
    bundle: Path,
    name: str,
    operation: str,
    deadline_seconds: int,
    metadata: dict[str, Any],
    config: dict[str, Any],
    issue: Any,
) -> None:
    stdout_path = bundle / f"{name}.stdout"
    stderr_path = bundle / f"{name}.stderr"
    if metadata.get("stdout_sha256") != sha256_file(stdout_path):
        issue("command_output_hash_mismatch", f"{name}.stdout")
    if metadata.get("stderr_sha256") != sha256_file(stderr_path):
        issue("command_output_hash_mismatch", f"{name}.stderr")
    if metadata.get("exit_code") != 0:
        issue("command_failed", f"{name}: exit {metadata.get('exit_code')!r}")
    if metadata.get("timed_out") is not False:
        issue("command_timeout", f"{name}: {metadata.get('timed_out')!r}")
    elapsed = metadata.get("elapsed_seconds")
    if not isinstance(elapsed, (int, float)) or not 0 < elapsed <= deadline_seconds:
        issue("command_deadline", f"{name}: {elapsed!r} > {deadline_seconds}")

    argv = metadata.get("argv")
    if not isinstance(argv, list) or any(not isinstance(value, str) for value in argv):
        issue("invalid_command", f"{name}: argv is not a string list")
        return
    if any(value.startswith("--threads=") for value in argv):
        issue("nonliteral_threads", f"{name}: --threads must be a separate literal flag")
    thread_positions = [index for index, value in enumerate(argv) if value == "--threads"]
    if len(thread_positions) != 1 or thread_positions[0] + 1 >= len(argv):
        issue("invalid_threads", f"{name}: exactly one --threads 16 pair is required")
    elif argv[thread_positions[0] + 1] != str(MAX_TPCC_THREADS):
        issue("invalid_threads", f"{name}: {argv[thread_positions[0] + 1]!r}")
    warehouse_positions = [index for index, value in enumerate(argv) if value == "--warehouses"]
    if len(warehouse_positions) != 1 or warehouse_positions[0] + 1 >= len(argv):
        issue("invalid_warehouses", f"{name}: exactly one --warehouses 100 pair is required")
    elif argv[warehouse_positions[0] + 1] != "100":
        issue("invalid_warehouses", f"{name}: {argv[warehouse_positions[0] + 1]!r}")
    expected_sequence = [config["tools"]["benchmark"]["component"], "tpcc", operation]
    if not any(argv[index : index + 3] == expected_sequence for index in range(len(argv) - 2)):
        issue("invalid_workload_command", f"{name}: expected {' '.join(expected_sequence)}")
    binpath_positions = [index for index, value in enumerate(argv) if value == "--binpath"]
    if len(binpath_positions) != 1 or binpath_positions[0] + 1 >= len(argv):
        issue("invalid_workload_binary", f"{name}: exactly one --binpath is required")
    elif argv[binpath_positions[0] + 1] != config["gate_u6"]["runtime"]["go_tpc_binary"]:
        issue("invalid_workload_binary", f"{name}: unexpected go-tpc binary")
    check_all_positions = [index for index, value in enumerate(argv) if value == "--check-all"]
    if operation == "check" and len(check_all_positions) != 1:
        issue("invalid_check_all", f"{name}: exactly one --check-all flag is required")
    if operation != "check" and check_all_positions:
        issue("invalid_check_all", f"{name}: --check-all is not valid for {operation}")

    output = stdout_path.read_text(errors="replace") + "\n" + stderr_path.read_text(
        errors="replace"
    )
    failure_lines = parse_tpcc_output(output)["error_lines"]
    if failure_lines:
        issue("go_tpc_failure_lines", f"{name}: {failure_lines!r}")


def validate_gate_u6_inspection(
    inspection: dict[str, Any], phase: str, config: dict[str, Any], issue: Any
) -> None:
    expected = config["gate_u6"]["expected"]
    identity = inspection.get("identity", {})
    if not isinstance(identity.get("keyspace_id"), int) or identity.get("keyspace_id", -1) < 0:
        issue("inspection_identity_invalid", f"{phase}: keyspace_id")
    if not isinstance(identity.get("table_group_id"), int) or identity.get("table_group_id", 0) <= 0:
        issue("inspection_identity_invalid", f"{phase}: table_group_id")

    catalog = inspection.get("catalog", {})
    expected_catalog = {
        "databases": expected["databases"],
        "manifest_valid": True,
        "pending_operations": 0,
        "secondary_indexes": expected["secondary_indexes"],
        "staged_operations": 0,
        "state": "ready",
        "tables": expected["tables"],
    }
    for field, value in expected_catalog.items():
        if catalog.get(field) != value:
            issue("catalog_inspection_mismatch", f"{phase}.{field}: {catalog.get(field)!r}")
    for field in ("schema_version", "membership_version", "metadata_version"):
        if not isinstance(catalog.get(field), int) or catalog.get(field, 0) <= 0:
            issue("catalog_version_invalid", f"{phase}.{field}: {catalog.get(field)!r}")

    membership = inspection.get("membership", {})
    expected_membership = {
        "active_membership_version": catalog.get("membership_version"),
        "applied_metadata_version": catalog.get("metadata_version"),
        "index_members": expected["secondary_indexes"],
        "pending_operation": False,
        "prepared_membership": False,
        "state": "active",
        "table_members": expected["tables"],
    }
    for field, value in expected_membership.items():
        if membership.get(field) != value:
            issue("membership_inspection_mismatch", f"{phase}.{field}: {membership.get(field)!r}")
    if membership.get("metadata_version") != catalog.get("metadata_version"):
        issue("metadata_version_mismatch", phase)
    if not isinstance(membership.get("status_version"), int) or membership.get("status_version", 0) <= 0:
        issue("status_version_invalid", phase)

    keys = inspection.get("keys", {})
    expected_keys = {
        "catalog": expected["catalog_records"],
        "decode_rejections": 0,
        "outside_region": 0,
        "secondary_indexes": expected["secondary_index_keys"],
    }
    for field, value in expected_keys.items():
        if keys.get(field) != value:
            issue("key_inspection_mismatch", f"{phase}.{field}: {keys.get(field)!r}")
    row_keys = keys.get("rows")
    total_keys = keys.get("total")
    if not integer_in_closed_range(row_keys, expected["row_keys"]):
        issue("key_inspection_mismatch", f"{phase}.rows: {row_keys!r}")
    if not integer_in_closed_range(total_keys, expected["total_keys"]):
        issue("key_inspection_mismatch", f"{phase}.total: {total_keys!r}")
    if keys.get("decoded") != total_keys:
        issue("key_inspection_mismatch", f"{phase}.decoded: {keys.get('decoded')!r}")
    if (
        isinstance(row_keys, int)
        and isinstance(total_keys, int)
        and total_keys != row_keys + expected["secondary_index_keys"] + expected["catalog_records"]
    ):
        issue("key_count_inconsistent", phase)

    rows_by_table = inspection.get("rows_by_table")
    expected_rows = expected["rows_by_table"]
    if not isinstance(rows_by_table, dict) or set(rows_by_table) != set(expected_rows):
        issue("row_count_mismatch", phase)
    else:
        for table, table_expected in expected_rows.items():
            actual = rows_by_table.get(table)
            if isinstance(table_expected, dict):
                valid = integer_in_closed_range(actual, table_expected)
            else:
                valid = actual == table_expected
            if not valid:
                issue("row_count_mismatch", f"{phase}.{table}: {actual!r}")
        if isinstance(row_keys, int) and sum(rows_by_table.values()) != row_keys:
            issue("row_count_mismatch", f"{phase}: table sum differs from row-key count")

    region = inspection.get("region", {})
    if (
        not isinstance(region.get("region_id"), int)
        or region.get("region_id", 0) <= 0
        or region.get("region_id") != membership.get("region_id")
        or keys.get("region_ids") != [region.get("region_id")]
    ):
        issue("region_identity_mismatch", phase)
    if (
        not isinstance(region.get("shard_id"), int)
        or region.get("shard_id", 0) <= 0
        or region.get("shard_id") != membership.get("shard_id")
    ):
        issue("shard_identity_mismatch", phase)
    if region.get("contains_complete_group_range") is not True or region.get("split_count") != 0:
        issue("group_locality_mismatch", phase)


def integer_in_closed_range(value: Any, bounds: dict[str, Any]) -> bool:
    """Returns whether a non-boolean integer is inside an exact closed interval."""
    return (
        isinstance(value, int)
        and not isinstance(value, bool)
        and isinstance(bounds, dict)
        and isinstance(bounds.get("minimum"), int)
        and isinstance(bounds.get("maximum"), int)
        and bounds["minimum"] <= value <= bounds["maximum"]
    )


def validate_gate_u6_counters(
    counters: dict[str, Any],
    inspection: dict[str, Any],
    config: dict[str, Any],
    issue: Any,
    *,
    expected_check_executions: dict[str, list[int]] | None = None,
) -> None:
    expected = config["gate_u6"]["expected"]
    phase_check_executions = expected_check_executions or {}
    for phase in ("prepare", "standalone_check", "after_restart_check"):
        evidence = counters.get(phase, {})
        if evidence.get("valid") is not True:
            issue("counter_epoch_invalid", f"{phase}: {evidence.get('valid')!r}")
        if evidence.get("u3_ready_regions") != 1:
            issue("u3_region_count_mismatch", f"{phase}: {evidence.get('u3_ready_regions')!r}")
        if evidence.get("two_pc_commits") != 0:
            issue("successful_two_pc", f"{phase}: {evidence.get('two_pc_commits')!r}")
        if evidence.get("internal_execution_rpcs") != 0:
            issue("non_raft_internal_rpc", f"{phase}: {evidence.get('internal_execution_rpcs')!r}")
        refills = evidence.get("pd_refills", {})
        if refills != {"object_id": 0, "table_group": 0, "timestamp": 0}:
            issue("pd_refill", f"{phase}: {refills!r}")
        residue = evidence.get("residue", {})
        if residue != {"callbacks": 0, "ddl_active": 0, "ddl_waiting": 0, "sessions": 0, "transactions": 0}:
            issue("runtime_residue", f"{phase}: {residue!r}")
        expected_executions = phase_check_executions.get(phase, [100] * 12)
        if evidence.get("check_executions") != expected_executions:
            issue("check_counter_mismatch", f"{phase}: {evidence.get('check_executions')!r}")

    prepare = counters.get("prepare", {})
    insert_statements = prepare.get("insert_statements")
    if not isinstance(insert_statements, int) or insert_statements <= 0:
        issue("missing_insert_statements", repr(insert_statements))
    else:
        ddl_commits = prepare.get("ddl_commits")
        if ddl_commits != 10:
            issue("ddl_commit_count_mismatch", repr(ddl_commits))
            ddl_commits = 0
        expected_catalog_commits = expected["databases"] + 2 * expected["tables"]
        if prepare.get("catalog_one_pc_commits") != expected_catalog_commits:
            issue(
                "catalog_one_pc_count_mismatch",
                repr(prepare.get("catalog_one_pc_commits")),
            )
        expected_commits = insert_statements + expected_catalog_commits
        if prepare.get("one_participant_commits") != expected_commits:
            issue("participant_count_mismatch", repr(prepare.get("one_participant_commits")))
        if prepare.get("one_pc_commits") != expected_commits:
            issue("one_pc_count_mismatch", repr(prepare.get("one_pc_commits")))
    inspected_rows = inspection.get("keys", {}).get("rows")
    if prepare.get("insert_rows") != inspected_rows or not integer_in_closed_range(
        prepare.get("insert_rows"), expected["row_keys"]
    ):
        issue("insert_row_count_mismatch", repr(prepare.get("insert_rows")))
    if (
        not isinstance(inspected_rows, int)
        or prepare.get("insert_mutations") != inspected_rows + expected["secondary_index_keys"]
    ):
        issue("insert_mutation_count_mismatch", repr(prepare.get("insert_mutations")))


def validate_gate_u6_resources(
    resources: dict[str, Any], config: dict[str, Any], issue: Any
) -> None:
    cgroup = resources.get("cgroup", {})
    if cgroup.get("memory_max_bytes") != config["resource_policy"]["memory_max_bytes"]:
        issue("cgroup_memory_limit_mismatch", repr(cgroup.get("memory_max_bytes")))
    before = cgroup.get("events_before", {})
    after = cgroup.get("events_after", {})
    delta = cgroup.get("events_delta", {})
    if not isinstance(before, dict) or not isinstance(after, dict) or not isinstance(delta, dict):
        issue("invalid_cgroup_events", "events must be objects")
    else:
        keys = set(before) | set(after)
        calculated = {key: int(after.get(key, 0)) - int(before.get(key, 0)) for key in keys}
        if calculated != delta:
            issue("cgroup_event_delta_mismatch", json.dumps({"actual": delta, "expected": calculated}))
        unexpected = {key: delta.get(key) for key in ("oom", "oom_kill", "oom_group_kill") if delta.get(key) != 0}
        if unexpected:
            issue("cgroup_oom_delta", json.dumps(unexpected, sort_keys=True))

    rss = resources.get("rss", {})
    idle = rss.get("idle_bytes")
    peak = rss.get("stress_peak_bytes")
    increment = rss.get("increment_bytes")
    limit = config["gate_u6"]["process_rss_increment_limit_bytes"]
    if not isinstance(idle, int) or not isinstance(peak, int) or peak < idle:
        issue("invalid_rss_evidence", json.dumps(rss, sort_keys=True))
    elif increment != peak - idle:
        issue("rss_increment_mismatch", json.dumps(rss, sort_keys=True))
    elif increment > limit:
        issue("rss_increment_exceeded", f"{increment} > {limit}")
    sql_retained = resources.get("sql_retained_memory", {})
    if sql_retained != {
        "budget_bytes": config["gate_u6"]["sql_retained_memory_budget_bytes"],
        "evidence": "validated_config_bounds",
    }:
        issue("invalid_sql_retained_memory", json.dumps(sql_retained, sort_keys=True))
    stress = resources.get("stress", {})
    if stress != {
        "batch_rows": config["gate_u6"]["stress"]["batch_rows"],
        "completed": True,
        "threads": MAX_TPCC_THREADS,
    }:
        issue("invalid_memory_stress", json.dumps(stress, sort_keys=True))
    capacity = resources.get("capacity", {})
    if capacity.get("state") != "fresh" or capacity.get("admitted") is not True:
        issue("capacity_not_fresh", json.dumps(capacity, sort_keys=True))
    if not isinstance(resources.get("telemetry_samples"), int) or resources.get("telemetry_samples", 0) < 1:
        issue("missing_resource_telemetry", repr(resources.get("telemetry_samples")))


def validate_gate_u6_telemetry(
    bundle: Path,
    resources: dict[str, Any],
    issue: Any,
) -> None:
    """Validates phase coverage and derives the sealed RSS peak from raw samples."""
    samples: list[dict[str, Any]] = []
    for line_number, line in enumerate((bundle / "telemetry.jsonl").read_text().splitlines(), 1):
        try:
            sample = json.loads(line)
        except json.JSONDecodeError as error:
            issue("invalid_resource_telemetry", f"line {line_number}: {error}")
            continue
        if not isinstance(sample, dict):
            issue("invalid_resource_telemetry", f"line {line_number}: object required")
            continue
        samples.append(sample)

    if resources.get("telemetry_samples") != len(samples):
        issue(
            "telemetry_sample_count_mismatch",
            f"{resources.get('telemetry_samples')!r} != {len(samples)}",
        )

    required_phases = {
        "check",
        "prepare",
        "restart-check",
        "table-group-inspect-after",
        "table-group-inspect-before",
    }
    observed_phases: set[str] = set()
    rss_values: list[int] = []
    for index, sample in enumerate(samples, 1):
        phase = sample.get("phase")
        if isinstance(phase, str):
            observed_phases.add(phase)
        else:
            issue("invalid_resource_telemetry", f"sample {index}: phase")
        cse = sample.get("cse")
        status = cse.get("status") if isinstance(cse, dict) else None
        rss = status.get("VmRSS") if isinstance(status, dict) else None
        if not isinstance(rss, int) or isinstance(rss, bool) or rss <= 0:
            issue("invalid_resource_telemetry", f"sample {index}: CSE VmRSS")
        else:
            rss_values.append(rss)
    missing_phases = sorted(required_phases - observed_phases)
    if missing_phases:
        issue("incomplete_resource_telemetry", repr(missing_phases))
    if not rss_values:
        issue("missing_resource_telemetry", "no positive CSE RSS sample")
        return
    sealed_peak = resources.get("rss", {}).get("stress_peak_bytes")
    observed_peak = max(rss_values)
    if sealed_peak != observed_peak:
        issue("rss_telemetry_peak_mismatch", f"{sealed_peak!r} != {observed_peak}")


def validate_gate_u6_processes(documents: dict[str, Any], issue: Any) -> None:
    prohibited = {"tidb-server", "tiproxy"}

    def counts(name: str) -> dict[str, int]:
        processes = documents[name].get("processes")
        if not isinstance(processes, list):
            issue("invalid_process_inventory", name)
            return {}
        result: dict[str, int] = {}
        for process in processes:
            if not isinstance(process, dict) or not isinstance(process.get("command"), str):
                issue("invalid_process_record", f"{name}: {process!r}")
                continue
            command = process["command"]
            result[command] = result.get(command, 0) + 1
            if command in prohibited:
                issue("prohibited_process", f"{name}: {command}")
        return result

    for name in ("processes-active.json", "processes-restarted.json"):
        inventory = counts(name)
        if inventory.get("pd-server") != 1 or inventory.get("tikv-server") != 1:
            issue("topology_process_count", f"{name}: {inventory!r}")
        if inventory.get("go-tpc", 0) != 0:
            issue("residual_load_generator", f"{name}: {inventory.get('go-tpc')}")
    workload = counts("processes-workload.json")
    if workload.get("pd-server") != 1 or workload.get("tikv-server") != 1:
        issue("topology_process_count", f"processes-workload.json: {workload!r}")
    if workload.get("go-tpc") != 1:
        issue("load_generator_count", repr(workload.get("go-tpc")))

    cleanup = documents["processes-cleanup.json"].get("processes")
    if not isinstance(cleanup, list):
        issue("invalid_process_inventory", "processes-cleanup.json")
    else:
        remaining = [process for process in cleanup if isinstance(process, dict) and process.get("owned") is True]
        if remaining:
            issue("owned_process_residue", json.dumps(remaining, sort_keys=True))


def compare_component_processes(bundle: Path, issue: Any) -> None:
    before_path = bundle / "processes-before.json"
    after_path = bundle / "processes-after.json"
    if not before_path.is_file() or not after_path.is_file():
        return
    try:
        before = read_json(before_path)
        after = read_json(after_path)
    except HarnessError as error:
        issue("invalid_process_inventory", str(error))
        return
    component_names = {"pd-server", "tidb-server", "tikv-server"}

    def fingerprint(processes: Any) -> set[tuple[int, str, str]]:
        if not isinstance(processes, list):
            return set()
        return {
            (process.get("pid"), process.get("command"), process.get("args"))
            for process in processes
            if isinstance(process, dict) and process.get("command") in component_names
        }

    before_components = fingerprint(before)
    after_components = fingerprint(after)
    if before_components != after_components:
        issue(
            "component_process_drift",
            json.dumps(
                {
                    "after": sorted(after_components),
                    "before": sorted(before_components),
                },
                sort_keys=True,
            ),
        )


def validate_command_artifacts(bundle: Path, issue: Any) -> None:
    for operation in ("benchmark", "postcheck", "precheck", "warmup"):
        metadata_path = bundle / f"{operation}.command.json"
        stdout_path = bundle / f"{operation}.stdout"
        stderr_path = bundle / f"{operation}.stderr"
        if not metadata_path.is_file() or not stdout_path.is_file() or not stderr_path.is_file():
            continue
        try:
            metadata = read_json(metadata_path)
        except HarnessError as error:
            issue("invalid_command_metadata", str(error))
            continue
        expected_hashes = {
            "stdout_sha256": sha256_file(stdout_path),
            "stderr_sha256": sha256_file(stderr_path),
        }
        for field, expected in expected_hashes.items():
            if metadata.get(field) != expected:
                issue(f"{operation}_{field}_mismatch", f"expected {expected}")
        if metadata.get("timed_out") is not False:
            issue(f"{operation}_timeout", repr(metadata.get("timed_out")))
        if operation in {"benchmark", "warmup"}:
            flattened_command = " ".join(str(value) for value in metadata.get("argv", []))
            if " bench:v1.12.0 tpcc run " not in f" {flattened_command} ":
                issue(f"{operation}_benchmark_component_mismatch", flattened_command)
        minimum_seconds = {"benchmark": 1800, "warmup": 600}.get(operation)
        if minimum_seconds is not None and metadata.get("elapsed_seconds", 0) + 5 < minimum_seconds:
            issue(f"{operation}_too_short", f"elapsed {metadata.get('elapsed_seconds')}")


def safe_relative_path(value: str) -> PurePosixPath:
    path = PurePosixPath(value)
    normalized = PurePosixPath(os.path.normpath(value))
    if path.is_absolute() or normalized == PurePosixPath("..") or ".." in normalized.parts:
        raise HarnessError(f"path is not bundle-relative: {value}")
    return normalized


def command_remote_seal(args: argparse.Namespace, _config: dict[str, Any]) -> None:
    bundle = Path(args.bundle)
    if not bundle.is_dir():
        raise HarnessError(f"bundle does not exist: {bundle}")
    index_path = bundle / "bundle-index.json"
    if index_path.exists():
        issues = bundle_validation_issues(bundle)
        if issues:
            raise HarnessError("existing sealed bundle is invalid: " + json.dumps(issues, sort_keys=True))
        print(json.dumps(read_json(index_path), sort_keys=True))
        return
    index = build_bundle_index(bundle)
    atomic_write_json(index_path, index)
    print(json.dumps(index, sort_keys=True))


def command_remote_validate(args: argparse.Namespace, _config: dict[str, Any]) -> None:
    issues = bundle_validation_issues(Path(args.bundle))
    result = {
        "schema_version": "1.0",
        "validated_at": utc_now(),
        "valid": not issues,
        "violations": issues,
    }
    print(json.dumps(result, sort_keys=True))
    if issues:
        raise SystemExit(1)


def command_gate_f1_remote_seal(args: argparse.Namespace, config: dict[str, Any]) -> None:
    bundle = Path(args.bundle)
    if not bundle.is_dir():
        raise HarnessError(f"Gate F1 bundle does not exist: {bundle}")
    index_path = bundle / "bundle-index.json"
    if index_path.exists():
        issues = gate_f1_bundle_validation_issues(bundle, config)
        if issues:
            raise HarnessError(
                "existing sealed Gate F1 bundle is invalid: " + json.dumps(issues, sort_keys=True)
            )
        print(json.dumps(read_json(index_path), sort_keys=True))
        return
    index = build_bundle_index(bundle)
    atomic_write_json(index_path, index)
    print(json.dumps(index, sort_keys=True))


def command_gate_f1_remote_validate(args: argparse.Namespace, config: dict[str, Any]) -> None:
    issues = gate_f1_bundle_validation_issues(Path(args.bundle), config)
    manifest: dict[str, Any] = {}
    with contextlib.suppress(HarnessError):
        manifest = read_json(Path(args.bundle) / "run-manifest.json")
    result = {
        "gate_eligible": manifest.get("gate_eligible") is True,
        "schema_version": "1.0",
        "validated_at": utc_now(),
        "valid": not issues,
        "violations": issues,
    }
    print(json.dumps(result, sort_keys=True))
    if issues:
        raise SystemExit(1)


def command_gate_u6_remote_seal(args: argparse.Namespace, config: dict[str, Any]) -> None:
    bundle = Path(args.bundle)
    if not bundle.is_dir():
        raise HarnessError(f"Gate U6 bundle does not exist: {bundle}")
    index_path = bundle / "bundle-index.json"
    if index_path.exists():
        issues = gate_u6_bundle_validation_issues(bundle, config)
        if issues:
            raise HarnessError(
                "existing sealed Gate U6 bundle is invalid: " + json.dumps(issues, sort_keys=True)
            )
        print(json.dumps(read_json(index_path), sort_keys=True))
        return
    index = build_bundle_index(bundle)
    atomic_write_json(index_path, index)
    issues = gate_u6_bundle_validation_issues(bundle, config)
    if issues:
        index_path.unlink(missing_ok=True)
        raise HarnessError("Gate U6 bundle is invalid: " + json.dumps(issues, sort_keys=True))
    print(json.dumps(index, sort_keys=True))


def command_gate_u6_remote_validate(args: argparse.Namespace, config: dict[str, Any]) -> None:
    issues = gate_u6_bundle_validation_issues(Path(args.bundle), config)
    result = {
        "gate_eligible": not issues,
        "schema_version": "1.0",
        "validated_at": utc_now(),
        "valid": not issues,
        "violations": issues,
    }
    print(json.dumps(result, sort_keys=True))
    if issues:
        raise SystemExit(1)


def command_gate_u7_remote_seal(args: argparse.Namespace, config: dict[str, Any]) -> None:
    bundle = Path(args.bundle)
    if not bundle.is_dir():
        raise HarnessError(f"Gate U7 bundle does not exist: {bundle}")
    index_path = bundle / "bundle-index.json"
    if index_path.exists():
        issues = gate_u7_bundle_validation_issues(bundle, config)
        if issues:
            raise HarnessError(
                "existing sealed Gate U7 bundle is invalid: " + json.dumps(issues, sort_keys=True)
            )
        print(json.dumps(read_json(index_path), sort_keys=True))
        return
    atomic_write_json(index_path, build_bundle_index(bundle))
    issues = gate_u7_bundle_validation_issues(bundle, config)
    if issues:
        index_path.unlink(missing_ok=True)
        raise HarnessError("Gate U7 bundle is invalid: " + json.dumps(issues, sort_keys=True))
    print(json.dumps(read_json(index_path), sort_keys=True))


def command_gate_u7_remote_validate(args: argparse.Namespace, config: dict[str, Any]) -> None:
    bundle = Path(args.bundle)
    issues = gate_u7_bundle_validation_issues(bundle, config)
    manifest: dict[str, Any] = {}
    with contextlib.suppress(HarnessError):
        manifest = read_json(bundle / "run-manifest.json")
    result = {
        "gate_eligible": not issues and manifest.get("gate_eligible") is True,
        "schema_version": "1.0",
        "validated_at": utc_now(),
        "valid": not issues,
        "violations": issues,
    }
    print(json.dumps(result, sort_keys=True))
    if issues:
        raise SystemExit(1)


def resolve_run_bundle(config: dict[str, Any], run: str) -> PurePosixPath:
    context = ensure_experiment(config)
    bundle = safe_remote_path(context["artifact_root"], f"runs/{run}")
    if PurePosixPath(context["artifact_root"]) not in bundle.parents:
        raise HarnessError("run bundle must be below the active experiment")
    return bundle


def command_seal(args: argparse.Namespace, config: dict[str, Any]) -> None:
    verify_remote_host(config)
    bundle = resolve_run_bundle(config, args.run)
    remote_config = remote_cse_script(config).parent / "config/baseline.json"
    result = remote_command(
        config,
        [
            "python3",
            str(remote_cse_script(config)),
            "_remote-seal",
            "--config",
            str(remote_config),
            "--bundle",
            str(bundle),
        ],
    )
    require_success(result, "seal run bundle")
    print(json.dumps(json.loads(result.stdout), indent=2, sort_keys=True))


def command_validate(args: argparse.Namespace, config: dict[str, Any]) -> None:
    verify_remote_host(config)
    bundle = resolve_run_bundle(config, args.run)
    remote_config = remote_cse_script(config).parent / "config/baseline.json"
    result = remote_command(
        config,
        [
            "python3",
            str(remote_cse_script(config)),
            "_remote-validate",
            "--config",
            str(remote_config),
            "--bundle",
            str(bundle),
        ],
    )
    if result.stdout:
        validation = json.loads(result.stdout)
        print(json.dumps(validation, indent=2, sort_keys=True))
        context = ensure_experiment(config)
        validation_path = PurePosixPath(context["artifact_root"]) / "ledger" / f"validation-{args.run}.json"
        remote_write_json(config, validation_path, validation)
    require_success(result, "validate run bundle")


def command_gate_f1_seal(args: argparse.Namespace, config: dict[str, Any]) -> None:
    verify_remote_host(config)
    bundle = gate_f1_bundle(config, args.run)
    result = remote_command(
        config,
        [
            "python3",
            str(remote_cse_script(config)),
            "_gate-f1-remote-seal",
            "--config",
            str(gate_f1_remote_config(config)),
            "--bundle",
            str(bundle),
        ],
    )
    require_success(result, "seal Gate F1 bundle")
    print(json.dumps(json.loads(result.stdout), indent=2, sort_keys=True))


def command_gate_f1_validate(args: argparse.Namespace, config: dict[str, Any]) -> None:
    verify_remote_host(config)
    bundle = gate_f1_bundle(config, args.run)
    result = remote_command(
        config,
        [
            "python3",
            str(remote_cse_script(config)),
            "_gate-f1-remote-validate",
            "--config",
            str(gate_f1_remote_config(config)),
            "--bundle",
            str(bundle),
        ],
    )
    if result.stdout:
        print(json.dumps(json.loads(result.stdout), indent=2, sort_keys=True))
    require_success(result, "validate Gate F1 bundle")


def gate_u6_bundle(config: dict[str, Any], run: str) -> PurePosixPath:
    root = PurePosixPath(config["gate_u6"]["evidence_root"])
    bundle = safe_remote_path(config["paths"]["remote_root"], str(root / run))
    if root not in bundle.parents:
        raise HarnessError("Gate U6 bundle must be below the configured evidence root")
    return bundle


def gate_u6_remote_config(config: dict[str, Any]) -> PurePosixPath:
    return remote_cse_script(config).parent / "config/gate-u6.json"


def command_gate_u6_seal(args: argparse.Namespace, config: dict[str, Any]) -> None:
    verify_remote_host(config)
    bundle = gate_u6_bundle(config, args.run)
    result = remote_command(
        config,
        [
            "python3",
            str(remote_cse_script(config)),
            "_gate-u6-remote-seal",
            "--config",
            str(gate_u6_remote_config(config)),
            "--bundle",
            str(bundle),
        ],
    )
    require_success(result, "seal Gate U6 bundle")
    print(json.dumps(json.loads(result.stdout), indent=2, sort_keys=True))


def command_gate_u6_smoke(args: argparse.Namespace, config: dict[str, Any]) -> None:
    verify_remote_host(config)
    result = remote_command(
        config,
        [
            "python3",
            str(remote_cse_script(config)),
            "_gate-u6-remote-smoke",
            "--config",
            str(gate_u6_remote_config(config)),
            "--run",
            args.run,
        ],
        timeout=10 * 60,
    )
    if result.stdout:
        with contextlib.suppress(json.JSONDecodeError):
            print(json.dumps(json.loads(result.stdout), indent=2, sort_keys=True))
    require_success(result, "run Gate U6 topology smoke")


def command_gate_u6_run(args: argparse.Namespace, config: dict[str, Any]) -> None:
    verify_remote_host(config)
    result = remote_command(
        config,
        [
            "python3",
            str(remote_cse_script(config)),
            "_gate-u6-remote-run",
            "--config",
            str(gate_u6_remote_config(config)),
            "--run",
            args.run,
        ],
        timeout=3 * 3600,
    )
    if result.stdout:
        with contextlib.suppress(json.JSONDecodeError):
            print(json.dumps(json.loads(result.stdout), indent=2, sort_keys=True))
    require_success(result, "run Gate U6")


def command_gate_u6_validate(args: argparse.Namespace, config: dict[str, Any]) -> None:
    verify_remote_host(config)
    bundle = gate_u6_bundle(config, args.run)
    result = remote_command(
        config,
        [
            "python3",
            str(remote_cse_script(config)),
            "_gate-u6-remote-validate",
            "--config",
            str(gate_u6_remote_config(config)),
            "--bundle",
            str(bundle),
        ],
    )
    if result.stdout:
        print(json.dumps(json.loads(result.stdout), indent=2, sort_keys=True))
    require_success(result, "validate Gate U6 bundle")


def gate_u7_bundle(config: dict[str, Any], run: str) -> PurePosixPath:
    root = PurePosixPath(config["gate_u7"]["evidence_root"])
    bundle = safe_remote_path(config["paths"]["remote_root"], str(root / run))
    if root not in bundle.parents:
        raise HarnessError("Gate U7 bundle must be below the configured evidence root")
    return bundle


def gate_u7_remote_config(config: dict[str, Any]) -> PurePosixPath:
    root = config["paths"]["remote_root"]
    return safe_remote_path(
        root,
        str(
            PurePosixPath(root)
            / "control"
            / "gate-u7-configs"
            / f"{sha256_json(config)}.json"
        ),
    )


def materialize_gate_u7_remote_config(config: dict[str, Any]) -> PurePosixPath:
    path = gate_u7_remote_config(config)
    remote_write_json(config, path, config)
    return path


def command_gate_u7_seal(args: argparse.Namespace, config: dict[str, Any]) -> None:
    verify_remote_host(config)
    bundle = gate_u7_bundle(config, args.run)
    remote_config = materialize_gate_u7_remote_config(config)
    result = remote_command(
        config,
        [
            "python3",
            str(remote_cse_script(config)),
            "_gate-u7-remote-seal",
            "--config",
            str(remote_config),
            "--bundle",
            str(bundle),
        ],
    )
    require_success(result, "seal Gate U7 bundle")
    print(json.dumps(json.loads(result.stdout), indent=2, sort_keys=True))


def command_gate_u7_run(args: argparse.Namespace, config: dict[str, Any]) -> None:
    verify_remote_host(config)
    remote_config = materialize_gate_u7_remote_config(config)
    result = remote_command(
        config,
        [
            "timeout",
            "--signal=TERM",
            f"--kill-after={GATE_U7_REMOTE_RUN_KILL_AFTER_SECONDS}s",
            f"{GATE_U7_REMOTE_RUN_TIMEOUT_SECONDS}s",
            "python3",
            str(remote_cse_script(config)),
            "_gate-u7-remote-run",
            "--config",
            str(remote_config),
            "--run",
            args.run,
            "--profile",
            args.profile,
        ],
        timeout=GATE_U7_LOCAL_RUN_TIMEOUT_SECONDS,
    )
    if result.stdout:
        with contextlib.suppress(json.JSONDecodeError):
            print(json.dumps(json.loads(result.stdout), indent=2, sort_keys=True))
    require_success(result, "run Gate U7")


def command_gate_u7_validate(args: argparse.Namespace, config: dict[str, Any]) -> None:
    verify_remote_host(config)
    bundle = gate_u7_bundle(config, args.run)
    remote_config = materialize_gate_u7_remote_config(config)
    result = remote_command(
        config,
        [
            "python3",
            str(remote_cse_script(config)),
            "_gate-u7-remote-validate",
            "--config",
            str(remote_config),
            "--bundle",
            str(bundle),
        ],
    )
    if result.stdout:
        print(json.dumps(json.loads(result.stdout), indent=2, sort_keys=True))
    require_success(result, "validate Gate U7 bundle")


def tpcc_threads(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError("threads must be an integer") from error
    if parsed < 1 or parsed > MAX_TPCC_THREADS:
        raise argparse.ArgumentTypeError("threads must be between 1 and 16")
    if parsed not in {4, 8, 16}:
        raise argparse.ArgumentTypeError("threads must be one of 4, 8, or 16")
    return parsed


def default_config_path() -> Path:
    return Path(__file__).resolve().parent / "config/baseline.json"


def default_gate_f1_config_path() -> Path:
    return Path(__file__).resolve().parent / "config/gate-f1.json"


def default_gate_u6_config_path() -> Path:
    return Path(__file__).resolve().parent / "config/gate-u6.json"


def default_gate_u7_config_path() -> Path:
    return Path(__file__).resolve().parent / "config/gate-u7.json"


def add_config_argument(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--config", type=Path, default=default_config_path())


def add_gate_f1_config_argument(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--config", type=Path, default=default_gate_f1_config_path())
    parser.set_defaults(config_loader=load_gate_f1_config)


def add_gate_u6_config_argument(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--config", type=Path, default=default_gate_u6_config_path())
    parser.set_defaults(config_loader=load_gate_u6_config)


def add_gate_u7_config_argument(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--config", type=Path, default=default_gate_u7_config_path())
    parser.set_defaults(config_loader=load_gate_u7_config)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Reproducible 16-thread Table Group Milestone-1 benchmark harness"
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    pin = subparsers.add_parser("pin", help="verify source pins and the generated-path allowlist")
    add_config_argument(pin)
    pin.add_argument("--output")
    pin.set_defaults(handler=command_pin)

    bootstrap = subparsers.add_parser("bootstrap", help="install pinned remote tools")
    add_config_argument(bootstrap)
    bootstrap.set_defaults(handler=command_bootstrap)

    sync = subparsers.add_parser("sync", help="synchronize clean worktrees")
    add_config_argument(sync)
    sync.set_defaults(handler=command_sync)

    preflight = subparsers.add_parser("preflight", help="validate the remote host")
    add_config_argument(preflight)
    preflight.set_defaults(handler=command_preflight)

    topology = subparsers.add_parser("topology", help="manage the baseline topology")
    add_config_argument(topology)
    topology.add_argument("action", choices=("start", "status", "stop"))
    topology.set_defaults(handler=command_topology)

    prepare = subparsers.add_parser("prepare", help="prepare the 100-warehouse dataset")
    add_config_argument(prepare)
    prepare.add_argument("--threads", type=tpcc_threads, default=MAX_TPCC_THREADS)
    prepare.set_defaults(handler=command_prepare)

    check = subparsers.add_parser("check", help="check the TPCC dataset")
    add_config_argument(check)
    check.add_argument("--threads", type=tpcc_threads, default=MAX_TPCC_THREADS)
    check.add_argument("--label", required=True)
    check.set_defaults(handler=command_check)

    run = subparsers.add_parser("run", help="run the fixed primary profile")
    add_config_argument(run)
    run.add_argument("--threads", type=tpcc_threads, default=MAX_TPCC_THREADS)
    run.add_argument("--side", choices=("baseline", "candidate"), default="baseline")
    run.set_defaults(handler=command_run)

    seal = subparsers.add_parser("seal", help="seal one immutable run bundle")
    add_config_argument(seal)
    seal.add_argument("--run", required=True)
    seal.set_defaults(handler=command_seal)

    validate = subparsers.add_parser("validate", help="validate one sealed run bundle")
    add_config_argument(validate)
    validate.add_argument("--run", required=True)
    validate.set_defaults(handler=command_validate)

    gate_run = subparsers.add_parser("gate-f1-run", help="run the 16-client local transaction probe")
    add_gate_f1_config_argument(gate_run)
    gate_run.add_argument("--profile", choices=("smoke", "formal"), required=True)
    gate_run.set_defaults(handler=command_gate_f1_run)

    gate_seal = subparsers.add_parser("gate-f1-seal", help="seal one Gate F1 bundle")
    add_gate_f1_config_argument(gate_seal)
    gate_seal.add_argument("--run", required=True)
    gate_seal.set_defaults(handler=command_gate_f1_seal)

    gate_validate = subparsers.add_parser("gate-f1-validate", help="validate one Gate F1 bundle")
    add_gate_f1_config_argument(gate_validate)
    gate_validate.add_argument("--run", required=True)
    gate_validate.set_defaults(handler=command_gate_f1_validate)

    gate_u6_run = subparsers.add_parser("gate-u6-run", help="run and seal one direct Gate U6 bundle")
    add_gate_u6_config_argument(gate_u6_run)
    gate_u6_run.add_argument("--run", required=True)
    gate_u6_run.set_defaults(handler=command_gate_u6_run)

    gate_u6_smoke = subparsers.add_parser(
        "gate-u6-smoke", help="run one isolated Gate U6 topology smoke"
    )
    add_gate_u6_config_argument(gate_u6_smoke)
    gate_u6_smoke.add_argument("--run", required=True)
    gate_u6_smoke.set_defaults(handler=command_gate_u6_smoke)

    gate_u6_seal = subparsers.add_parser("gate-u6-seal", help="seal one direct Gate U6 bundle")
    add_gate_u6_config_argument(gate_u6_seal)
    gate_u6_seal.add_argument("--run", required=True)
    gate_u6_seal.set_defaults(handler=command_gate_u6_seal)

    gate_u6_validate = subparsers.add_parser(
        "gate-u6-validate", help="validate one direct Gate U6 bundle"
    )
    add_gate_u6_config_argument(gate_u6_validate)
    gate_u6_validate.add_argument("--run", required=True)
    gate_u6_validate.set_defaults(handler=command_gate_u6_validate)

    gate_u7_run = subparsers.add_parser("gate-u7-run", help="run and seal one direct Gate U7 bundle")
    add_gate_u7_config_argument(gate_u7_run)
    gate_u7_run.add_argument("--run", required=True)
    gate_u7_run.add_argument("--profile", choices=("formal", "mechanics"), required=True)
    gate_u7_run.set_defaults(handler=command_gate_u7_run)

    gate_u7_seal = subparsers.add_parser("gate-u7-seal", help="seal one direct Gate U7 bundle")
    add_gate_u7_config_argument(gate_u7_seal)
    gate_u7_seal.add_argument("--run", required=True)
    gate_u7_seal.set_defaults(handler=command_gate_u7_seal)

    gate_u7_validate = subparsers.add_parser(
        "gate-u7-validate", help="validate one direct Gate U7 bundle"
    )
    add_gate_u7_config_argument(gate_u7_validate)
    gate_u7_validate.add_argument("--run", required=True)
    gate_u7_validate.set_defaults(handler=command_gate_u7_validate)

    remote_preflight_parser = subparsers.add_parser("_remote-preflight")
    add_config_argument(remote_preflight_parser)
    remote_preflight_parser.set_defaults(handler=command_remote_preflight)

    collect = subparsers.add_parser("_remote-collect")
    add_config_argument(collect)
    collect.add_argument("--output", required=True)
    collect.add_argument("--stop-file", required=True)
    collect.add_argument("--interval", type=int, required=True)
    collect.add_argument("--maximum-seconds", type=int, required=True)
    collect.set_defaults(handler=command_remote_collect)

    remote_seal = subparsers.add_parser("_remote-seal")
    add_config_argument(remote_seal)
    remote_seal.add_argument("--bundle", required=True)
    remote_seal.set_defaults(handler=command_remote_seal)

    remote_validate = subparsers.add_parser("_remote-validate")
    add_config_argument(remote_validate)
    remote_validate.add_argument("--bundle", required=True)
    remote_validate.set_defaults(handler=command_remote_validate)

    gate_source = subparsers.add_parser("_gate-f1-source-manifest")
    add_gate_f1_config_argument(gate_source)
    gate_source.add_argument("--output", required=True)
    gate_source.set_defaults(handler=command_gate_f1_source_manifest)

    gate_remote_seal = subparsers.add_parser("_gate-f1-remote-seal")
    add_gate_f1_config_argument(gate_remote_seal)
    gate_remote_seal.add_argument("--bundle", required=True)
    gate_remote_seal.set_defaults(handler=command_gate_f1_remote_seal)

    gate_remote_validate = subparsers.add_parser("_gate-f1-remote-validate")
    add_gate_f1_config_argument(gate_remote_validate)
    gate_remote_validate.add_argument("--bundle", required=True)
    gate_remote_validate.set_defaults(handler=command_gate_f1_remote_validate)

    gate_u6_source = subparsers.add_parser("_gate-u6-source-manifest")
    add_gate_u6_config_argument(gate_u6_source)
    gate_u6_source.add_argument("--output", required=True)
    gate_u6_source.set_defaults(handler=command_gate_u6_source_manifest)

    gate_u6_remote_run = subparsers.add_parser("_gate-u6-remote-run")
    add_gate_u6_config_argument(gate_u6_remote_run)
    gate_u6_remote_run.add_argument("--run", required=True)
    gate_u6_remote_run.set_defaults(handler=command_gate_u6_remote_run)

    gate_u6_remote_smoke = subparsers.add_parser("_gate-u6-remote-smoke")
    add_gate_u6_config_argument(gate_u6_remote_smoke)
    gate_u6_remote_smoke.add_argument("--run", required=True)
    gate_u6_remote_smoke.set_defaults(handler=command_gate_u6_remote_smoke)

    gate_u6_remote_seal = subparsers.add_parser("_gate-u6-remote-seal")
    add_gate_u6_config_argument(gate_u6_remote_seal)
    gate_u6_remote_seal.add_argument("--bundle", required=True)
    gate_u6_remote_seal.set_defaults(handler=command_gate_u6_remote_seal)

    gate_u6_remote_validate = subparsers.add_parser("_gate-u6-remote-validate")
    add_gate_u6_config_argument(gate_u6_remote_validate)
    gate_u6_remote_validate.add_argument("--bundle", required=True)
    gate_u6_remote_validate.set_defaults(handler=command_gate_u6_remote_validate)

    gate_u7_remote_run = subparsers.add_parser("_gate-u7-remote-run")
    add_gate_u7_config_argument(gate_u7_remote_run)
    gate_u7_remote_run.add_argument("--run", required=True)
    gate_u7_remote_run.add_argument("--profile", choices=("formal", "mechanics"), required=True)
    gate_u7_remote_run.set_defaults(handler=command_gate_u7_remote_run)

    gate_u7_remote_seal = subparsers.add_parser("_gate-u7-remote-seal")
    add_gate_u7_config_argument(gate_u7_remote_seal)
    gate_u7_remote_seal.add_argument("--bundle", required=True)
    gate_u7_remote_seal.set_defaults(handler=command_gate_u7_remote_seal)

    gate_u7_remote_validate = subparsers.add_parser("_gate-u7-remote-validate")
    add_gate_u7_config_argument(gate_u7_remote_validate)
    gate_u7_remote_validate.add_argument("--bundle", required=True)
    gate_u7_remote_validate.set_defaults(handler=command_gate_u7_remote_validate)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        config_loader = getattr(args, "config_loader", load_config)
        config = config_loader(args.config)
        args.handler(args, config)
    except HarnessError as error:
        print(f"error: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
