#!/usr/bin/env python3
# Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

"""Run the fixed distributed Sysbench comparison and retain raw evidence."""

from __future__ import annotations

import argparse
import concurrent.futures
import dataclasses
import datetime as dt
import hashlib
import json
from pathlib import Path
import re
import signal
import subprocess
import sys
import time
from typing import Any, Sequence
import urllib.error
import urllib.request


WORKLOADS = (
    "oltp_read_write.lua",
    "oltp_read_only.lua",
    "oltp_write_only.lua",
    "oltp_point_select.lua",
    "select_random_points.lua",
    "select_random_ranges.lua",
    "oltp_insert.lua",
    "oltp_update_index.lua",
    "oltp_update_non_index.lua",
    "bulk_insert.lua",
)
POPULATED_WORKLOADS = WORKLOADS[:-1]
THREAD_COUNTS = (16, 32)
TABLES = 32
TABLE_SIZE = 10_000_000
WARMUP_SECONDS = 300
MEASUREMENT_SECONDS = 600
PROFILE_DELAY_SECONDS = 60
PROFILE_SECONDS = 30
BULK_INSERT_MEASUREMENT_ID_OFFSET = 1_000_000_000
OLTP_INSERT_ID_RANGE_WIDTH = 1 << 29
OLTP_INSERT_ID_OFFSETS = {
    (16, WARMUP_SECONDS): -(1 << 31),
    (16, MEASUREMENT_SECONDS): -(3 << 29),
    (32, WARMUP_SECONDS): -(1 << 30),
    (32, MEASUREMENT_SECONDS): -(1 << 29),
}
HTTP_TIMEOUT_SECONDS = 15
PROFILE_TIMEOUT_SECONDS = PROFILE_SECONDS + 15
CANDIDATE_TIMESTAMP_LEASE_WINDOWS = 256
CANDIDATE_TIMESTAMP_LEASE_COUNT = 262_142
CANDIDATE_TIMESTAMP_LEASE_VALUES = (
    CANDIDATE_TIMESTAMP_LEASE_WINDOWS * CANDIDATE_TIMESTAMP_LEASE_COUNT
)
FROZEN_PD_SCHEDULER_LIMITS = (
    "leader-schedule-limit",
    "region-schedule-limit",
    "hot-region-schedule-limit",
    "merge-schedule-limit",
)
TOPOLOGY_COMPONENT_COUNTS = {
    "candidate": {"cse": 3, "pd": 1, "tidb": 0, "tikv": 0, "tiproxy": 1},
    "baseline": {"cse": 0, "pd": 1, "tidb": 3, "tikv": 3, "tiproxy": 1},
}
TOPOLOGY_DEPLOYMENT = {
    "candidate": {"distribution": "cloud-engine", "launcher": "systemd-run"},
    "baseline": {"distribution": "nightly", "launcher": "tiup playground"},
}
CANDIDATE_LEADER_COUNTS = {1: 9, 4: 11, 5: 15}
CANDIDATE_FRAGMENT_LEADERS = {
    16: 1,
    20: 5,
    24: 4,
    28: 1,
    32: 5,
    36: 5,
    40: 1,
    44: 5,
    48: 1,
    52: 5,
    56: 5,
    60: 4,
    64: 1,
    68: 4,
    72: 4,
    76: 1,
    80: 5,
    84: 4,
    88: 5,
    92: 1,
    96: 5,
    100: 1,
    104: 5,
    108: 5,
    112: 5,
    116: 5,
    120: 4,
    124: 4,
    128: 4,
    132: 1,
    136: 5,
    140: 4,
}


class RunnerError(RuntimeError):
    """A deterministic benchmark or evidence failure."""


@dataclasses.dataclass(frozen=True)
class NamedEndpoint:
    """A filesystem-safe evidence name and its HTTP endpoint."""

    name: str
    url: str


@dataclasses.dataclass(frozen=True)
class RunConfig:
    """Frozen inputs shared by every selected workload scenario."""

    topology: str
    sysbench_binary: Path
    harness_dir: Path
    evidence_root: Path
    mysql_host: str
    mysql_port: int
    mysql_db: str
    routing: bool
    pd_config_url: str
    workloads: tuple[str, ...]
    threads: tuple[int, ...]
    profile_endpoints: tuple[NamedEndpoint, ...]
    snapshot_endpoints: tuple[NamedEndpoint, ...]
    candidate_leader_layout: Path | None = None


@dataclasses.dataclass(frozen=True)
class CandidateLeaderLayout:
    """Exact candidate leader expectations for one PD store-ID assignment."""

    fragment_leaders: dict[int, int]
    leader_counts: dict[int, int]
    source: str
    sha256: str | None


@dataclasses.dataclass(frozen=True)
class CommandResult:
    """Result metadata for one Sysbench phase."""

    argv: list[str]
    elapsed_seconds: float
    exit_code: int
    started_at: str
    ended_at: str


ACTIVE_PROCESS: subprocess.Popen[bytes] | None = None


def utc_now() -> str:
    """Return a stable UTC evidence timestamp."""
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="microseconds")


def utc_directory_stamp() -> str:
    """Return a sortable UTC directory suffix."""
    return dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def sha256_file(path: Path) -> str:
    """Return the SHA-256 digest for one file."""
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def write_json(path: Path, value: Any) -> None:
    """Write canonical human-readable JSON into a new evidence directory."""
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")


def parse_named_endpoint(value: str) -> NamedEndpoint:
    """Parse NAME=URL without accepting unsafe evidence names."""
    name, separator, url = value.partition("=")
    if not separator or not re.fullmatch(r"[a-z0-9][a-z0-9_.-]*", name):
        raise argparse.ArgumentTypeError("endpoint must use a safe NAME=URL value")
    if not url.startswith(("http://", "https://")):
        raise argparse.ArgumentTypeError("endpoint URL must use HTTP or HTTPS")
    return NamedEndpoint(name, url)


def load_and_verify_harness(config: RunConfig) -> dict[str, Any]:
    """Verify the materialized Lua inventory and pinned Sysbench binary."""
    verification_path = config.harness_dir / "verification.json"
    try:
        verification = json.loads(verification_path.read_text())
    except (OSError, json.JSONDecodeError) as error:
        raise RunnerError(f"cannot read {verification_path}: {error}") from error
    if verification.get("verification") != "passed":
        raise RunnerError("Sysbench harness verification is not passed")
    actual_binary = sha256_file(config.sysbench_binary)
    if actual_binary != verification.get("binary_sha256"):
        raise RunnerError("Sysbench binary SHA-256 does not match the harness")
    generated = verification.get("generated_sha256")
    if not isinstance(generated, dict):
        raise RunnerError("Sysbench generated SHA-256 inventory is missing")
    for name in (*WORKLOADS, "oltp_common.lua", "prepare.lua"):
        path = config.harness_dir / name
        if generated.get(name) != sha256_file(path):
            raise RunnerError(f"materialized Sysbench file drifted: {name}")
    return verification


def build_sysbench_argv(
    config: RunConfig,
    workload: str,
    threads: int,
    duration_seconds: int,
) -> list[str]:
    """Build one exact candidate or baseline Sysbench command."""
    if workload not in WORKLOADS:
        raise RunnerError(f"unsupported workload: {workload}")
    if threads not in THREAD_COUNTS:
        raise RunnerError(f"unsupported thread count: {threads}")
    if duration_seconds not in (WARMUP_SECONDS, MEASUREMENT_SECONDS):
        raise RunnerError(f"unsupported duration: {duration_seconds}")
    argv = [
        str(config.sysbench_binary),
        workload,
        "--db-driver=mysql",
        "--db-ps-mode=auto",
        f"--mysql-host={config.mysql_host}",
        f"--mysql-port={config.mysql_port}",
        "--mysql-user=root",
        "--mysql-password=",
        f"--mysql-db={config.mysql_db}",
        "--mysql-ssl=off",
        f"--threads={threads}",
        f"--tables={TABLES}",
        f"--table_group_routing={'on' if config.routing else 'off'}",
        "--rand-seed=1",
        "--events=0",
        f"--time={duration_seconds}",
        "--forced-shutdown=off",
        "--report-interval=10",
        "--percentile=99",
        "run",
    ]
    if workload != "bulk_insert.lua":
        argv.insert(argv.index("--rand-seed=1"), f"--table_size={TABLE_SIZE}")
    else:
        id_offset = (
            0
            if duration_seconds == WARMUP_SECONDS
            else BULK_INSERT_MEASUREMENT_ID_OFFSET
        )
        argv.insert(
            argv.index("--rand-seed=1"), f"--bulk_insert_id_offset={id_offset}"
        )
    if workload == "oltp_insert.lua":
        id_offset = OLTP_INSERT_ID_OFFSETS[(threads, duration_seconds)]
        option_index = argv.index("--rand-seed=1")
        argv.insert(option_index, "--auto_inc=off")
        argv.insert(option_index, f"--oltp_insert_id_offset={id_offset}")
    return argv


def command_metadata(result: CommandResult) -> dict[str, Any]:
    """Serialize one command without embedding its raw output."""
    return {
        "argv": result.argv,
        "elapsed_seconds": round(result.elapsed_seconds, 6),
        "ended_at": result.ended_at,
        "exit_code": result.exit_code,
        "started_at": result.started_at,
    }


def run_sysbench(argv: Sequence[str], cwd: Path, output: Path) -> CommandResult:
    """Run one foreground Sysbench phase and retain combined raw output."""
    global ACTIVE_PROCESS
    started_at = utc_now()
    started = time.monotonic()
    with output.open("wb") as destination:
        ACTIVE_PROCESS = subprocess.Popen(
            list(argv), cwd=cwd, stdout=destination, stderr=subprocess.STDOUT
        )
        exit_code = ACTIVE_PROCESS.wait()
        ACTIVE_PROCESS = None
    return CommandResult(
        argv=list(argv),
        elapsed_seconds=time.monotonic() - started,
        exit_code=exit_code,
        started_at=started_at,
        ended_at=utc_now(),
    )


def download(url: str, destination: Path, timeout: int) -> dict[str, Any]:
    """Download one immutable HTTP evidence artifact."""
    request = urllib.request.Request(
        url, headers={"Content-Type": "application/protobuf"}
    )
    started_at = utc_now()
    started = time.monotonic()
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            payload = response.read()
    except (OSError, urllib.error.URLError) as error:
        raise RunnerError(f"cannot download {url}: {error}") from error
    if not payload:
        raise RunnerError(f"empty HTTP evidence from {url}")
    destination.write_bytes(payload)
    return {
        "bytes": len(payload),
        "elapsed_seconds": round(time.monotonic() - started, 6),
        "ended_at": utc_now(),
        "sha256": hashlib.sha256(payload).hexdigest(),
        "started_at": started_at,
        "url": url,
    }


def capture_snapshots(
    endpoints: Sequence[NamedEndpoint], directory: Path, phase: str
) -> dict[str, Any]:
    """Capture all configured HTTP state and metrics endpoints."""
    evidence: dict[str, Any] = {}
    for endpoint in endpoints:
        path = directory / f"{phase}.{endpoint.name}"
        evidence[endpoint.name] = download(endpoint.url, path, HTTP_TIMEOUT_SECONDS)
    write_json(directory / f"{phase}.snapshots.json", evidence)
    return evidence


def prometheus_counter(
    raw: str,
    metric: str,
    labels: dict[str, str],
    *,
    missing_is_zero: bool = False,
) -> int:
    """Read one exact integral Prometheus counter with canonical labels."""
    encoded_labels = ",".join(
        f'{name}="{value}"' for name, value in sorted(labels.items())
    )
    pattern = re.compile(
        rf"^{re.escape(metric)}\{{{re.escape(encoded_labels)}\}} ([0-9]+(?:\.[0-9]+)?)$",
        re.MULTILINE,
    )
    matches = pattern.findall(raw)
    if not matches and missing_is_zero:
        return 0
    if len(matches) != 1:
        raise RunnerError(
            f"expected one {metric} counter with labels {encoded_labels}, got {len(matches)}"
        )
    value = float(matches[0])
    if not value.is_integer():
        raise RunnerError(f"{metric} counter is not integral: {matches[0]}")
    return int(value)


def require_candidate_timestamp_lease_state(
    config: RunConfig, directory: Path, phase: str
) -> dict[str, dict[str, int]]:
    """Reject candidate evidence without the fixed zero-refill timestamp budget."""
    if config.topology != "candidate":
        return {}
    metric_endpoints = tuple(
        endpoint
        for endpoint in config.snapshot_endpoints
        if endpoint.name.startswith("cse")
        and endpoint.url.rstrip("/").endswith("/metrics")
    )
    if len(metric_endpoints) != 3:
        raise RunnerError("candidate requires exactly three CSE metrics snapshots")

    evidence: dict[str, dict[str, int]] = {}
    for endpoint in metric_endpoints:
        path = directory / f"{phase}.{endpoint.name}"
        try:
            raw = path.read_text()
        except OSError as error:
            raise RunnerError(f"cannot read candidate lease metrics from {path}: {error}") from error
        counters = {
            "allocated": prometheus_counter(
                raw,
                "tikv_local_transaction_lease_events_total",
                {"event": "allocate", "kind": "timestamp"},
            ),
            "exhausted": prometheus_counter(
                raw,
                "tikv_local_transaction_path_total",
                {"path": "lease_exhausted"},
                missing_is_zero=True,
            ),
            "installed": prometheus_counter(
                raw,
                "tikv_local_transaction_lease_events_total",
                {"event": "install", "kind": "timestamp"},
            ),
            "prefetched_windows": prometheus_counter(
                raw,
                "tikv_local_transaction_lease_events_total",
                {"event": "prefetch", "kind": "timestamp"},
            ),
            "refills": prometheus_counter(
                raw,
                "tikv_local_transaction_lease_events_total",
                {"event": "refill", "kind": "timestamp"},
            ),
        }
        if counters["prefetched_windows"] != CANDIDATE_TIMESTAMP_LEASE_WINDOWS:
            raise RunnerError(
                f"{endpoint.name} prefetched {counters['prefetched_windows']} timestamp "
                f"windows during {phase}, expected {CANDIDATE_TIMESTAMP_LEASE_WINDOWS}"
            )
        if counters["installed"] != 1:
            raise RunnerError(
                f"{endpoint.name} installed {counters['installed']} timestamp lease sets "
                f"during {phase}, expected 1"
            )
        if counters["refills"] != 0 or counters["exhausted"] != 0:
            raise RunnerError(
                f"{endpoint.name} has invalid timestamp lease state during {phase}: {counters}"
            )
        if counters["allocated"] >= CANDIDATE_TIMESTAMP_LEASE_VALUES:
            raise RunnerError(
                f"{endpoint.name} reached the timestamp lease ceiling during {phase}: {counters}"
            )
        evidence[endpoint.name] = counters
    write_json(directory / f"{phase}.candidate-timestamp-leases.json", evidence)
    return evidence


def pd_store_leader_counts(snapshot: Any) -> dict[int, int]:
    """Return leader counts keyed by store ID from one PD stores snapshot."""
    if not isinstance(snapshot, dict) or not isinstance(snapshot.get("stores"), list):
        raise RunnerError("PD stores snapshot is missing the stores array")
    counts: dict[int, int] = {}
    for entry in snapshot["stores"]:
        try:
            store_id = entry["store"]["id"]
            state = entry["store"]["state_name"]
            leader_count = entry["status"]["leader_count"]
        except (KeyError, TypeError) as error:
            raise RunnerError("PD stores snapshot has an invalid store entry") from error
        if not isinstance(store_id, int) or not isinstance(leader_count, int):
            raise RunnerError("PD stores snapshot has non-integer leader counts")
        if state != "Up":
            raise RunnerError(f"PD store {store_id} is not Up: {state}")
        if store_id in counts:
            raise RunnerError(f"PD stores snapshot repeats store {store_id}")
        counts[store_id] = leader_count
    return counts


def pd_region_leaders(snapshot: Any) -> dict[int, int]:
    """Return leader store IDs keyed by Region ID from a PD regions snapshot."""
    if not isinstance(snapshot, dict) or not isinstance(snapshot.get("regions"), list):
        raise RunnerError("PD regions snapshot is missing the regions array")
    leaders: dict[int, int] = {}
    for entry in snapshot["regions"]:
        try:
            region_id = entry["id"]
            store_id = entry["leader"]["store_id"]
        except (KeyError, TypeError) as error:
            raise RunnerError("PD regions snapshot has an invalid Region entry") from error
        if not isinstance(region_id, int) or not isinstance(store_id, int):
            raise RunnerError("PD regions snapshot has non-integer leader identities")
        if region_id in leaders:
            raise RunnerError(f"PD regions snapshot repeats Region {region_id}")
        leaders[region_id] = store_id
    return leaders


def expected_candidate_leader_layout(config: RunConfig) -> CandidateLeaderLayout:
    """Load an optional runtime layout while preserving the canonical default."""
    if config.candidate_leader_layout is None:
        return CandidateLeaderLayout(
            fragment_leaders=CANDIDATE_FRAGMENT_LEADERS,
            leader_counts=CANDIDATE_LEADER_COUNTS,
            source="built-in-canonical",
            sha256=None,
        )
    path = config.candidate_leader_layout
    try:
        snapshot = json.loads(path.read_text())
    except (OSError, json.JSONDecodeError) as error:
        raise RunnerError(f"cannot parse candidate runtime leader layout: {error}") from error
    all_region_leaders = pd_region_leaders(snapshot)
    if len(all_region_leaders) != 35:
        raise RunnerError(
            "candidate runtime leader layout must contain exactly 35 Regions"
        )
    fragment_leaders = {
        region_id: all_region_leaders.get(region_id)
        for region_id in CANDIDATE_FRAGMENT_LEADERS
    }
    if any(store_id is None for store_id in fragment_leaders.values()):
        raise RunnerError("candidate runtime leader layout is missing fragment Regions")
    leader_counts: dict[int, int] = {}
    for store_id in all_region_leaders.values():
        leader_counts[store_id] = leader_counts.get(store_id, 0) + 1
    if len(leader_counts) != 3:
        raise RunnerError("candidate runtime leader layout must use exactly three stores")
    return CandidateLeaderLayout(
        fragment_leaders=fragment_leaders,
        leader_counts=leader_counts,
        source=str(path),
        sha256=sha256_file(path),
    )


def require_candidate_leader_layout(
    config: RunConfig, directory: Path, phase: str
) -> dict[int, int]:
    """Reject candidate evidence whose leader layout differs from accepted runs."""
    if config.topology != "candidate":
        return {}
    snapshot_path = directory / f"{phase}.pd-stores"
    try:
        snapshot = json.loads(snapshot_path.read_text())
    except (OSError, json.JSONDecodeError) as error:
        raise RunnerError(f"cannot parse candidate leader layout: {error}") from error
    counts = pd_store_leader_counts(snapshot)
    expected = expected_candidate_leader_layout(config)
    if counts != expected.leader_counts:
        raise RunnerError(
            f"candidate leader counts differ during {phase}: "
            f"expected {expected.leader_counts}, got {counts}"
        )
    regions_path = directory / f"{phase}.pd-regions"
    try:
        regions = json.loads(regions_path.read_text())
    except (OSError, json.JSONDecodeError) as error:
        raise RunnerError(f"cannot parse candidate fragment leaders: {error}") from error
    all_region_leaders = pd_region_leaders(regions)
    fragment_leaders = {
        region_id: all_region_leaders.get(region_id)
        for region_id in expected.fragment_leaders
    }
    if fragment_leaders != expected.fragment_leaders:
        raise RunnerError(
            f"candidate fragment leaders differ during {phase}: "
            f"expected {expected.fragment_leaders}, got {fragment_leaders}"
        )
    write_json(
        directory / f"{phase}.candidate-leader-layout.json",
        {"fragment_leaders": fragment_leaders, "store_leader_counts": counts},
    )
    return counts


def pd_scheduler_limits(config: Any) -> dict[str, Any]:
    """Return the scheduler limits that must remain frozen during a run."""
    if not isinstance(config, dict) or not isinstance(config.get("schedule"), dict):
        raise RunnerError("PD config is missing the schedule object")
    schedule = config["schedule"]
    return {name: schedule.get(name) for name in FROZEN_PD_SCHEDULER_LIMITS}


def require_pd_scheduler_freeze(config: Any, phase: str) -> dict[str, Any]:
    """Reject a formal phase unless every placement scheduler is frozen."""
    limits = pd_scheduler_limits(config)
    if any(value != 0 for value in limits.values()):
        raise RunnerError(f"PD scheduling is not frozen during {phase}: {limits}")
    return limits


def capture_pd_scheduler_freeze(
    config: RunConfig, directory: Path, phase: str
) -> dict[str, Any]:
    """Capture PD config and reject placement changes during formal evidence."""
    raw_path = directory / f"{phase}.pd-config.json"
    download(config.pd_config_url, raw_path, HTTP_TIMEOUT_SECONDS)
    try:
        raw_config = json.loads(raw_path.read_text())
    except (OSError, json.JSONDecodeError) as error:
        raise RunnerError(f"cannot parse PD config from {config.pd_config_url}: {error}") from error
    limits = require_pd_scheduler_freeze(raw_config, phase)
    write_json(directory / f"{phase}.pd-scheduler-limits.json", limits)
    return limits


def profile_url(endpoint: NamedEndpoint) -> str:
    """Build the fixed 30-second status-server CPU profile URL."""
    base = endpoint.url.rstrip("/")
    return f"{base}/debug/pprof/profile?seconds={PROFILE_SECONDS}"


def capture_profiles(
    endpoints: Sequence[NamedEndpoint], directory: Path
) -> dict[str, Any]:
    """Capture every CSE CPU profile concurrently during measurement."""
    if not endpoints:
        raise RunnerError("at least one profile endpoint is required")

    def capture(endpoint: NamedEndpoint) -> tuple[str, dict[str, Any]]:
        destination = directory / f"measurement.cpu.{endpoint.name}.pb"
        return endpoint.name, download(
            profile_url(endpoint), destination, PROFILE_TIMEOUT_SECONDS
        )

    evidence: dict[str, Any] = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=len(endpoints)) as executor:
        futures = [executor.submit(capture, endpoint) for endpoint in endpoints]
        for future in concurrent.futures.as_completed(futures):
            name, result = future.result()
            evidence[name] = result
    write_json(directory / "measurement.profiles.json", evidence)
    return evidence


def wait_for_profile_window(process: subprocess.Popen[bytes]) -> None:
    """Wait for the fixed in-measurement profile offset or fail on early exit."""
    deadline = time.monotonic() + PROFILE_DELAY_SECONDS
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RunnerError("measurement exited before the CPU profile window")
        time.sleep(min(1.0, deadline - time.monotonic()))


def run_measurement(
    argv: Sequence[str],
    config: RunConfig,
    directory: Path,
) -> tuple[CommandResult, dict[str, Any]]:
    """Run measurement while profiling every CSE concurrently."""
    global ACTIVE_PROCESS
    output = directory / "measurement.raw"
    started_at = utc_now()
    started = time.monotonic()
    profile_evidence: dict[str, Any]
    with output.open("wb") as destination:
        ACTIVE_PROCESS = subprocess.Popen(
            list(argv),
            cwd=config.harness_dir,
            stdout=destination,
            stderr=subprocess.STDOUT,
        )
        try:
            wait_for_profile_window(ACTIVE_PROCESS)
            profile_evidence = capture_profiles(config.profile_endpoints, directory)
            exit_code = ACTIVE_PROCESS.wait()
        finally:
            if ACTIVE_PROCESS.poll() is None:
                ACTIVE_PROCESS.terminate()
                try:
                    ACTIVE_PROCESS.wait(timeout=30)
                except subprocess.TimeoutExpired:
                    ACTIVE_PROCESS.kill()
                    ACTIVE_PROCESS.wait()
            ACTIVE_PROCESS = None
    return (
        CommandResult(
            argv=list(argv),
            elapsed_seconds=time.monotonic() - started,
            exit_code=exit_code,
            started_at=started_at,
            ended_at=utc_now(),
        ),
        profile_evidence,
    )


def parse_sysbench_result(raw: str) -> dict[str, Any]:
    """Extract the standard aggregate counters without replacing raw output."""
    result: dict[str, Any] = {}
    counter_patterns = {
        "transactions": r"transactions:\s+(\d+)\s+\(([0-9.]+) per sec\.\)",
        "queries": r"queries:\s+(\d+)\s+\(([0-9.]+) per sec\.\)",
        "ignored_errors": r"ignored errors:\s+(\d+)\s+\(([0-9.]+) per sec\.\)",
        "reconnects": r"reconnects:\s+(\d+)\s+\(([0-9.]+) per sec\.\)",
    }
    for name, pattern in counter_patterns.items():
        match = re.search(pattern, raw)
        if match:
            result[name] = {"total": int(match.group(1)), "per_second": float(match.group(2))}
    latency_match = re.search(
        r"Latency \(ms\):\s+"
        r"min:\s+([0-9.]+)\s+"
        r"avg:\s+([0-9.]+)\s+"
        r"max:\s+([0-9.]+)\s+"
        r"99th percentile:\s+([0-9.]+)\s+"
        r"sum:\s+([0-9.]+)",
        raw,
    )
    if latency_match:
        result["latency_ms"] = {
            name: float(value)
            for name, value in zip(
                ("min", "avg", "max", "p99", "sum"), latency_match.groups()
            )
        }
    result["fatal_line_count"] = len(
        re.findall(r"(?im)^.*\b(?:fatal|panic)\b.*$", raw)
    )
    return result


def run_scenario(config: RunConfig, root: Path, workload: str, threads: int) -> None:
    """Run and validate one warm-up plus measurement scenario."""
    directory = root / f"{Path(workload).stem}-t{threads}"
    directory.mkdir()
    print(
        f"scenario={workload} threads={threads} phase=warmup status=starting",
        flush=True,
    )
    capture_pd_scheduler_freeze(config, directory, "before-warmup")
    capture_snapshots(config.snapshot_endpoints, directory, "before-warmup")
    require_candidate_timestamp_lease_state(config, directory, "before-warmup")
    require_candidate_leader_layout(config, directory, "before-warmup")
    warmup_argv = build_sysbench_argv(config, workload, threads, WARMUP_SECONDS)
    warmup = run_sysbench(warmup_argv, config.harness_dir, directory / "warmup.raw")
    write_json(directory / "warmup.command.json", command_metadata(warmup))
    warmup_summary = parse_sysbench_result(
        (directory / "warmup.raw").read_text(errors="replace")
    )
    write_json(directory / "warmup.summary.json", warmup_summary)
    if (
        warmup.exit_code != 0
        or warmup_summary.get("fatal_line_count") != 0
        or "transactions" not in warmup_summary
        or warmup_summary.get("ignored_errors", {}).get("total") != 0
        or warmup_summary.get("reconnects", {}).get("total") != 0
    ):
        raise RunnerError(f"warm-up failed for {workload} at {threads} threads")
    if (
        workload == "bulk_insert.lua"
        and warmup_summary["transactions"]["total"]
        >= BULK_INSERT_MEASUREMENT_ID_OFFSET
    ):
        raise RunnerError("bulk_insert warm-up exhausted the measurement ID gap")
    if (
        workload == "oltp_insert.lua"
        and warmup_summary["transactions"]["total"] >= OLTP_INSERT_ID_RANGE_WIDTH
    ):
        raise RunnerError("oltp_insert warm-up exhausted its fixed ID range")

    print(
        f"scenario={workload} threads={threads} phase=measurement status=starting",
        flush=True,
    )
    capture_pd_scheduler_freeze(config, directory, "before-measurement")
    capture_snapshots(config.snapshot_endpoints, directory, "before-measurement")
    require_candidate_timestamp_lease_state(config, directory, "before-measurement")
    require_candidate_leader_layout(config, directory, "before-measurement")
    measurement_argv = build_sysbench_argv(
        config, workload, threads, MEASUREMENT_SECONDS
    )
    measurement, profiles = run_measurement(measurement_argv, config, directory)
    write_json(directory / "measurement.command.json", command_metadata(measurement))
    capture_snapshots(config.snapshot_endpoints, directory, "after-measurement")
    require_candidate_timestamp_lease_state(config, directory, "after-measurement")
    require_candidate_leader_layout(config, directory, "after-measurement")
    capture_pd_scheduler_freeze(config, directory, "after-measurement")
    raw = (directory / "measurement.raw").read_text(errors="replace")
    summary = parse_sysbench_result(raw)
    summary.update(
        {
            "profile_count": len(profiles),
            "threads": threads,
            "topology": config.topology,
            "workload": workload,
        }
    )
    write_json(directory / "summary.json", summary)
    if measurement.exit_code != 0:
        raise RunnerError(f"measurement failed for {workload} at {threads} threads")
    if (
        workload == "oltp_insert.lua"
        and summary.get("transactions", {}).get("total", OLTP_INSERT_ID_RANGE_WIDTH)
        >= OLTP_INSERT_ID_RANGE_WIDTH
    ):
        raise RunnerError("oltp_insert measurement exhausted its fixed ID range")
    ignored_errors = summary.get("ignored_errors", {}).get("total")
    reconnects = summary.get("reconnects", {}).get("total")
    if (
        summary.get("fatal_line_count") != 0
        or "transactions" not in summary
        or ignored_errors != 0
        or reconnects != 0
        or len(profiles) != len(config.profile_endpoints)
    ):
        raise RunnerError(f"invalid measurement output for {workload} at {threads} threads")
    transactions = summary["transactions"]["per_second"]
    p99 = summary.get("latency_ms", {}).get("p99", "unavailable")
    print(
        f"scenario={workload} threads={threads} status=passed "
        f"transactions_per_second={transactions} p99_ms={p99}",
        flush=True,
    )


def run_matrix(config: RunConfig) -> Path:
    """Run the selected scenarios serially into one immutable evidence root."""
    verification = load_and_verify_harness(config)
    runner_path = Path(__file__).resolve()
    root = config.evidence_root / f"{config.topology}-{utc_directory_stamp()}"
    root.mkdir(parents=True)
    bulk_insert = config.workloads == ("bulk_insert.lua",)
    candidate_layout = (
        expected_candidate_leader_layout(config)
        if config.topology == "candidate"
        else None
    )
    manifest = {
        "dataset": {
            "initial_rows_per_table": 0 if bulk_insert else TABLE_SIZE,
            "profile": "isolated-empty" if bulk_insert else "populated-10m",
            "tables": TABLES,
        },
        "harness_verification": verification,
        "kind": "distributed-sysbench-run",
        "leader_layout": (
            {
                "fragment_leaders": candidate_layout.fragment_leaders,
                "gate": "exact-fragment-and-store-id-count",
                "leader_counts": candidate_layout.leader_counts,
                "sha256": candidate_layout.sha256,
                "source": candidate_layout.source,
            }
            if candidate_layout is not None
            else {"gate": "record-only"}
        ),
        "measurement_seconds": MEASUREMENT_SECONDS,
        "mysql_db": config.mysql_db,
        "mysql_endpoint": f"{config.mysql_host}:{config.mysql_port}",
        "profile_delay_seconds": PROFILE_DELAY_SECONDS,
        "profile_endpoints": [dataclasses.asdict(item) for item in config.profile_endpoints],
        "profile_seconds": PROFILE_SECONDS,
        "pd_config_url": config.pd_config_url,
        "routing": config.routing,
        "runner": {
            "path": str(runner_path),
            "sha256": sha256_file(runner_path),
        },
        "schema_version": "1.1",
        "snapshot_endpoints": [dataclasses.asdict(item) for item in config.snapshot_endpoints],
        "sysbench_binary": str(config.sysbench_binary),
        "sysbench_binary_sha256": sha256_file(config.sysbench_binary),
        "threads": list(config.threads),
        "topology": config.topology,
        "topology_component_counts": TOPOLOGY_COMPONENT_COUNTS[config.topology],
        "topology_deployment": TOPOLOGY_DEPLOYMENT[config.topology],
        "warmup_seconds": WARMUP_SECONDS,
        "workloads": list(config.workloads),
    }
    write_json(root / "manifest.json", manifest)
    print(f"evidence={root}", flush=True)
    try:
        for workload in config.workloads:
            for threads in config.threads:
                run_scenario(config, root, workload, threads)
    except BaseException as error:
        write_json(root / "failure.json", {"error": str(error), "failed_at": utc_now()})
        raise
    write_json(root / "completion.json", {"completed_at": utc_now(), "status": "passed"})
    return root


def build_parser() -> argparse.ArgumentParser:
    """Build the fixed formal-run command line."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--topology", choices=("candidate", "baseline"), required=True)
    parser.add_argument("--sysbench-binary", required=True, type=Path)
    parser.add_argument("--harness-dir", required=True, type=Path)
    parser.add_argument("--evidence-root", required=True, type=Path)
    parser.add_argument("--mysql-host", default="127.0.0.1")
    parser.add_argument("--mysql-port", required=True, type=int)
    parser.add_argument("--mysql-db", required=True)
    parser.add_argument("--routing", choices=("on", "off"), required=True)
    parser.add_argument("--pd-config-url", required=True)
    parser.add_argument("--candidate-leader-layout", type=Path)
    parser.add_argument("--workload", action="append", choices=WORKLOADS)
    parser.add_argument("--threads", action="append", choices=THREAD_COUNTS, type=int)
    parser.add_argument(
        "--profile-endpoint",
        action="append",
        required=True,
        type=parse_named_endpoint,
        metavar="NAME=URL",
    )
    parser.add_argument(
        "--snapshot-endpoint",
        action="append",
        default=[],
        type=parse_named_endpoint,
        metavar="NAME=URL",
    )
    return parser


def config_from_arguments(arguments: argparse.Namespace) -> RunConfig:
    """Normalize CLI inputs into the frozen internal configuration."""
    routing = arguments.routing == "on"
    if (arguments.topology == "candidate") != routing:
        raise RunnerError("candidate requires routing=on and baseline requires routing=off")
    if arguments.topology != "candidate" and arguments.candidate_leader_layout:
        raise RunnerError("candidate leader layout is valid only for candidate runs")
    if not arguments.pd_config_url.startswith(("http://", "https://")):
        raise RunnerError("PD config URL must use HTTP or HTTPS")
    profile_names = [item.name for item in arguments.profile_endpoint]
    snapshot_names = [item.name for item in arguments.snapshot_endpoint]
    workloads = tuple(arguments.workload or POPULATED_WORKLOADS)
    threads = tuple(arguments.threads or THREAD_COUNTS)
    if len(workloads) != len(set(workloads)):
        raise RunnerError("workloads must be unique")
    if len(threads) != len(set(threads)):
        raise RunnerError("thread counts must be unique")
    if "bulk_insert.lua" in workloads and workloads != ("bulk_insert.lua",):
        raise RunnerError(
            "bulk_insert.lua must run alone against matched isolated empty tables"
        )
    if workloads == ("bulk_insert.lua",) and len(threads) != 1:
        raise RunnerError(
            "bulk_insert.lua requires exactly one thread count per isolated empty database"
        )
    if len(workloads) * len(threads) != 1:
        raise RunnerError(
            "formal runs require exactly one workload/thread scenario per component restart"
        )
    if len(profile_names) != 3:
        raise RunnerError("exactly three profile endpoints are required")
    if len(profile_names) != len(set(profile_names)):
        raise RunnerError("profile endpoint names must be unique")
    if len(snapshot_names) != len(set(snapshot_names)):
        raise RunnerError("snapshot endpoint names must be unique")
    return RunConfig(
        topology=arguments.topology,
        sysbench_binary=arguments.sysbench_binary.resolve(),
        harness_dir=arguments.harness_dir.resolve(),
        evidence_root=arguments.evidence_root.resolve(),
        mysql_host=arguments.mysql_host,
        mysql_port=arguments.mysql_port,
        mysql_db=arguments.mysql_db,
        routing=routing,
        pd_config_url=arguments.pd_config_url,
        workloads=workloads,
        threads=threads,
        profile_endpoints=tuple(arguments.profile_endpoint),
        snapshot_endpoints=tuple(arguments.snapshot_endpoint),
        candidate_leader_layout=(
            arguments.candidate_leader_layout.resolve()
            if arguments.candidate_leader_layout
            else None
        ),
    )


def handle_signal(signum: int, _frame: Any) -> None:
    """Forward termination to an active Sysbench process before exiting."""
    if ACTIVE_PROCESS is not None and ACTIVE_PROCESS.poll() is None:
        ACTIVE_PROCESS.terminate()
    raise SystemExit(128 + signum)


def main() -> int:
    """Validate, execute, and report the immutable evidence directory."""
    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)
    try:
        config = config_from_arguments(build_parser().parse_args())
        result = run_matrix(config)
    except (OSError, RunnerError, subprocess.SubprocessError) as error:
        print(f"sysbench runner error: {error}", file=sys.stderr)
        return 1
    print(result)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
