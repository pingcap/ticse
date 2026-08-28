#!/usr/bin/env python3
"""Run reproducible, one-process-per-point yatp-sim parameter sweeps."""

from __future__ import annotations

import argparse
import csv
import hashlib
import itertools
import json
import random
import shlex
import shutil
import subprocess
import sys
import time
from pathlib import Path


SWEEP_SCHEMA_VERSION = 1
BENCH_SCHEMA_VERSION = 2


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument(
        "--binary",
        type=Path,
        default=Path("target/release/yatp-sim"),
        help="prebuilt yatp-sim binary (default: target/release/yatp-sim)",
    )
    parser.add_argument(
        "--axis",
        action="append",
        default=[],
        metavar="SELECTOR=VALUE,...",
        help=(
            "global FIELD=values, keyspace GROUP:FIELD=values, or task "
            "GROUP/TASK:FIELD=values"
        ),
    )
    parser.add_argument(
        "--set",
        action="append",
        default=[],
        dest="global_overrides",
        metavar="FIELD=VALUE",
        help="fixed global override applied to every point",
    )
    parser.add_argument(
        "--set-keyspace",
        action="append",
        default=[],
        dest="keyspace_overrides",
        nargs=2,
        metavar=("GROUP", "FIELD=VALUE"),
        help="fixed keyspace override applied to every point",
    )
    parser.add_argument(
        "--set-task",
        action="append",
        default=[],
        dest="task_overrides",
        nargs=3,
        metavar=("GROUP", "TASK", "FIELD=VALUE"),
        help="fixed task override applied to every point",
    )
    parser.add_argument("--repeat", type=int, default=1)
    parser.add_argument("--random-seed", type=int, default=1)
    parser.add_argument(
        "--repeat-seed-base",
        type=int,
        help=(
            "override simulator random-seed with BASE + repeat - 1; use the "
            "same base for paired sweeps"
        ),
    )
    parser.add_argument(
        "--cpuset",
        help="run every point through taskset -c with this Linux CPU set",
    )
    parser.add_argument(
        "--require-clean-source",
        action="store_true",
        help="fail a point whose schema-v2 run manifest reports dirty source",
    )
    parser.add_argument(
        "--expected-source-commit",
        help="fail a point whose schema-v2 run manifest records another commit",
    )
    parser.add_argument(
        "--require-zero-suppression",
        action="store_true",
        help="fail a point if any task reports suppressed open-loop arrivals",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="print the randomized point commands without creating output",
    )
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--timeout", type=float, default=1800.0)
    return parser.parse_args()


def parse_axis(axis: str) -> tuple[str, list[str]]:
    selector, separator, values = axis.partition("=")
    if not separator or not selector or not values:
        raise ValueError(f"axis must be SELECTOR=VALUE,..., got {axis!r}")
    choices = values.split(",")
    if any(not choice for choice in choices):
        raise ValueError(f"axis contains an empty value: {axis!r}")
    return selector, choices


def parse_assignment(assignment: str) -> tuple[str, str]:
    field, separator, value = assignment.partition("=")
    if not separator or not field or not value:
        raise ValueError(f"override must be FIELD=VALUE, got {assignment!r}")
    return field, value


def fixed_override_args(
    global_overrides: list[str],
    keyspace_overrides: list[list[str]],
    task_overrides: list[list[str]],
) -> tuple[list[str], list[dict[str, str]]]:
    arguments: list[str] = []
    canonical: list[dict[str, str]] = []
    for assignment in global_overrides:
        field, value = parse_assignment(assignment)
        arguments.extend(["--set", assignment])
        canonical.append({"scope": "global", "field": field, "value": value})
    for group, assignment in keyspace_overrides:
        if not group:
            raise ValueError("keyspace override group must not be empty")
        field, value = parse_assignment(assignment)
        arguments.extend(["--set-keyspace", group, assignment])
        canonical.append(
            {"scope": "keyspace", "group": group, "field": field, "value": value}
        )
    for group, task, assignment in task_overrides:
        if not group or not task:
            raise ValueError("task override group and task must not be empty")
        field, value = parse_assignment(assignment)
        arguments.extend(["--set-task", group, task, assignment])
        canonical.append(
            {
                "scope": "task",
                "group": group,
                "task": task,
                "field": field,
                "value": value,
            }
        )
    return arguments, canonical


def override_args(selector: str, value: str) -> list[str]:
    scope, separator, field = selector.partition(":")
    if not separator:
        return ["--set", f"{scope}={value}"]
    if not scope or not field:
        raise ValueError(f"invalid scoped axis selector {selector!r}")
    if "/" in scope:
        group, task = scope.split("/", 1)
        if not group or not task:
            raise ValueError(f"invalid task axis selector {selector!r}")
        return ["--set-task", group, task, f"{field}={value}"]
    return ["--set-keyspace", scope, f"{field}={value}"]


def point_key(
    values: dict[str, str],
    repeat: int,
    fixed_overrides: list[dict[str, str]] | None = None,
    repeat_seed: int | None = None,
    cpuset: str | None = None,
    validation: dict[str, object] | None = None,
) -> str:
    point = {"axes": values, "repeat": repeat}
    if fixed_overrides:
        point["fixed_overrides"] = fixed_overrides
    if repeat_seed is not None:
        point["repeat_seed"] = repeat_seed
    if cpuset is not None:
        point["cpuset"] = cpuset
    if validation:
        point["validation"] = validation
    canonical = json.dumps(point, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(canonical).hexdigest()[:16]


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def atomic_json(path: Path, value: object) -> None:
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")
    temporary.replace(path)


def completed_point(
    point_dir: Path, binary_sha256: str, config_sha256: str
) -> dict | None:
    manifest_path = point_dir / "manifest.json"
    summary_path = point_dir / "summary.json"
    if not manifest_path.is_file() or not summary_path.is_file():
        return None
    try:
        manifest = json.loads(manifest_path.read_text())
    except (OSError, json.JSONDecodeError):
        return None
    if manifest.get("status") != "success":
        return None
    if manifest.get("report_schema_version") != BENCH_SCHEMA_VERSION:
        return None
    if manifest.get("binary_sha256") != binary_sha256:
        return None
    if manifest.get("config_sha256") != config_sha256:
        return None
    if manifest.get("summary_sha256") != sha256_file(summary_path):
        return None
    return manifest


def build_points(
    axes: list[tuple[str, list[str]]],
    repeat: int,
    fixed_overrides: list[dict[str, str]] | None = None,
    repeat_seed_base: int | None = None,
    cpuset: str | None = None,
    validation: dict[str, object] | None = None,
) -> list[dict]:
    if repeat <= 0:
        raise ValueError("--repeat must be greater than zero")
    combinations = itertools.product(*(choices for _, choices in axes))
    points = []
    for combination in combinations:
        values = {
            selector: value for (selector, _), value in zip(axes, combination)
        }
        for repeat_index in range(1, repeat + 1):
            repeat_seed = (
                repeat_seed_base + repeat_index - 1
                if repeat_seed_base is not None
                else None
            )
            points.append(
                {
                    "axes": values,
                    "repeat": repeat_index,
                    "repeat_seed": repeat_seed,
                    "key": point_key(
                        values,
                        repeat_index,
                        fixed_overrides,
                        repeat_seed,
                        cpuset,
                        validation,
                    ),
                }
            )
    return points


def normalize_cpu_set(value: str) -> tuple[int, ...]:
    cpus: set[int] = set()
    for part in value.split(","):
        part = part.strip()
        if not part:
            raise ValueError(f"invalid empty CPU in set {value!r}")
        if "-" not in part:
            cpus.add(int(part))
            continue
        start_text, end_text = part.split("-", 1)
        start = int(start_text)
        end = int(end_text)
        if start > end:
            raise ValueError(f"invalid descending CPU range {part!r}")
        cpus.update(range(start, end + 1))
    if not cpus or min(cpus) < 0:
        raise ValueError(f"invalid CPU set {value!r}")
    return tuple(sorted(cpus))


def validate_summary(
    summary: dict,
    requested_cpuset: str | None,
    require_clean_source: bool,
    expected_source_commit: str | None,
    require_zero_suppression: bool,
) -> list[str]:
    problems: list[str] = []
    run_manifest = summary.get("run_manifest") or {}
    if requested_cpuset is not None:
        actual_cpuset = run_manifest.get("effective_cpuset")
        try:
            if normalize_cpu_set(str(actual_cpuset)) != normalize_cpu_set(
                requested_cpuset
            ):
                problems.append(
                    f"effective cpuset {actual_cpuset!r} differs from "
                    f"requested {requested_cpuset!r}"
                )
        except (TypeError, ValueError):
            problems.append(f"invalid effective cpuset {actual_cpuset!r}")
    if require_clean_source and run_manifest.get("source_dirty") is not False:
        problems.append("source worktree is dirty")
    if (
        expected_source_commit is not None
        and run_manifest.get("source_commit") != expected_source_commit
    ):
        problems.append(
            f"source commit {run_manifest.get('source_commit')!r} differs from "
            f"expected {expected_source_commit!r}"
        )
    if require_zero_suppression:
        tasks = summary.get("summary", {}).get("total", {}).get("tasks")
        if not isinstance(tasks, list) or not tasks:
            problems.append("total task data is missing")
        else:
            try:
                suppressed = sum(int(task.get("suppressed", 0)) for task in tasks)
            except (AttributeError, TypeError, ValueError):
                problems.append("total task suppression data is invalid")
            else:
                if suppressed:
                    problems.append(
                        f"generator suppression is non-zero: {suppressed}"
                    )
    return problems


def build_command(
    point: dict,
    binary: Path,
    config: Path,
    point_dir: Path,
    fixed_arguments: list[str],
    cpuset: str | None,
) -> list[str]:
    command = [str(binary), "--config", str(config)]
    if cpuset is not None:
        command = ["taskset", "-c", cpuset, *command]
    command.extend(fixed_arguments)
    for selector, value in point["axes"].items():
        command.extend(override_args(selector, value))
    if point.get("repeat_seed") is not None:
        command.extend(["--set", f"random-seed={point['repeat_seed']}"])
    command.extend(
        [
            "--set",
            f"summary-path={point_dir / 'summary.json'}",
            "--set",
            f"report-path={point_dir / 'report.html'}",
        ]
    )
    return command


def run_point(
    point: dict,
    order: int,
    binary: Path,
    config: Path,
    output: Path,
    timeout: float,
    fixed_arguments: list[str],
    fixed_overrides: list[dict[str, str]],
    cpuset: str | None,
    require_clean_source: bool,
    expected_source_commit: str | None,
    require_zero_suppression: bool,
) -> dict:
    point_dir = output / f"point-{point['key']}-r{point['repeat']:02d}"
    point_dir.mkdir(parents=True, exist_ok=True)
    binary_sha256 = sha256_file(binary)
    config_sha256 = sha256_file(config)
    existing = completed_point(point_dir, binary_sha256, config_sha256)
    if existing is not None:
        existing["resumed"] = True
        return existing

    summary_path = point_dir / "summary.json"
    report_path = point_dir / "report.html"
    command = build_command(
        point,
        binary,
        config,
        point_dir,
        fixed_arguments,
        cpuset,
    )
    started = time.time()
    manifest = {
        "schema_version": SWEEP_SCHEMA_VERSION,
        "status": "running",
        "key": point["key"],
        "repeat": point["repeat"],
        "repeat_seed": point.get("repeat_seed"),
        "order": order,
        "axes": point["axes"],
        "fixed_overrides": fixed_overrides,
        "requested_cpuset": cpuset,
        "command": command,
        "started_at_unix_seconds": started,
        "binary_sha256": binary_sha256,
        "config_sha256": config_sha256,
    }
    atomic_json(point_dir / "manifest.json", manifest)
    try:
        result = subprocess.run(
            command,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
        stdout = result.stdout
        stderr = result.stderr
        exit_code = result.returncode
        status = "success" if exit_code == 0 and summary_path.is_file() else "failed"
    except subprocess.TimeoutExpired as error:
        stdout = error.stdout or ""
        stderr = error.stderr or ""
        if isinstance(stdout, bytes):
            stdout = stdout.decode(errors="replace")
        if isinstance(stderr, bytes):
            stderr = stderr.decode(errors="replace")
        exit_code = None
        status = "timeout"
    (point_dir / "stdout.log").write_text(stdout)
    (point_dir / "stderr.log").write_text(stderr)
    manifest.update(
        {
            "status": status,
            "exit_code": exit_code,
            "finished_at_unix_seconds": time.time(),
            "elapsed_seconds": time.time() - started,
            "summary_sha256": sha256_file(summary_path)
            if summary_path.is_file()
            else None,
            "report_sha256": sha256_file(report_path) if report_path.is_file() else None,
            "resumed": False,
        }
    )
    if summary_path.is_file():
        try:
            summary = json.loads(summary_path.read_text())
            report_schema_version = summary.get("schema_version")
            manifest["report_schema_version"] = report_schema_version
            if report_schema_version != BENCH_SCHEMA_VERSION:
                manifest["status"] = "failed"
                manifest["summary_error"] = (
                    f"unsupported report schema {report_schema_version!r}; "
                    f"expected {BENCH_SCHEMA_VERSION}"
                )
            else:
                manifest["effective_config"] = summary.get("config")
                manifest["run_manifest"] = summary.get("run_manifest")
                problems = validate_summary(
                    summary,
                    cpuset,
                    require_clean_source,
                    expected_source_commit,
                    require_zero_suppression,
                )
                if problems:
                    manifest["status"] = "failed"
                    manifest["summary_error"] = "; ".join(problems)
        except json.JSONDecodeError:
            manifest["status"] = "failed"
            manifest["summary_error"] = "invalid JSON"
    atomic_json(point_dir / "manifest.json", manifest)
    return manifest


def distribution_value(distribution: dict | None, field: str) -> object:
    return distribution.get(field) if isinstance(distribution, dict) else None


def write_aggregate(output: Path, manifests: list[dict]) -> None:
    host_baseline = None
    host_warnings = []
    rows = []
    for manifest in manifests:
        manifest["comparable_host"] = True
        run_manifest = manifest.get("run_manifest") or {}
        host = {
            key: run_manifest.get(key)
            for key in ("hostname", "effective_cpuset", "cgroup_cpu_max")
        }
        if manifest.get("status") == "success":
            if host_baseline is None:
                host_baseline = host
            elif host != host_baseline:
                manifest["comparable_host"] = False
                host_warnings.append(
                    f"point {manifest.get('key')} host/cpuset/cgroup differs from baseline"
                )
        point_dir = next(
            output.glob(f"point-{manifest.get('key')}-r{manifest.get('repeat', 0):02d}"),
            None,
        )
        if manifest.get("status") != "success" or point_dir is None:
            continue
        summary = json.loads((point_dir / "summary.json").read_text())
        for task in summary.get("summary", {}).get("measurement", {}).get("tasks", []):
            latency = task.get("arrival_to_complete_latency_seconds")
            if not isinstance(latency, dict) or latency.get("count", 0) == 0:
                latency = task.get("task_latency_seconds")
            rows.append(
                {
                    "point": manifest.get("key"),
                    "repeat": manifest.get("repeat"),
                    "order": manifest.get("order"),
                    "comparable_host": manifest.get("comparable_host"),
                    "keyspace": task.get("keyspace_name"),
                    "task": task.get("task_name"),
                    "completed_qps": task.get("throughput_qps"),
                    "latency_p99_seconds": distribution_value(latency, "p99"),
                    "latency_p999_seconds": distribution_value(latency, "p999"),
                    "max_poll_wall_p99_seconds": distribution_value(
                        task.get("max_poll_wall_seconds"), "p99"
                    ),
                    "max_poll_cpu_p99_seconds": distribution_value(
                        task.get("max_poll_cpu_seconds"), "p99"
                    ),
                    "suppressed": task.get("suppressed"),
                    "outstanding_max": task.get("outstanding_max"),
                    "axes": json.dumps(manifest.get("axes"), sort_keys=True),
                }
            )
    atomic_json(
        output / "aggregate.json",
        {
            "schema_version": SWEEP_SCHEMA_VERSION,
            "report_schema_version": BENCH_SCHEMA_VERSION,
            "host_baseline": host_baseline,
            "warnings": sorted(set(host_warnings)),
            "points": manifests,
            "rows": rows,
        },
    )
    fields = list(rows[0]) if rows else ["point", "repeat", "status"]
    with (output / "aggregate.csv").open("w", newline="") as csv_file:
        writer = csv.DictWriter(csv_file, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def main() -> int:
    args = parse_args()
    try:
        axes = [parse_axis(axis) for axis in args.axis]
        fixed_arguments, fixed_overrides = fixed_override_args(
            args.global_overrides,
            args.keyspace_overrides,
            args.task_overrides,
        )
        cpuset = None
        if args.cpuset is not None:
            cpuset = ",".join(str(cpu) for cpu in normalize_cpu_set(args.cpuset))
        validation: dict[str, object] = {}
        if args.require_clean_source:
            validation["require_clean_source"] = True
        if args.expected_source_commit is not None:
            validation["expected_source_commit"] = args.expected_source_commit
        if args.require_zero_suppression:
            validation["require_zero_suppression"] = True
        points = build_points(
            axes,
            args.repeat,
            fixed_overrides,
            args.repeat_seed_base,
            cpuset,
            validation,
        )
    except (TypeError, ValueError) as error:
        print(f"error: {error}", file=sys.stderr)
        return 2
    binary = args.binary.resolve()
    config = args.config.resolve()
    output = args.output.resolve()
    if not binary.is_file():
        print(f"error: prebuilt binary not found: {binary}", file=sys.stderr)
        return 2
    if not config.is_file():
        print(f"error: config not found: {config}", file=sys.stderr)
        return 2
    if args.timeout <= 0:
        print("error: --timeout must be greater than zero", file=sys.stderr)
        return 2
    if cpuset is not None and shutil.which("taskset") is None:
        print("error: --cpuset requires taskset", file=sys.stderr)
        return 2
    random.Random(args.random_seed).shuffle(points)
    if args.dry_run:
        for order, point in enumerate(points, start=1):
            point_dir = output / f"point-{point['key']}-r{point['repeat']:02d}"
            command = build_command(
                point,
                binary,
                config,
                point_dir,
                fixed_arguments,
                cpuset,
            )
            print(
                f"[{order}/{len(points)}] {point['key']} "
                f"repeat={point['repeat']} axes={point['axes']}"
            )
            print(f"  {shlex.join(command)}")
        return 0
    output.mkdir(parents=True, exist_ok=True)
    manifests = []
    for order, point in enumerate(points, start=1):
        print(
            f"[{order}/{len(points)}] {point['key']} repeat={point['repeat']} "
            f"axes={point['axes']}",
            flush=True,
        )
        manifests.append(
            run_point(
                point,
                order,
                binary,
                config,
                output,
                args.timeout,
                fixed_arguments,
                fixed_overrides,
                cpuset,
                args.require_clean_source,
                args.expected_source_commit,
                args.require_zero_suppression,
            )
        )
    write_aggregate(output, manifests)
    failures = [manifest for manifest in manifests if manifest.get("status") != "success"]
    print(f"finished {len(manifests)} points; failures={len(failures)}")
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
