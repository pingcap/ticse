#!/usr/bin/env python3
# Copyright 2026 PingCAP, Inc.
"""Derive a bracketed Full-Store Region limit from immutable high-density runs."""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
from pathlib import Path
import re

from compare import (
    MATCHED_DATA_FIELDS,
    finite_number,
    load,
    require_equal,
    save as save_result,
    stage_file,
    summarize_node_hardware,
    summarize_mount_usage,
    store_inventory,
    summarize_runtime_usage,
    validate_density,
    validate_steady,
    validate_volumes,
)
from slo_policy import load_policy
from witness_profile import shape


MATCHED_IDENTITY_FIELDS = ("shape", "tikv_sha", "pd_sha", "images", "monitor_images",
                           "pool", "pool_id", "harness_sha256", "slo_policy_sha256",
                           "node_selection", "store_resources", "workload_profile")
MATCHED_DENSITY_FIELDS = ("schema_version", "table", "seed", "rows", "value_bytes",
                          "payload_bytes", "key_range")
MATCHED_STEADY_FIELDS = ("schema_version", "seed", "rows", "payload_bytes", "seconds",
                         "interval", "concurrency", "write_percent")
SOURCE_IDENTITY_FIELDS = ("shape", "tikv_sha", "pd_sha", "images", "monitor_images",
                          "pool", "pool_id", "harness_sha256", "slo_policy_sha256",
                          "node_selection", "store_resources", "workload_profile")


def stage(directory: Path, policy, policy_sha, *, density_label="default",
          steady_label="default"):
    directory = directory.resolve()
    identity = load(directory, "identity.json")
    if (identity.get("density_mode") != "high" or identity.get("full_region_limit") is not None
            or identity.get("slo_policy_sha256") != policy_sha
            or not re.fullmatch(r"[0-9a-f]{64}", str(identity.get("harness_sha256") or ""))):
        raise RuntimeError("calibration requires a high-density run bound to the exact SLO policy and harness sources")
    if list(directory.glob("node-fault*.json")):
        raise RuntimeError("high-density calibration refuses fault evidence")
    environment = load(directory, "environment.json")
    stores, runtime_image = store_inventory(identity, environment, identity.get("shape"))
    node_hardware = summarize_node_hardware(identity, environment, stores)
    profile = shape(identity["shape"])
    density_intent, density = validate_density(directory, profile, density_label)
    steady_intent, steady = validate_steady(directory, density, steady_label)
    mount_usage = summarize_mount_usage(steady, stores)
    runtime = summarize_runtime_usage(steady, stores)
    validate_volumes(directory, stores)

    # Observation quality cannot establish a hardware-capacity failure. An
    # undersampled higher stage must never manufacture a passing/failing bracket.
    if steady_intent["seconds"] < policy["min_steady_seconds"]:
        raise RuntimeError("calibration observation is shorter than the frozen policy requires")
    if steady["samples"] < policy["min_samples"]:
        raise RuntimeError("calibration observation has too few metric samples for the frozen policy")
    violations = []
    workload = steady["workload"]
    if workload["throughput_ops_per_second"] < policy["min_throughput_ops_per_second"]:
        violations.append("throughput below policy")
    for kind in ("read", "write"):
        limit = policy["max_" + kind + "_p99_microseconds"]
        if workload["latency_microseconds"][kind]["p99_upper"] > limit:
            violations.append(kind + " P99 above policy")

    full_counts = []
    for store_id, store in stores.items():
        if store["capability"] != "full-v1":
            continue
        full_counts.append(density["peer_counts"][store_id])
        sample = steady["runtime_metrics"]["stores"][store_id]
        if sample["average_cpu_cores"] > policy["max_full_store_average_cpu_cores"]:
            violations.append("Full Store average CPU above policy: " + store_id)
        if sample["peak_rss_bytes"] > policy["max_full_store_peak_rss_bytes"]:
            violations.append("Full Store sampled RSS above policy: " + store_id)
    if not full_counts:
        raise RuntimeError("calibration run has no Full Stores")
    # These counters describe pressure caused by W, but they increment on the
    # Full data leader that rejects a proposal or requests a checkpoint flush.
    # Reading the LogOnly process would silently accept an overloaded group.
    full_leaders = runtime["full"]["counter_deltas"]
    limits = {
        "rfstore_witness_pressure_write_rejections_total":
            policy["max_witness_pressure_write_rejections_delta"],
        "rfstore_witness_pressure_flush_requests_total":
            policy["max_witness_pressure_flush_requests_delta"],
    }
    for name, limit in limits.items():
        if full_leaders[name] > limit:
            violations.append(name + " above policy")
    return {
        "run_id": identity["run_id"],
        "directory": str(directory),
        "shape": identity["shape"],
        "runtime_tikv_image": runtime_image,
        "density_label": density_label,
        "steady_label": steady_label,
        "identity": identity,
        "density_intent": density_intent,
        "density_files": {prefix + "_sha256": hashlib.sha256(
            (directory / stage_file(prefix, density_label)).read_bytes()).hexdigest()
                          for prefix in ("density-intent", "density")},
        "density_data": density["data"],
        "steady_intent": steady_intent,
        "target_table_regions": density["actual_table_regions"],
        "total_region_count": density["total_region_count"],
        "full_peer_count_min": min(full_counts),
        "full_peer_count_mean": sum(full_counts) / len(full_counts),
        "full_peer_count_max": max(full_counts),
        "witness_peer_count_max": runtime["witness"]["max_witness_peer_count"],
        "throughput_ops_per_second": workload["throughput_ops_per_second"],
        "read_p99_microseconds": workload["latency_microseconds"]["read"]["p99_upper"],
        "write_p99_microseconds": workload["latency_microseconds"]["write"]["p99_upper"],
        "runtime_by_role": runtime,
        "mounted_filesystems_by_role": mount_usage,
        "node_hardware": node_hardware,
        "reuse_provenance": {
            "testbed_identity": steady.get("testbed_identity"),
            "expected_testbed_identity": {key: environment.get(key)
                                          for key in ("namespace", "owner_uid")},
            "pod_runtime": steady.get("pod_runtime"),
            "process_starts": {key: value["process_start_time_seconds"]
                               for key, value in steady["runtime_metrics"]["stores"].items()},
            "started_unix": workload.get("started_unix"),
            "elapsed_seconds": workload.get("elapsed_seconds"),
        },
        "passed": not violations,
        "violations": violations,
    }


def validate_reused_testbed(previous, current):
    """Keep sequential stages from one unchanged testbed explicitly correlated."""
    if previous["directory"] != current["directory"] or previous["identity"] != current["identity"]:
        raise RuntimeError("reused testbed stages require the same directory and frozen identity")
    if current["density_intent"].get("density_reuse") != {
            "label": previous["density_label"], **previous["density_files"]}:
        raise RuntimeError("reused testbed calibration requires linked in-place density stages")
    for value in (previous, current):
        proof = value["reuse_provenance"]
        owner = proof["testbed_identity"]
        if (not isinstance(owner, dict) or set(owner) != {"namespace", "owner_uid"}
                or any(not isinstance(item, str) or not item for item in owner.values())
                or owner != proof["expected_testbed_identity"]):
            raise RuntimeError("reused testbed stage lacks its matching namespace/owner identity")
        pods = proof["pod_runtime"]
        if (not isinstance(pods, dict) or set(pods) != {"before", "after"}
                or not isinstance(pods["before"], dict) or not pods["before"]
                or pods["before"] != pods["after"]):
            raise RuntimeError("reused testbed stage lacks unchanged Pod/container evidence")
        finite_number(proof["started_unix"], "reused stage start time", positive=True)
        elapsed = finite_number(proof["elapsed_seconds"], "reused stage duration", positive=True)
        if elapsed < value["steady_intent"]["seconds"]:
            raise RuntimeError("reused testbed stage ended before its frozen duration")
    before, after = previous["reuse_provenance"], current["reuse_provenance"]
    if any(before[key] != after[key] for key in ("testbed_identity", "pod_runtime", "process_starts")):
        raise RuntimeError("reused testbed owner, Pod/container or process changed between stages")
    if after["started_unix"] < before["started_unix"] + before["elapsed_seconds"]:
        raise RuntimeError("reused testbed density stages overlap or run out of order")


def calibrate_stages(stage_inputs, policy_path: Path):
    """Calibrate distinct immutable stages, allowing sequential testbed reuse."""
    if len(stage_inputs) < 2:
        raise RuntimeError("calibration requires at least two frozen density stages")
    policy, policy_sha = load_policy(policy_path.resolve())
    stages = []
    selected = set()
    for directory, density_label, steady_label in stage_inputs:
        stage_file("density", density_label)
        stage_file("steady", steady_label)
        key = (Path(directory).resolve(), density_label, steady_label)
        if key in selected:
            raise RuntimeError("calibration selects the same frozen stage more than once")
        selected.add(key)
        stages.append(stage(key[0], policy, policy_sha, density_label=density_label,
                            steady_label=steady_label))
    stages.sort(key=lambda value: value["full_peer_count_max"])
    counts = [value["full_peer_count_max"] for value in stages]
    if len(set(counts)) != len(counts):
        raise RuntimeError("calibration stages must have distinct Full peer counts")
    targets = [value["target_table_regions"] for value in stages]
    if any(right <= left for left, right in zip(targets, targets[1:])):
        raise RuntimeError("calibration table Region targets must increase with Full peer counts")
    baseline = stages[0]
    runs = {}
    dfs = {}
    labels = {}
    reused = False
    for value in stages:
        identity = value["identity"]
        run_id = identity["run_id"]
        if run_id in runs:
            validate_reused_testbed(runs[run_id], value)
            seen_density, seen_steady = labels[run_id]
            if value["density_label"] in seen_density or value["steady_label"] in seen_steady:
                raise RuntimeError("reused testbed stages require distinct density and steady labels")
            reused = True
        else:
            labels[run_id] = (set(), set())
        labels[run_id][0].add(value["density_label"])
        labels[run_id][1].add(value["steady_label"])
        runs[run_id] = value
        namespace = (identity.get("dfs_bucket"), identity.get("dfs_prefix"))
        if namespace in dfs and dfs[namespace] != run_id:
            raise RuntimeError("different calibration runs must have isolated DFS namespaces")
        dfs[namespace] = run_id
        require_equal(baseline["identity"], identity, MATCHED_IDENTITY_FIELDS,
                      "calibration identity")
        require_equal(baseline["density_intent"], value["density_intent"],
                      MATCHED_DENSITY_FIELDS, "calibration density workload")
        require_equal(baseline["density_data"], value["density_data"],
                      MATCHED_DATA_FIELDS, "calibration data")
        require_equal(baseline["steady_intent"], value["steady_intent"],
                      MATCHED_STEADY_FIELDS, "calibration steady workload")
        if value["runtime_tikv_image"] != baseline["runtime_tikv_image"]:
            raise RuntimeError("calibration runtime TiKV image differs between stages")
    seen_failure = False
    passing = []
    failing = []
    for value in stages:
        if value["passed"]:
            if seen_failure:
                raise RuntimeError("calibration evidence is non-monotonic: a higher stage passed after failure")
            passing.append(value)
        else:
            seen_failure = True
            failing.append(value)
    lower_bound = passing[-1]["full_peer_count_max"] if passing else None
    first_failure = failing[0]["full_peer_count_max"] if failing else None
    bracketed = lower_bound is not None and first_failure is not None
    if bracketed:
        status = "bracketed"
    elif lower_bound is None:
        status = "no-passing-stage"
    elif policy["require_failure_bracket"]:
        status = "incomplete-no-failure-bracket"
    else:
        status = "lower-bound-only"
    compact = []
    for value in stages:
        compact.append({key: value[key] for key in (
            "run_id", "directory", "shape", "target_table_regions", "total_region_count",
            "density_label", "steady_label",
            "full_peer_count_min", "full_peer_count_mean", "full_peer_count_max",
            "witness_peer_count_max", "throughput_ops_per_second", "read_p99_microseconds",
            "write_p99_microseconds", "runtime_by_role", "mounted_filesystems_by_role",
            "node_hardware", "passed", "violations")})
        compact[-1]["reuse_provenance"] = value["reuse_provenance"]
    return {
        "schema_version": 1,
        "generated_at": dt.datetime.now(dt.timezone.utc).isoformat(),
        "policy": policy,
        "policy_sha256": policy_sha,
        "source_identity": {field: baseline["identity"][field]
                            for field in SOURCE_IDENTITY_FIELDS},
        "shape": baseline["shape"],
        "runtime_tikv_image": baseline["runtime_tikv_image"],
        "status": status,
        "sustainable_full_peer_count_lower_bound": lower_bound,
        "first_failing_full_peer_count": first_failure,
        "calibrated_full_region_limit": lower_bound if bracketed else None,
        "stages": compact,
        "interpretation": ("K is emitted only with a passing stage and a strictly higher failing stage under the pre-bound policy. "
                           + ("Reused-testbed stages are correlated capacity samples, not independent repetitions."
                              if reused else "Stages use independent run/DFS namespaces.")),
    }


def calibrate(directories, policy_path: Path, *, density_label="default",
              steady_label="default"):
    return calibrate_stages([(directory, density_label, steady_label)
                             for directory in directories], policy_path)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--policy", required=True, type=Path)
    inputs = parser.add_mutually_exclusive_group(required=True)
    inputs.add_argument("--run", action="append", type=Path)
    inputs.add_argument("--stage", action="append", nargs=3,
                        metavar=("RUN", "DENSITY_LABEL", "STEADY_LABEL"),
                        help="repeat for distinct sequential stages on one owned testbed")
    parser.add_argument("--density-label", default="default")
    parser.add_argument("--steady-label", default="default")
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    if args.stage:
        if args.density_label != "default" or args.steady_label != "default":
            parser.error("--stage includes its labels; do not also pass global stage labels")
        result = calibrate_stages(args.stage, args.policy)
    else:
        result = calibrate(args.run, args.policy, density_label=args.density_label,
                           steady_label=args.steady_label)
    save_result(args.output, result)
    print(json.dumps({"output": str(args.output.resolve()), "status": result["status"],
                      "calibrated_full_region_limit": result["calibrated_full_region_limit"]},
                     sort_keys=True))


if __name__ == "__main__":
    main()
