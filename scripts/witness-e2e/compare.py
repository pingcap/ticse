#!/usr/bin/env python3
# Copyright 2026 PingCAP, Inc.
"""Build a fail-closed 2F1W versus 3F comparison from two completed runs."""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import math
import os
from pathlib import Path
import re

from witness_profile import (
    quantity, shape, validate_store_pod_resources, validate_store_resources,
    validate_workload_pods,
)


PAIRS = {"2:2:1": "2:2:2", "3:3:1": "3:3:3"}
MATCHED_IDENTITY_FIELDS = ("tikv_sha", "pd_sha", "images", "monitor_images",
                           "density_mode", "slo_policy_sha256",
                           "full_region_calibration_policy_sha256",
                           "full_region_calibration_runtime_tikv_image", "harness_sha256",
                           "pool", "pool_id", "workload_profile")
MATCHED_DENSITY_FIELDS = ("schema_version", "table", "seed", "target_regions",
                          "rows", "value_bytes", "payload_bytes", "key_range")
MATCHED_DATA_FIELDS = ("n", "payload_bytes", "checksum", "versions", "min_id", "max_id")
MATCHED_STEADY_FIELDS = ("schema_version", "seed", "rows", "payload_bytes", "seconds",
                         "interval", "concurrency", "write_percent")
FILE_PEAK_FIELDS = ("data_file_bytes", "data_allocated_bytes", "tikv_log_bytes")
MOUNT_USAGE_FIELDS = ("capacity_bytes", "minimum_available_bytes", "maximum_used_bytes")
RUNTIME_COUNTER_FIELDS = (
    "rfstore_witness_log_only_applied_entries_total",
    "rfstore_witness_pressure_write_rejections_total",
    "rfstore_witness_pressure_flush_requests_total",
)


def load(directory: Path, name: str):
    path = directory / name
    try:
        value = json.loads(path.read_text())
    except (OSError, json.JSONDecodeError) as error:
        raise RuntimeError(f"cannot read valid {name} from {directory}") from error
    if not isinstance(value, dict):
        raise RuntimeError(f"{name} in {directory} must be a JSON object")
    return value


def stage_file(prefix, label):
    """Return the immutable evidence filename selected for one comparison stage."""
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,31}", label):
        raise ValueError("stage label must be 1-32 lowercase letters, digits or hyphens")
    return prefix + (".json" if label == "default" else "-" + label + ".json")


def finite_number(value, name, *, positive=False):
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise RuntimeError(name + " must be a finite number")
    if positive and value <= 0:
        raise RuntimeError(name + " must be positive")
    if not positive and value < 0:
        raise RuntimeError(name + " must be non-negative")
    return value


def comparison(witness, control):
    finite_number(witness, "witness measurement")
    finite_number(control, "control measurement")
    if control == 0:
        return {"witness": witness, "control": control, "delta": witness - control,
                "ratio": None, "change_percent": None}
    return {"witness": witness, "control": control, "delta": witness - control,
            "ratio": witness / control, "change_percent": (witness - control) / control * 100}


def require_equal(left, right, fields, label):
    mismatches = [field for field in fields if left.get(field) != right.get(field)]
    if mismatches:
        raise RuntimeError(f"{label} differs between arms: {', '.join(mismatches)}")


def validate_density_contract(identity):
    try:
        validate_store_resources(identity.get("store_resources"))
    except ValueError as error:
        raise RuntimeError("run identity has invalid Store resources") from error
    mode = identity.get("density_mode")
    limit = identity.get("full_region_limit")
    calibration = identity.get("full_region_calibration_sha256")
    calibration_policy = identity.get("full_region_calibration_policy_sha256")
    calibration_image = identity.get("full_region_calibration_runtime_tikv_image")
    policy = identity.get("slo_policy_sha256")
    if not re.fullmatch(r"[0-9a-f]{64}", str(identity.get("harness_sha256") or "")):
        raise RuntimeError("run identity lacks its exact harness source SHA-256")
    if mode == "high":
        if (not re.fullmatch(r"[0-9a-f]{64}", str(policy or "")) or limit is not None
                or calibration is not None or calibration_policy is not None
                or calibration_image is not None):
            raise RuntimeError("high-density identity lacks its exact SLO policy contract")
    elif mode == "low":
        if (policy is not None or isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0
                or not re.fullmatch(r"[0-9a-f]{64}", str(calibration or ""))
                or not re.fullmatch(r"[0-9a-f]{64}", str(calibration_policy or ""))
                or not isinstance(calibration_image, str) or "sha256:" not in calibration_image):
            raise RuntimeError("low-density identity lacks bracketed calibration evidence")
    else:
        raise RuntimeError("comparison identity has an invalid density mode")


def distribution(values, label):
    if not isinstance(values, list) or not values:
        raise RuntimeError(label + " has no observations")
    ordered = sorted(finite_number(value, label) for value in values)

    def percentile(fraction):
        return ordered[max(0, math.ceil(len(ordered) * fraction) - 1)]

    return {"count": len(ordered), "p50": percentile(.50), "p95": percentile(.95),
            "p99": percentile(.99), "max": ordered[-1]}


def compare_distributions(witness, control):
    if witness["count"] != control["count"]:
        raise RuntimeError("fault comparison requires the same affected Region count")
    return {field: comparison(witness[field], control[field])
            for field in ("p50", "p95", "p99", "max")}


def validate_fault(directory, density, mode):
    result = load(directory, "node-fault-" + mode + ".json")
    if result.get("schema_version") != 1 or result.get("pd_down") is not (mode == "pd-down"):
        raise RuntimeError("node-fault mode or schema is invalid")
    if result.get("before_membership_sha256") != density.get("membership_sha256"):
        raise RuntimeError("node-fault membership differs from the frozen density layout")
    if result.get("failure") is not None or result.get("not_recovered") != []:
        raise RuntimeError("node-fault did not recover every affected Region")
    if (result.get("fault_started") is False or result.get("cleanup_verified") is False
            or result.get("cleanup_failure") is not None):
        raise RuntimeError("node-fault was not injected or its owned cleanup failed")
    verification_path = result.get("post_restore_verification_artifact")
    if verification_path is not None:
        if verification_path != "node-fault-" + mode + "-post-restore.json":
            raise RuntimeError("node-fault post-restore verification path is invalid")
        verification = load(directory, verification_path)
        if (verification.get("verified") is not True
                or verification.get("fault_store") != result.get("fault_store")):
            raise RuntimeError("node-fault post-restore verification failed")
    affected = result.get("affected_region_ids")
    ready = result.get("protocol_full_ready")
    if (not isinstance(affected, list) or not affected
            or any(isinstance(value, bool) or not isinstance(value, int) or value <= 0 for value in affected)
            or len(set(affected)) != len(affected) or not isinstance(ready, dict)
            or set(ready) != {str(value) for value in affected}):
        raise RuntimeError("node-fault has incomplete affected Region evidence")
    protocol_values = []
    for value in ready.values():
        if not isinstance(value, dict):
            raise RuntimeError("node-fault protocol readiness entry is invalid")
        protocol_values.append(finite_number(value.get("observed_upper_bound_seconds"),
                                             "protocol recovery bound"))
    protocol = distribution(protocol_values, "protocol recovery bound")
    observed = result.get("witness_leader_observed_region_ids")
    if (not isinstance(observed, list) or any(value not in affected for value in observed)
            or len(set(observed)) != len(observed)):
        raise RuntimeError("node-fault witness-leader samples are invalid")
    replacement_requested = result.get("replacement_requested")
    if not isinstance(replacement_requested, bool):
        raise RuntimeError("node-fault replacement mode is missing")
    replacement = None
    if replacement_requested:
        values = result.get("replacement_full_ready")
        if result.get("not_replaced") != [] or not isinstance(values, dict) or set(values) != set(ready):
            raise RuntimeError("node-fault replacement evidence is incomplete")
        replacement = distribution([
            finite_number(value.get("observed_upper_bound_seconds"), "replacement recovery bound")
            for value in values.values() if isinstance(value, dict)
        ], "replacement recovery bound")
        if replacement["count"] != len(affected):
            raise RuntimeError("node-fault replacement evidence omitted a Region")
    elif result.get("not_replaced") is not None:
        raise RuntimeError("node-fault has replacement residue when replacement was not requested")

    sql = None
    compact = result.get("read_write_rto")
    if mode == "pd-down":
        if compact is not None or not isinstance(result.get("read_write_rto_blocker"), str):
            raise RuntimeError("PD-down fault must keep SQL RTO explicitly unavailable")
    else:
        if (not isinstance(compact, dict) or compact.get("artifact") != "sql-rto-live-pd.json"
                or result.get("read_write_rto_blocker") is not None):
            raise RuntimeError("live-PD fault omitted its targeted SQL RTO artifact")
        evidence = load(directory, compact["artifact"])
        targets = evidence.get("targets")
        rows = evidence.get("rows")
        values = evidence.get("results")
        if (evidence.get("schema_version") != 1 or evidence.get("complete") is not True
                or evidence.get("cancelled") is True or not isinstance(targets, dict)
                or not targets or not isinstance(rows, list) or not isinstance(values, dict)
                or compact.get("target_region_count") != len(targets)):
            raise RuntimeError("targeted SQL RTO artifact is incomplete")
        try:
            target_ids = {int(region_id) for region_id in targets}
        except (TypeError, ValueError) as error:
            raise RuntimeError("targeted SQL RTO artifact has invalid Region IDs") from error
        target_rows = list(targets.values())
        if (not target_ids.issubset(set(affected)) or len(target_ids) != len(targets)
                or any(isinstance(row, bool) or not isinstance(row, int) or row < 0 for row in target_rows)
                or len(set(target_rows)) != len(target_rows) or rows != target_rows
                or set(values) != {str(row) for row in rows}):
            raise RuntimeError("targeted SQL RTO rows do not bind to affected Regions")
        sql = {}
        for kind in ("read", "write"):
            bounds = []
            for row in rows:
                state = values[str(row)].get(kind) if isinstance(values[str(row)], dict) else None
                if (not isinstance(state, dict) or state.get("success_after_stop") is not True
                        or state.get("failure_open") is not False):
                    raise RuntimeError("targeted SQL operation did not recover")
                bounds.append(finite_number(state.get("rto_upper_bound_seconds"),
                                            "targeted SQL recovery bound"))
            sql[kind] = distribution(bounds, "targeted SQL recovery bound")
            summary = compact.get("summary", {}).get(kind, {})
            if not math.isclose(summary.get("max_rto_upper_bound_seconds", -1), sql[kind]["max"],
                                rel_tol=0, abs_tol=1e-9):
                raise RuntimeError("compact SQL RTO summary differs from raw evidence")
    return {"affected_region_count": len(affected), "protocol": protocol,
            "witness_leader_observed_count": len(observed),
            "replacement_requested": replacement_requested, "replacement": replacement,
            "sql": sql}


def compare_faults(witness_directory, control_directory, witness_density, control_density,
                   density_mode):
    result = {}
    for mode in ("live-pd", "pd-down"):
        witness_exists = (witness_directory / ("node-fault-" + mode + ".json")).exists()
        control_exists = (control_directory / ("node-fault-" + mode + ".json")).exists()
        if witness_exists != control_exists:
            raise RuntimeError("fault evidence exists in only one comparison arm for " + mode)
        if not witness_exists:
            result[mode] = {"status": "not-run"}
            continue
        if density_mode != "low":
            raise RuntimeError("high-density comparison cannot contain fault evidence")
        witness = validate_fault(witness_directory, witness_density, mode)
        control = validate_fault(control_directory, control_density, mode)
        if (witness["affected_region_count"] != control["affected_region_count"]
                or witness["replacement_requested"] != control["replacement_requested"]):
            raise RuntimeError("fault arms differ in affected count or replacement mode")
        comparison_result = {"protocol": compare_distributions(witness["protocol"],
                                                                 control["protocol"])}
        if witness["sql"] is not None or control["sql"] is not None:
            if witness["sql"] is None or control["sql"] is None:
                raise RuntimeError("SQL RTO exists in only one fault arm")
            comparison_result["sql"] = {kind: compare_distributions(witness["sql"][kind],
                                                                      control["sql"][kind])
                                        for kind in ("read", "write")}
        else:
            comparison_result["sql"] = None
        if witness["replacement"] is not None or control["replacement"] is not None:
            if witness["replacement"] is None or control["replacement"] is None:
                raise RuntimeError("replacement RTO exists in only one fault arm")
            comparison_result["replacement"] = compare_distributions(witness["replacement"],
                                                                        control["replacement"])
        else:
            comparison_result["replacement"] = None
        result[mode] = {"status": "compared", "witness": witness, "control": control,
                        "comparison": comparison_result}
    return result


def store_inventory(identity, environment, expected_shape):
    if any(environment.get(key) != identity.get(key) for key in ("run_id", "tikv_sha", "pd_sha")):
        raise RuntimeError("environment identity does not match its rendered run")
    if environment.get("suspended") or environment.get("policies"):
        raise RuntimeError("comparison refuses a run with unresolved fault state")
    stores = environment.get("stores")
    pods = environment.get("pods")
    if not isinstance(stores, dict) or not isinstance(pods, dict):
        raise RuntimeError("comparison requires completed discovery evidence")
    try:
        validate_workload_pods(environment.get("workload_pods"), pods, identity.get("workload_profile"))
    except ValueError as error:
        raise RuntimeError("workload Pod resource evidence differs from frozen profile") from error
    profile = shape(expected_shape)
    capabilities = [store.get("capability") for store in stores.values() if isinstance(store, dict)]
    if (len(capabilities) != len(stores) or capabilities.count("full-v1") != profile["full"]
            or capabilities.count("log-only-v1") != profile["witness"]):
        raise RuntimeError("runtime Store capabilities do not match the frozen shape")
    image_ids = set()
    for store in stores.values():
        pod = pods.get(store.get("pod"))
        image = pod.get("images", {}).get("tikv") if isinstance(pod, dict) else None
        if not isinstance(image, str) or "sha256:" not in image:
            raise RuntimeError("runtime TiKV digest is missing from discovery evidence")
        image_ids.add(image)
        role = "witness" if store["capability"] == "log-only-v1" else "full"
        try:
            validate_store_pod_resources(store.get("resources"),
                                         identity["store_resources"][role])
        except (KeyError, ValueError) as error:
            raise RuntimeError("runtime Store Pod resources differ from frozen role") from error
    if len(image_ids) != 1:
        raise RuntimeError("one comparison arm used multiple runtime TiKV images")
    actual_cpu = finite_number(environment.get("actual_requested_cpu"),
                               "actual namespace CPU request", positive=True)
    budget = identity.get("resource_envelope", {}).get("actual", {}).get("cpu")
    finite_number(budget, "rendered CPU request", positive=True)
    if actual_cpu > budget + 1e-9:
        raise RuntimeError("actual namespace CPU request exceeds its frozen envelope")
    return stores, image_ids.pop()


def validate_node_selection(identity, has_witness):
    selectors = identity.get("node_selection")
    if (not isinstance(selectors, dict) or set(selectors) != {"full", "witness"}
            or any(not isinstance(value, dict) for value in selectors.values())
            or any(not isinstance(key, str) or not isinstance(value, str)
                   for selector in selectors.values() for key, value in selector.items())):
        raise RuntimeError("run identity has invalid node selection")
    if not has_witness and selectors["witness"]:
        raise RuntimeError("all-Full run declares a witness node selector")
    if has_witness and bool(selectors["full"]) != bool(selectors["witness"]):
        raise RuntimeError("witness run has only one side of heterogeneous node selection")
    return selectors


def summarize_node_hardware(identity, environment, stores):
    """Report whether Kubernetes node evidence proves a smaller witness host."""
    evidence = environment.get("node_hardware")
    pods = environment.get("pods")
    if (not isinstance(evidence, dict) or evidence.get("schema_version") != 1
            or not isinstance(evidence.get("nodes"), dict)
            or not isinstance(evidence.get("bindings"), dict) or not isinstance(pods, dict)):
        raise RuntimeError("comparison requires node hardware discovery evidence")
    selectors = validate_node_selection(identity, any(
        store.get("capability") == "log-only-v1" for store in stores.values()))
    if evidence.get("requested_selectors") != selectors:
        raise RuntimeError("node hardware evidence differs from frozen node selection")
    expected_selector_status = "verified" if any(selectors.values()) else "not-requested"
    if evidence.get("selector_status") != expected_selector_status:
        raise RuntimeError("node selector placement was not verified")

    rows = {"full": [], "witness": []}
    expected_bindings = {}
    for store_id, store in stores.items():
        pod = pods.get(store.get("pod"))
        node_name = pod.get("node") if isinstance(pod, dict) else None
        if not isinstance(node_name, str) or not node_name:
            raise RuntimeError("node hardware evidence lacks a Store placement")
        role = "witness" if store.get("capability") == "log-only-v1" else "full"
        expected = expected_bindings.setdefault(node_name, {"store_ids": [], "roles": [], "groups": []})
        expected["store_ids"].append(store_id)
        expected["roles"].append(role)
        expected["groups"].append(store.get("group"))
        node = evidence["nodes"].get(node_name)
        if not isinstance(node, dict):
            raise RuntimeError("node hardware inventory omitted a Store node")
        expected_selector = selectors[role]
        selected_labels = node.get("selected_labels")
        if expected_selector and (node.get("requested_selector") != expected_selector
                or not isinstance(selected_labels, dict)
                or selected_labels != {key: value for key, value in expected_selector.items()}
                or node.get("selector_match") is not True):
            raise RuntimeError("node hardware inventory does not prove its Store selector")
        cpu = memory = None
        try:
            cpu = float(quantity(node.get("capacity", {}).get("cpu"), "cpu"))
            memory = quantity(node.get("capacity", {}).get("memory"), "memory")
        except (TypeError, ValueError):
            pass
        rows[role].append({"store_id": store_id, "node": node_name,
                           "instance_type": node.get("instance_type"),
                           "capacity_cpu_cores": cpu, "capacity_memory_bytes": memory,
                           "provider_id_sha256": node.get("provider_id_sha256"),
                           "read_error": node.get("read_error")})
    if evidence["bindings"] != expected_bindings:
        raise RuntimeError("node hardware bindings differ from Store discovery")

    full = rows["full"]
    witness = rows["witness"]
    if not witness:
        smaller = {"status": "not-applicable", "smaller_than_every_full": None,
                   "instance_type_distinct": None}
    elif (not full or evidence.get("status") != "complete"
          or any(row["capacity_cpu_cores"] is None or row["capacity_memory_bytes"] is None
                 for row in full + witness)):
        smaller = {"status": "unverified", "smaller_than_every_full": None,
                   "instance_type_distinct": None}
    else:
        is_smaller = all(
            # Node capacity includes firmware/kernel reservations. A tiny RAM
            # difference cannot prove another hardware size; identical known
            # instance types cannot establish heterogeneous hardware either.
            not (candidate["instance_type"]
                 and candidate["instance_type"] == baseline["instance_type"])
            and candidate["capacity_cpu_cores"] <= baseline["capacity_cpu_cores"]
            and candidate["capacity_memory_bytes"] <= baseline["capacity_memory_bytes"]
            and (candidate["capacity_cpu_cores"] < baseline["capacity_cpu_cores"]
                 or candidate["capacity_memory_bytes"] * 100
                 <= baseline["capacity_memory_bytes"] * 99)
            for candidate in witness for baseline in full
        )
        full_types = {row["instance_type"] for row in full if row["instance_type"]}
        witness_types = {row["instance_type"] for row in witness if row["instance_type"]}
        distinct = (full_types.isdisjoint(witness_types)
                    if len(full_types) == len(witness_types) == 1 else None)
        smaller = {"status": "verified" if is_smaller else "not-demonstrated",
                   "smaller_than_every_full": is_smaller,
                   "instance_type_distinct": distinct}
    return {"inventory_status": evidence.get("status"),
            "instance_type_status": evidence.get("instance_type_status"),
            "selector_status": evidence.get("selector_status"),
            "requested_selectors": selectors,
            "by_role": rows, "witness_host_comparison": smaller,
            "scope": evidence.get("scope")}


def validate_density(directory, profile, label="default"):
    intent = load(directory, stage_file("density-intent", label))
    result = load(directory, stage_file("density", label))
    require_equal(intent, result, MATCHED_DENSITY_FIELDS, "density result and intent")
    if result.get("actual_table_regions") != intent.get("target_regions"):
        raise RuntimeError("density run did not reach its exact table Region target")
    total = result.get("total_region_count")
    if isinstance(total, bool) or not isinstance(total, int) or total <= 0:
        raise RuntimeError("density result has no valid total Region count")
    data = result.get("data")
    if not isinstance(data, dict):
        raise RuntimeError("density result omitted its verified data summary")
    if (data.get("n") != intent.get("rows") or data.get("payload_bytes") != intent.get("payload_bytes")
            or data.get("versions") != 0 or data.get("min_id") != 0
            or data.get("max_id") != intent.get("rows") - 1):
        raise RuntimeError("density data summary does not match the frozen intent")
    expected_multiplier = profile["group_size"] if profile["witness"] else None
    if result.get("witness_to_mean_full_peer_multiplier") != expected_multiplier:
        raise RuntimeError("density result has the wrong witness peer multiplier")
    counts = result.get("peer_counts")
    groups = result.get("group_summary")
    if not isinstance(counts, dict) or not isinstance(groups, dict):
        raise RuntimeError("density result omitted Store/group distribution")
    if any(isinstance(value, bool) or not isinstance(value, int) or value < 0 for value in counts.values()):
        raise RuntimeError("density result contains an invalid Store peer count")
    if any(not isinstance(value, dict) or value.get("total") != total for value in groups.values()):
        raise RuntimeError("a replica group does not cover every Region")
    membership = result.get("membership_sha256")
    if not isinstance(membership, str) or not re.fullmatch(r"[0-9a-z]+", membership):
        raise RuntimeError("density result omitted its membership fingerprint")
    return intent, result


def validate_steady(directory, density, label="default"):
    intent = load(directory, stage_file("steady-intent", label))
    result = load(directory, stage_file("steady", label))
    workload = result.get("workload")
    if not isinstance(workload, dict):
        raise RuntimeError("steady result omitted its workload summary")
    expected = {key: intent.get(key) for key in ("schema_version", "seed", "rows", "seconds",
                                                  "concurrency", "write_percent")}
    if any(workload.get(key) != value for key, value in expected.items()):
        raise RuntimeError("steady workload identity does not match its frozen intent")
    if (intent.get("rows") != density.get("rows")
            or intent.get("payload_bytes") != density.get("payload_bytes")):
        raise RuntimeError("steady intent does not match its frozen density data")
    if result.get("density_membership_sha256") != density.get("membership_sha256"):
        raise RuntimeError("Region membership changed between density and steady evidence")
    operations = workload.get("operations")
    reads = workload.get("reads")
    writes = workload.get("writes")
    for name, value in (("operations", operations), ("reads", reads), ("writes", writes)):
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise RuntimeError("steady workload has an invalid " + name)
    if operations <= 0 or reads + writes != operations:
        raise RuntimeError("steady workload operation counts are inconsistent")
    finite_number(workload.get("throughput_ops_per_second"), "steady throughput", positive=True)
    before = result.get("data_before")
    after = result.get("data_after")
    if (before != {"n": intent.get("rows"), "payload_bytes": intent.get("payload_bytes"), "versions": 0}
            or after != {"n": intent.get("rows"), "payload_bytes": intent.get("payload_bytes"),
                         "versions": writes}):
        raise RuntimeError("steady workload did not preserve and verify its frozen data")
    if (isinstance(result.get("samples"), bool) or not isinstance(result.get("samples"), int)
            or result["samples"] <= 0 or result.get("sample_interval_seconds") != intent.get("interval")):
        raise RuntimeError("steady resource sampling does not match its frozen interval")
    latency = workload.get("latency_microseconds")
    if not isinstance(latency, dict) or set(latency) != {"read", "write"}:
        raise RuntimeError("steady workload omitted latency summaries")
    for kind, count in (("read", reads), ("write", writes)):
        summary = latency[kind]
        if not isinstance(summary, dict) or summary.get("count") != count:
            raise RuntimeError("steady latency count is inconsistent")
        for field in ("mean", "min", "max", "p50_upper", "p95_upper", "p99_upper"):
            value = summary.get(field)
            if count:
                finite_number(value, f"{kind} {field}", positive=True)
            elif (field == "max" and value != 0) or (field != "max" and value is not None):
                raise RuntimeError("empty steady latency summary contains observations")
    return intent, result


def validate_volumes(directory, stores):
    catalog = load(directory, "artifacts/volume-catalog.json")
    claims = catalog.get("pvcs")
    mounts = catalog.get("store_mounts")
    if not isinstance(claims, list) or not isinstance(mounts, dict):
        raise RuntimeError("volume catalog omitted PVC or Store mount evidence")
    claims_by_name = {}
    for claim in claims:
        if not isinstance(claim, dict) or not isinstance(claim.get("name"), str):
            raise RuntimeError("volume catalog contains an invalid PVC")
        if claim["name"] in claims_by_name:
            raise RuntimeError("volume catalog contains a duplicate PVC")
        claims_by_name[claim["name"]] = claim
    used = set()
    totals = {role: {mount: {"requested_bytes": 0, "reported_bytes": 0}
                     for mount in ("data", "raft")} for role in ("full", "witness")}
    for store_id, store in stores.items():
        entry = mounts.get(store_id)
        paths = entry.get("claims") if isinstance(entry, dict) else None
        if not isinstance(paths, dict):
            raise RuntimeError("volume catalog omitted a Store's mounted claims")
        names = [paths.get("/var/lib/tikv"), paths.get("/var/lib/raft")]
        if any(not isinstance(name, str) or not name for name in names) or names[0] == names[1]:
            raise RuntimeError("data and Raft require two distinct mounted PVCs")
        role = "witness" if store.get("capability") == "log-only-v1" else "full"
        for mount, name in zip(("data", "raft"), names):
            if name in used or name not in claims_by_name:
                raise RuntimeError("mounted Store PVC is missing or shared")
            used.add(name)
            claim = claims_by_name[name]
            try:
                requested = quantity(claim["requested"], "memory")
                reported = quantity(claim["reported"], "memory")
            except (KeyError, TypeError, ValueError) as error:
                raise RuntimeError("Store PVC has no supported requested/reported capacity") from error
            totals[role][mount]["requested_bytes"] += requested
            totals[role][mount]["reported_bytes"] += reported
    return {"by_role": totals, "capacity_enforcement": catalog.get("capacity_enforcement"),
            "interpretation": "PVC requests/reported capacity only; quota and billable SKU remain unverified"}


def summarize_file_peaks(steady, stores):
    peaks = steady.get("sampled_file_peaks")
    if not isinstance(peaks, dict) or set(peaks) != set(stores):
        raise RuntimeError("steady file peaks do not cover the exact runtime Store inventory")
    roles = {role: {field: 0 for field in FILE_PEAK_FIELDS} for role in ("full", "witness")}
    for store_id, values in peaks.items():
        if not isinstance(values, dict):
            raise RuntimeError("steady file peak entry is invalid")
        role = "witness" if stores[store_id]["capability"] == "log-only-v1" else "full"
        for field in FILE_PEAK_FIELDS:
            roles[role][field] += finite_number(values.get(field), "sampled " + field)
    roles["all"] = {field: roles["full"][field] + roles["witness"][field]
                    for field in FILE_PEAK_FIELDS}
    return roles


def summarize_mount_usage(steady, stores):
    observations = steady.get("sampled_mounts")
    sample_count = observations.get("sample_count") if isinstance(observations, dict) else None
    if (not isinstance(observations, dict) or observations.get("schema_version") != 1
            or isinstance(sample_count, bool) or not isinstance(sample_count, int)
            or sample_count <= 0 or sample_count != steady.get("samples")):
        raise RuntimeError("steady mounted-filesystem evidence has the wrong sample identity")
    values = observations.get("stores")
    if not isinstance(values, dict) or set(values) != set(stores):
        raise RuntimeError("steady mounted-filesystem evidence does not cover every Store")
    roles = {role: {mount: {field: 0 for field in MOUNT_USAGE_FIELDS}
                            for mount in ("data", "raft")}
             for role in ("full", "witness")}
    for store_id, value in values.items():
        role = "witness" if stores[store_id]["capability"] == "log-only-v1" else "full"
        if not isinstance(value, dict) or value.get("role") != role:
            raise RuntimeError("steady mounted-filesystem Store role is invalid")
        mounts = value.get("mounts")
        if not isinstance(mounts, dict) or set(mounts) != {"data", "raft"}:
            raise RuntimeError("steady mounted-filesystem evidence omitted data or Raft")
        for mount, point in mounts.items():
            if (not isinstance(point, dict)
                    or set(point) != {*MOUNT_USAGE_FIELDS, "device_id", "fsid", "fs_type"}
                    or isinstance(point.get("device_id"), bool)
                    or not isinstance(point.get("device_id"), int)
                    or not isinstance(point.get("fsid"), str) or not point["fsid"]
                    or not isinstance(point.get("fs_type"), str) or not point["fs_type"]
                    or "overlay" in point["fs_type"]):
                raise RuntimeError("steady mounted-filesystem entry is incomplete or unreliable")
            numbers = {}
            for field in MOUNT_USAGE_FIELDS:
                number = point.get(field)
                if (isinstance(number, bool) or not isinstance(number, int) or number < 0
                        or (field == "capacity_bytes" and number == 0)):
                    raise RuntimeError("steady mounted-filesystem byte count is invalid")
                numbers[field] = number
            if (numbers["minimum_available_bytes"] > numbers["capacity_bytes"]
                    or numbers["maximum_used_bytes"]
                    != numbers["capacity_bytes"] - numbers["minimum_available_bytes"]):
                raise RuntimeError("steady mounted-filesystem usage is inconsistent")
            for field, number in numbers.items():
                roles[role][mount][field] += number
        if mounts["data"]["device_id"] == mounts["raft"]["device_id"]:
            raise RuntimeError("steady data and Raft evidence uses the same mounted device")
    roles["all"] = {
        mount: {field: roles["full"][mount][field] + roles["witness"][mount][field]
                for field in MOUNT_USAGE_FIELDS}
        for mount in ("data", "raft")
    }
    return roles


def summarize_runtime_usage(steady, stores):
    runtime = steady.get("runtime_metrics")
    if (not isinstance(runtime, dict) or runtime.get("schema_version") != 1
            or runtime.get("sample_count") != steady.get("samples")
            or isinstance(runtime.get("sample_count"), bool) or runtime["sample_count"] < 2):
        raise RuntimeError("steady runtime metrics require at least two matching samples")
    values = runtime.get("stores")
    if not isinstance(values, dict) or set(values) != set(stores):
        raise RuntimeError("steady runtime metrics do not cover the exact Store inventory")
    roles = {role: {"store_count": 0, "total_average_cpu_cores": 0,
                    "sum_per_store_peak_rss_bytes": 0, "max_witness_peer_count": 0,
                    "counter_deltas": {name: 0 for name in RUNTIME_COUNTER_FIELDS}}
             for role in ("full", "witness")}
    for store_id, value in values.items():
        if not isinstance(value, dict):
            raise RuntimeError("steady runtime Store entry is invalid")
        role = "witness" if stores[store_id]["capability"] == "log-only-v1" else "full"
        if (value.get("role") != role or value.get("sample_count") != runtime["sample_count"]
                or finite_number(value.get("sample_window_seconds"),
                                 "metric sample window", positive=True) <= 0):
            raise RuntimeError("steady runtime Store role or window is invalid")
        cpu = finite_number(value.get("average_cpu_cores"), "average CPU cores")
        rss = finite_number(value.get("peak_rss_bytes"), "sampled peak RSS", positive=True)
        finite_number(value.get("process_start_time_seconds"), "process start time", positive=True)
        peer_min = value.get("witness_peer_count_min")
        peer_max = value.get("witness_peer_count_max")
        if (isinstance(peer_min, bool) or not isinstance(peer_min, int) or peer_min < 0
                or isinstance(peer_max, bool) or not isinstance(peer_max, int) or peer_max < peer_min
                or (role == "full" and peer_max != 0) or (role == "witness" and peer_min <= 0)):
            raise RuntimeError("steady runtime witness peer count is inconsistent with Store capability")
        counters = value.get("counter_deltas")
        if not isinstance(counters, dict) or set(counters) != set(RUNTIME_COUNTER_FIELDS):
            raise RuntimeError("steady runtime counter deltas are incomplete")
        aggregate = roles[role]
        aggregate["store_count"] += 1
        aggregate["total_average_cpu_cores"] += cpu
        aggregate["sum_per_store_peak_rss_bytes"] += rss
        aggregate["max_witness_peer_count"] = max(aggregate["max_witness_peer_count"], peer_max)
        for name in RUNTIME_COUNTER_FIELDS:
            aggregate["counter_deltas"][name] += finite_number(counters[name], name + " delta")
    for value in roles.values():
        count = value["store_count"]
        value["mean_average_cpu_cores_per_store"] = (
            None if count == 0 else value["total_average_cpu_cores"] / count)
        value["mean_per_store_peak_rss_bytes"] = (
            None if count == 0 else value["sum_per_store_peak_rss_bytes"] / count)
    declared = runtime.get("by_role")
    if not isinstance(declared, dict) or set(declared) != set(roles):
        raise RuntimeError("steady runtime role summary differs from per-Store evidence")
    exact_fields = ("store_count", "max_witness_peer_count")
    numeric_fields = ("total_average_cpu_cores", "mean_average_cpu_cores_per_store",
                      "sum_per_store_peak_rss_bytes", "mean_per_store_peak_rss_bytes")
    for role, expected in roles.items():
        actual = declared.get(role)
        if (not isinstance(actual, dict)
                or any(actual.get(field) != expected[field] for field in exact_fields)
                or set(actual.get("counter_deltas", {})) != set(RUNTIME_COUNTER_FIELDS)):
            raise RuntimeError("steady runtime role summary differs from per-Store evidence")
        for field in numeric_fields:
            left, right = actual.get(field), expected[field]
            if ((left is None) != (right is None)
                    or (left is not None and not math.isclose(
                        finite_number(left, field), right, rel_tol=1e-12, abs_tol=1e-12))):
                raise RuntimeError("steady runtime role summary differs from per-Store evidence")
        for name in RUNTIME_COUNTER_FIELDS:
            if not math.isclose(finite_number(actual["counter_deltas"][name], name + " delta"),
                                expected["counter_deltas"][name], rel_tol=1e-12, abs_tol=1e-12):
                raise RuntimeError("steady runtime role summary differs from per-Store evidence")
    return roles


def summarize_envelope(identity, environment):
    envelope = identity.get("resource_envelope")
    if not isinstance(envelope, dict):
        raise RuntimeError("identity omitted its resource envelope")
    result = {}
    for scope in ("actual", "scheduler"):
        values = envelope.get(scope)
        if not isinstance(values, dict):
            raise RuntimeError("resource envelope omitted " + scope)
        result[scope] = {}
        for field in ("cpu", "memory", "fastDisk"):
            result[scope][field] = finite_number(values.get(field), f"{scope} {field}")
    result["discovered_namespace_cpu"] = finite_number(environment.get("actual_requested_cpu"),
                                                        "actual namespace CPU request", positive=True)
    return result


def parse_timestamp(value):
    if not isinstance(value, str):
        raise RuntimeError("pricing observed_at must be an ISO-8601 string")
    try:
        parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise RuntimeError("pricing observed_at must be an ISO-8601 timestamp") from error
    if parsed.tzinfo is None:
        raise RuntimeError("pricing observed_at must include a timezone")
    return value


def price_result(path, witness_identity, control_identity):
    if path is None:
        return {"status": "unmeasured",
                "reason": "no provenance-stamped total-owned-testbed pricing input was supplied"}
    pricing = load(path.parent, path.name)
    required_strings = ("currency", "region", "billing_mode", "period", "source", "scope")
    if pricing.get("schema_version") != 1 or any(not isinstance(pricing.get(key), str)
                                                  or not pricing[key].strip() for key in required_strings):
        raise RuntimeError("pricing metadata is incomplete")
    if pricing["scope"] != "total-owned-testbed":
        raise RuntimeError("pricing scope must be total-owned-testbed")
    parse_timestamp(pricing.get("observed_at"))
    if not re.fullmatch(r"[0-9a-f]{64}", str(pricing.get("source_sha256", ""))):
        raise RuntimeError("pricing must bind its raw source with source_sha256")
    if not isinstance(pricing.get("includes"), list) or not pricing["includes"]:
        raise RuntimeError("pricing must enumerate included cost categories")
    if not isinstance(pricing.get("exclusions"), list):
        raise RuntimeError("pricing exclusions must be a list")
    arms = pricing.get("arms")
    if not isinstance(arms, dict) or set(arms) != {witness_identity["run_id"], control_identity["run_id"]}:
        raise RuntimeError("pricing arms must match the two exact run IDs")

    totals = {}
    for identity in (witness_identity, control_identity):
        arm = arms[identity["run_id"]]
        if not isinstance(arm, dict) or arm.get("shape") != identity["shape"]:
            raise RuntimeError("pricing arm shape does not match its run")
        line_items = arm.get("line_items")
        if not isinstance(line_items, list) or not line_items:
            raise RuntimeError("pricing arm requires non-empty line items")
        amount = 0.0
        names = set()
        for item in line_items:
            if not isinstance(item, dict) or any(not isinstance(item.get(key), str) or not item[key].strip()
                                                  for key in ("name", "sku")):
                raise RuntimeError("pricing line item has no name or SKU")
            if item["name"] in names:
                raise RuntimeError("pricing line item names must be unique within an arm")
            names.add(item["name"])
            count = finite_number(item.get("quantity"), "pricing quantity", positive=True)
            unit = finite_number(item.get("unit_price"), "pricing unit price")
            subtotal = finite_number(item.get("amount"), "pricing amount")
            if not math.isclose(count * unit, subtotal, rel_tol=1e-9, abs_tol=1e-9):
                raise RuntimeError("pricing line item amount differs from quantity * unit_price")
            amount += subtotal
        total = finite_number(arm.get("total"), "pricing arm total", positive=True)
        if not math.isclose(amount, total, rel_tol=1e-9, abs_tol=1e-9):
            raise RuntimeError("pricing line items do not sum to the arm total")
        totals[identity["run_id"]] = total
    witness_total = totals[witness_identity["run_id"]]
    control_total = totals[control_identity["run_id"]]
    return {"status": "measured", "currency": pricing["currency"], "region": pricing["region"],
            "billing_mode": pricing["billing_mode"], "period": pricing["period"],
            "observed_at": pricing["observed_at"], "source": pricing["source"],
            "source_sha256": pricing["source_sha256"], "scope": pricing["scope"],
            "includes": pricing["includes"], "exclusions": pricing["exclusions"],
            "totals": {"witness": witness_total, "control": control_total},
            "absolute_savings": control_total - witness_total,
            "savings_percent": (control_total - witness_total) / control_total * 100}


def compare_runs(witness_directory: Path, control_directory: Path, pricing_path: Path | None = None,
                 *, density_label="default", steady_label="default"):
    witness_directory = witness_directory.resolve()
    control_directory = control_directory.resolve()
    if witness_directory == control_directory:
        raise RuntimeError("comparison requires two distinct run directories")
    witness_identity = load(witness_directory, "identity.json")
    control_identity = load(control_directory, "identity.json")
    witness_shape = witness_identity.get("shape")
    if PAIRS.get(witness_shape) != control_identity.get("shape"):
        raise RuntimeError("comparison requires 2:2:1 vs 2:2:2 or 3:3:1 vs 3:3:3")
    if witness_identity.get("run_id") == control_identity.get("run_id"):
        raise RuntimeError("comparison arms must have distinct run IDs")
    if witness_identity.get("dfs_bucket") == control_identity.get("dfs_bucket"):
        raise RuntimeError("comparison arms must use isolated DFS buckets")
    if witness_identity.get("dfs_prefix") == control_identity.get("dfs_prefix"):
        raise RuntimeError("comparison arms must use isolated DFS prefixes")
    validate_density_contract(witness_identity)
    validate_density_contract(control_identity)
    require_equal(witness_identity, control_identity, MATCHED_IDENTITY_FIELDS, "frozen identity")
    if witness_identity["store_resources"]["full"] != control_identity["store_resources"]["full"]:
        raise RuntimeError("Full Store resources differ between comparison arms")
    witness_selection = validate_node_selection(witness_identity, True)
    control_selection = validate_node_selection(control_identity, False)
    if witness_selection["full"] != control_selection["full"]:
        raise RuntimeError("Full node selector differs between comparison arms")

    witness_environment = load(witness_directory, "environment.json")
    control_environment = load(control_directory, "environment.json")
    witness_stores, witness_image = store_inventory(witness_identity, witness_environment, witness_shape)
    control_stores, control_image = store_inventory(control_identity, control_environment,
                                                     control_identity["shape"])
    if witness_image != control_image:
        raise RuntimeError("runtime TiKV image digest differs between arms")
    witness_nodes = summarize_node_hardware(witness_identity, witness_environment, witness_stores)
    control_nodes = summarize_node_hardware(control_identity, control_environment, control_stores)

    witness_density_intent, witness_density = validate_density(
        witness_directory, shape(witness_shape), density_label)
    control_density_intent, control_density = validate_density(control_directory,
                                                               shape(control_identity["shape"]),
                                                               density_label)
    require_equal(witness_density_intent, control_density_intent, MATCHED_DENSITY_FIELDS,
                  "density intent")
    require_equal(witness_density["data"], control_density["data"], MATCHED_DATA_FIELDS,
                  "density data")
    if witness_density["total_region_count"] != control_density["total_region_count"]:
        raise RuntimeError("total Region count differs between arms")

    witness_steady_intent, witness_steady = validate_steady(
        witness_directory, witness_density, steady_label)
    control_steady_intent, control_steady = validate_steady(
        control_directory, control_density, steady_label)
    require_equal(witness_steady_intent, control_steady_intent, MATCHED_STEADY_FIELDS,
                  "steady workload intent")

    witness_envelope = summarize_envelope(witness_identity, witness_environment)
    control_envelope = summarize_envelope(control_identity, control_environment)
    requests = {scope: {field: comparison(witness_envelope[scope][field],
                                          control_envelope[scope][field])
                        for field in ("cpu", "memory", "fastDisk")}
                for scope in ("actual", "scheduler")}
    requests["discovered_namespace_cpu"] = comparison(
        witness_envelope["discovered_namespace_cpu"], control_envelope["discovered_namespace_cpu"])

    witness_volumes = validate_volumes(witness_directory, witness_stores)
    control_volumes = validate_volumes(control_directory, control_stores)
    volume_comparison = {}
    for mount in ("data", "raft"):
        volume_comparison[mount] = {}
        for field in ("requested_bytes", "reported_bytes"):
            witness_total = sum(witness_volumes["by_role"][role][mount][field]
                                for role in ("full", "witness"))
            control_total = sum(control_volumes["by_role"][role][mount][field]
                                for role in ("full", "witness"))
            volume_comparison[mount][field] = comparison(witness_total, control_total)

    witness_peaks = summarize_file_peaks(witness_steady, witness_stores)
    control_peaks = summarize_file_peaks(control_steady, control_stores)
    file_comparison = {field: comparison(witness_peaks["all"][field],
                                         control_peaks["all"][field])
                       for field in FILE_PEAK_FIELDS}
    witness_mounts = summarize_mount_usage(witness_steady, witness_stores)
    control_mounts = summarize_mount_usage(control_steady, control_stores)
    mount_comparison = {
        mount: {field: comparison(witness_mounts["all"][mount][field],
                                  control_mounts["all"][mount][field])
                for field in MOUNT_USAGE_FIELDS}
        for mount in ("data", "raft")
    }
    witness_runtime = summarize_runtime_usage(witness_steady, witness_stores)
    control_runtime = summarize_runtime_usage(control_steady, control_stores)
    runtime_comparison = {}
    for field in ("total_average_cpu_cores", "sum_per_store_peak_rss_bytes"):
        witness_total = sum(witness_runtime[role][field] for role in ("full", "witness"))
        control_total = sum(control_runtime[role][field] for role in ("full", "witness"))
        runtime_comparison[field] = comparison(witness_total, control_total)
    witness_workload = witness_steady["workload"]
    control_workload = control_steady["workload"]
    latency = {}
    for kind in ("read", "write"):
        latency[kind] = {}
        for field in ("mean", "p50_upper", "p95_upper", "p99_upper"):
            left = witness_workload["latency_microseconds"][kind][field]
            right = control_workload["latency_microseconds"][kind][field]
            latency[kind][field] = None if left is None or right is None else comparison(left, right)
    fault_recovery = compare_faults(witness_directory, control_directory,
                                    witness_density, control_density,
                                    witness_identity["density_mode"])

    return {"schema_version": 1, "generated_at": dt.datetime.now(dt.timezone.utc).isoformat(),
            "comparison_tool_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
            "arms": {"witness": {"run_id": witness_identity["run_id"], "shape": witness_shape,
                                   "directory": str(witness_directory)},
                     "control": {"run_id": control_identity["run_id"],
                                  "shape": control_identity["shape"],
                                  "directory": str(control_directory)}},
            "matched_evidence": {"tikv_sha": witness_identity["tikv_sha"],
                                  "pd_sha": witness_identity["pd_sha"],
                                  "runtime_tikv_image": witness_image,
                                  "density_label": density_label,
                                  "steady_label": steady_label,
                                  "density_intent": witness_density_intent,
                                  "density_data": witness_density["data"],
                                  "total_region_count": witness_density["total_region_count"],
                                  "full_region_limits": {
                                      "witness": witness_identity["full_region_limit"],
                                      "control": control_identity["full_region_limit"]},
                                  "full_region_calibration_sha256": {
                                      "witness": witness_identity["full_region_calibration_sha256"],
                                      "control": control_identity["full_region_calibration_sha256"]},
                                  "node_selection": {"witness": witness_selection,
                                                     "control": control_selection},
                                  "store_resources": {"witness": witness_identity["store_resources"],
                                                      "control": control_identity["store_resources"]},
                                  "steady_intent": witness_steady_intent},
            "resource_requests": requests,
            "node_hardware": {"witness": witness_nodes, "control": control_nodes,
                              "interpretation": "A smaller Pod request is not a smaller host; only the captured node capacity and instance-type evidence can demonstrate the latter"},
            "volume_capacity": {"comparison": volume_comparison,
                                "witness_by_role": witness_volumes["by_role"],
                                "control_by_role": control_volumes["by_role"],
                                "mounted_observations": {
                                    "comparison": mount_comparison,
                                    "witness_by_role": witness_mounts,
                                    "control_by_role": control_mounts,
                                    "scope": "statfs capacity and sum of per-Store sampled minimum available bytes; shared filesystems may include other users; not quota, SKU, or a simultaneous aggregate peak"},
                                "capacity_enforcement": "unverified",
                                "interpretation": witness_volumes["interpretation"]},
            "sampled_main_data_peaks": {"comparison": file_comparison,
                                        "witness_by_role": witness_peaks,
                                        "control_by_role": control_peaks,
                                        "scope": "sampled /var/lib/tikv files only; not continuous or Raft-volume peaks"},
            "runtime_process_usage": {"comparison": runtime_comparison,
                                      "witness_by_role": witness_runtime,
                                      "control_by_role": control_runtime,
                                      "scope": "average process CPU over one uninterrupted window and sum of per-Store sampled RSS peaks"},
            "performance": {"throughput_ops_per_second": comparison(
                                witness_workload["throughput_ops_per_second"],
                                control_workload["throughput_ops_per_second"]),
                            "latency_microseconds": latency,
                            "witness_samples": witness_steady["samples"],
                            "control_samples": control_steady["samples"],
                            "scope": "fixed-concurrency closed-loop result; not an open-loop saturation SLO"},
            "fault_recovery": fault_recovery,
            "cost": price_result(pricing_path, witness_identity, control_identity)}


def save(path: Path, value):
    path = path.resolve()
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    with temporary.open("w") as output:
        json.dump(value, output, indent=2)
        output.write("\n")
        output.flush()
        os.fsync(output.fileno())
    temporary.chmod(0o600)
    temporary.replace(path)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--witness", required=True, type=Path)
    parser.add_argument("--control", required=True, type=Path)
    parser.add_argument("--pricing", type=Path,
                        help="optional provenance-stamped total-owned-testbed pricing JSON")
    parser.add_argument("--density-label", default="default")
    parser.add_argument("--steady-label", default="default")
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    result = compare_runs(args.witness, args.control, args.pricing,
                          density_label=args.density_label, steady_label=args.steady_label)
    save(args.output, result)
    print(json.dumps({"output": str(args.output.resolve()), "witness": result["arms"]["witness"],
                      "control": result["arms"]["control"], "cost_status": result["cost"]["status"]},
                     sort_keys=True))


if __name__ == "__main__":
    main()
