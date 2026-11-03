#!/usr/bin/env python3
# Copyright 2026 PingCAP, Inc.
"""Validate the immutable high-density operating-limit policy."""

from __future__ import annotations

import hashlib
import json
import math
from pathlib import Path
import re

from witness_profile import validate_store_resources, workload_profile_resources


FIELDS = {
    "schema_version",
    "name",
    "min_steady_seconds",
    "min_samples",
    "min_throughput_ops_per_second",
    "max_read_p99_microseconds",
    "max_write_p99_microseconds",
    "max_full_store_average_cpu_cores",
    "max_full_store_peak_rss_bytes",
    "max_witness_pressure_write_rejections_delta",
    "max_witness_pressure_flush_requests_delta",
    "require_failure_bracket",
}
CALIBRATION_FIELDS = {
    "schema_version",
    "generated_at",
    "policy",
    "policy_sha256",
    "source_identity",
    "shape",
    "runtime_tikv_image",
    "status",
    "sustainable_full_peer_count_lower_bound",
    "first_failing_full_peer_count",
    "calibrated_full_region_limit",
    "stages",
    "interpretation",
}
CALIBRATION_SOURCE_FIELDS = {
    "shape",
    "tikv_sha",
    "pd_sha",
    "images",
    "monitor_images",
    "pool",
    "pool_id",
    "harness_sha256",
    "slo_policy_sha256",
    "node_selection",
    "store_resources",
    "workload_profile",
}


def positive_number(value, name):
    if (isinstance(value, bool) or not isinstance(value, (int, float))
            or not math.isfinite(value) or value <= 0):
        raise ValueError(name + " must be a positive finite number")
    return value


def load_policy(path: Path):
    """Return a strictly validated policy and the SHA-256 of its exact bytes."""
    try:
        raw = path.read_bytes()
        policy = json.loads(raw)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError("cannot read a valid high-density SLO policy") from error
    if not isinstance(policy, dict) or set(policy) != FIELDS or policy.get("schema_version") != 1:
        raise ValueError("high-density SLO policy has an unknown schema")
    if not isinstance(policy["name"], str) or not policy["name"].strip():
        raise ValueError("high-density SLO policy requires a name")
    for name in ("min_steady_seconds", "min_samples"):
        value = policy[name]
        minimum = 2 if name == "min_samples" else 1
        if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
            raise ValueError(name + f" must be an integer >= {minimum}")
    for name in ("min_throughput_ops_per_second", "max_read_p99_microseconds",
                 "max_write_p99_microseconds", "max_full_store_average_cpu_cores",
                 "max_full_store_peak_rss_bytes"):
        positive_number(policy[name], name)
    for name in ("max_witness_pressure_write_rejections_delta",
                 "max_witness_pressure_flush_requests_delta"):
        value = policy[name]
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise ValueError(name + " must be a non-negative integer")
    if not isinstance(policy["require_failure_bracket"], bool):
        raise ValueError("require_failure_bracket must be boolean")
    return policy, hashlib.sha256(raw).hexdigest()


def load_calibration(path: Path):
    """Return a structurally proven bracket and the SHA-256 of its exact bytes."""
    try:
        raw = path.read_bytes()
        evidence = json.loads(raw)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError("cannot read valid Full Region calibration evidence") from error
    if (not isinstance(evidence, dict) or set(evidence) != CALIBRATION_FIELDS
            or evidence.get("schema_version") != 1 or evidence.get("status") != "bracketed"):
        raise ValueError("Full Region calibration is not a bracketed schema-v1 result")
    source = evidence.get("source_identity")
    if not isinstance(source, dict) or set(source) != CALIBRATION_SOURCE_FIELDS:
        raise ValueError("Full Region calibration has no exact source identity")
    try:
        validate_store_resources(source["store_resources"])
        workload_profile_resources(source["workload_profile"])
    except ValueError as error:
        raise ValueError("Full Region calibration has invalid Store resources") from error
    if not re.fullmatch(r"[0-9a-f]{64}", str(evidence.get("policy_sha256") or "")):
        raise ValueError("Full Region calibration has no policy SHA-256")
    if source.get("slo_policy_sha256") != evidence["policy_sha256"]:
        raise ValueError("Full Region calibration policy identity is inconsistent")
    if source.get("shape") != evidence.get("shape"):
        raise ValueError("Full Region calibration shape identity is inconsistent")
    if not re.fullmatch(r"[0-9a-f]{64}", str(source.get("harness_sha256") or "")):
        raise ValueError("Full Region calibration has no harness SHA-256")
    if (not isinstance(evidence.get("runtime_tikv_image"), str)
            or "sha256:" not in evidence["runtime_tikv_image"]):
        raise ValueError("Full Region calibration has no runtime TiKV digest")
    limit = evidence.get("calibrated_full_region_limit")
    failure = evidence.get("first_failing_full_peer_count")
    if (isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0
            or evidence.get("sustainable_full_peer_count_lower_bound") != limit
            or isinstance(failure, bool) or not isinstance(failure, int) or failure <= limit):
        raise ValueError("Full Region calibration has no valid pass/fail bracket")
    stages = evidence.get("stages")
    if not isinstance(stages, list) or len(stages) < 2 or any(not isinstance(value, dict)
                                                               for value in stages):
        raise ValueError("Full Region calibration has incomplete stages")
    if any(not isinstance(value.get("passed"), bool) for value in stages):
        raise ValueError("Full Region calibration stages have invalid outcomes")
    counts = [value.get("full_peer_count_max") for value in stages]
    if (any(isinstance(value, bool) or not isinstance(value, int) or value <= 0
            for value in counts)
            or any(right <= left for left, right in zip(counts, counts[1:]))):
        raise ValueError("Full Region calibration stages are not strictly increasing")
    passing = [value["full_peer_count_max"] for value in stages if value["passed"]]
    failing = [value["full_peer_count_max"] for value in stages if not value["passed"]]
    outcomes = [value["passed"] for value in stages]
    if (not passing or not failing or max(passing) != limit or min(failing) != failure
            or any(outcomes[index] is False and outcomes[index + 1] is True
                   for index in range(len(outcomes) - 1))):
        raise ValueError("Full Region calibration stages do not prove its bracket")
    return evidence, hashlib.sha256(raw).hexdigest()
