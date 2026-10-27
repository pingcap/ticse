#!/usr/bin/env python3
# Copyright 2026 PingCAP, Inc.
"""Validate the immutable high-density operating-limit policy."""

from __future__ import annotations

import hashlib
import json
import math
from pathlib import Path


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
