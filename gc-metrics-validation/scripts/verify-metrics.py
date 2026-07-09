#!/usr/bin/env python3

import argparse
import json
import re
import sys
from collections import defaultdict
from decimal import Decimal, InvalidOperation
from pathlib import Path


METRIC_RE = re.compile(r"^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{(.*)\})?\s+(\S+)(?:\s+.*)?$")
SAFE_POINT_ROUNDING_TOLERANCE = 1024


def parse_labels(raw_labels):
    labels = {}
    if raw_labels is None or raw_labels == "":
        return labels

    pos = 0
    length = len(raw_labels)
    while pos < length:
        key_start = pos
        while pos < length and raw_labels[pos] not in "=":
            pos += 1
        if pos == key_start or pos >= length:
            raise ValueError(f"invalid label set near: {raw_labels[key_start:]}")
        key = raw_labels[key_start:pos]
        pos += 1
        if pos >= length or raw_labels[pos] != '"':
            raise ValueError(f"label {key!r} is missing quoted value")
        pos += 1

        value_chars = []
        while pos < length:
            char = raw_labels[pos]
            if char == "\\":
                pos += 1
                if pos >= length:
                    raise ValueError(f"label {key!r} ends with a dangling escape")
                value_chars.append(raw_labels[pos])
                pos += 1
                continue
            if char == '"':
                pos += 1
                break
            value_chars.append(char)
            pos += 1
        else:
            raise ValueError(f"label {key!r} is missing closing quote")

        labels[key] = "".join(value_chars)
        if pos == length:
            break
        if raw_labels[pos] != ",":
            raise ValueError(f"expected comma after label {key!r}")
        pos += 1
        if pos == length:
            raise ValueError("label set ends with a trailing comma")

    return labels


def parse_metrics(path):
    samples = []
    for line_number, line in enumerate(Path(path).read_text(encoding="utf-8").splitlines(), start=1):
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue

        match = METRIC_RE.match(stripped)
        if not match:
            raise ValueError(f"{path}:{line_number}: invalid Prometheus sample: {line}")

        try:
            value = Decimal(match.group(3))
        except InvalidOperation as exc:
            raise ValueError(f"{path}:{line_number}: invalid metric value: {match.group(3)}") from exc

        samples.append(
            {
                "name": match.group(1),
                "labels": parse_labels(match.group(2)),
                "value": value,
            }
        )
    return samples


def load_pd_states(path):
    with Path(path).open(encoding="utf-8") as file:
        return json.load(file)


def pd_states_by_keyspace_id(pd_states):
    states_by_id = {}
    for state in pd_states.get("states", []):
        keyspace_id = state.get("keyspace_id")
        if keyspace_id is None:
            continue
        states_by_id[int(keyspace_id)] = state
    return states_by_id


def metric_values(samples, name, keyspace_name=None):
    values = []
    for sample in samples:
        if sample["name"] != name:
            continue
        if keyspace_name is not None and sample["labels"].get("keyspace_name") != keyspace_name:
            continue
        values.append(sample["value"])
    return values


def keyspace_sizes(samples):
    sizes = defaultdict(lambda: Decimal(0))
    for sample in samples:
        if sample["name"] != "tikv_keyspace_size_bytes":
            continue
        keyspace_name = sample["labels"].get("keyspace_name")
        if keyspace_name is None:
            continue
        sizes[keyspace_name] += sample["value"]
    return sizes


def unknown_keyspace_label_values(samples):
    unknown_values = set()
    for sample in samples:
        if sample["name"] != "tikv_raftstore_keyspace_gc_safe_points":
            continue
        for value in sample["labels"].values():
            if value.startswith("<unknown_"):
                unknown_values.add(value)
    return sorted(unknown_values)


def decimal_to_json(value):
    if value.is_finite() and value == value.to_integral_value():
        return int(value)
    return str(value)


def safe_point_delta(expected, observed):
    return abs(int(expected) - int(observed))


def safe_point_matches_metric(expected, observed):
    return safe_point_delta(expected, observed) <= SAFE_POINT_ROUNDING_TOLERANCE


def add_check(checks, name, passed, details):
    checks.append(
        {
            "name": name,
            "passed": bool(passed),
            "details": details,
        }
    )


def add_pd_state_strict_checks(checks, pd_states, args):
    states_by_id = pd_states_by_keyspace_id(pd_states)
    expected = {
        args.small_keyspace: {
            "keyspace_id": args.small_keyspace_id,
            "gc_safe_point": int(args.expected_small_gc_safe_point),
        },
        args.large_keyspace: {
            "keyspace_id": args.large_keyspace_id,
            "gc_safe_point": int(args.expected_large_gc_safe_point),
        },
    }

    for keyspace_name, expectation in expected.items():
        state = states_by_id.get(expectation["keyspace_id"])
        gc_safe_point = state.get("gc_safe_point") if state is not None else None
        gc_safe_point_matches = gc_safe_point is not None and int(gc_safe_point) == expectation["gc_safe_point"]
        gc_safe_point_nonzero = gc_safe_point is not None and int(gc_safe_point) != 0
        add_check(
            checks,
            f"pd_gc_state_present_for_{keyspace_name}",
            state is not None,
            {
                "keyspace": keyspace_name,
                "keyspace_id": expectation["keyspace_id"],
                "observed_keyspace_ids": sorted(states_by_id),
            },
        )
        add_check(
            checks,
            f"pd_gc_safe_point_nonzero_for_{keyspace_name}",
            state is not None and gc_safe_point_nonzero,
            {
                "keyspace": keyspace_name,
                "keyspace_id": expectation["keyspace_id"],
                "observed_gc_safe_point": gc_safe_point,
            },
        )
        add_check(
            checks,
            f"pd_gc_safe_point_matches_expected_for_{keyspace_name}",
            state is not None and gc_safe_point_matches,
            {
                "keyspace": keyspace_name,
                "keyspace_id": expectation["keyspace_id"],
                "expected_gc_safe_point": expectation["gc_safe_point"],
                "observed_gc_safe_point": gc_safe_point,
            },
        )


def verify(args):
    samples = parse_metrics(args.metrics)
    pd_states = load_pd_states(args.pd_states)
    threshold = Decimal(args.threshold_bytes)
    expected_large_gc_safe_point = Decimal(args.expected_large_gc_safe_point)
    sizes = keyspace_sizes(samples)
    small_size = sizes[args.small_keyspace]
    large_size = sizes[args.large_keyspace]
    large_gc_values = metric_values(
        samples,
        "tikv_raftstore_keyspace_gc_safe_points",
        args.large_keyspace,
    )
    small_gc_values = metric_values(
        samples,
        "tikv_raftstore_keyspace_gc_safe_points",
        args.small_keyspace,
    )
    legacy_gc_values = metric_values(samples, "tikv_gcworker_autogc_safe_point")
    unknown_keyspace_labels = unknown_keyspace_label_values(samples)
    large_gc_metric_present = len(large_gc_values) > 0
    small_gc_metric_present = len(small_gc_values) > 0
    legacy_null_keyspace_metric_present = len(legacy_gc_values) > 0

    checks = []
    add_check(
        checks,
        "large_keyspace_size_at_or_above_threshold",
        large_size >= threshold,
        {
            "keyspace": args.large_keyspace,
            "size_bytes": decimal_to_json(large_size),
            "threshold_bytes": decimal_to_json(threshold),
        },
    )
    add_check(
        checks,
        "small_keyspace_size_below_threshold",
        small_size < threshold,
        {
            "keyspace": args.small_keyspace,
            "size_bytes": decimal_to_json(small_size),
            "threshold_bytes": decimal_to_json(threshold),
        },
    )
    add_check(
        checks,
        "large_keyspace_gc_safe_point_present",
        large_gc_metric_present,
        {
            "keyspace": args.large_keyspace,
            "sample_count": len(large_gc_values),
        },
    )
    add_check(
        checks,
        "large_keyspace_gc_safe_point_matches_expected",
        large_gc_metric_present
        and all(
            safe_point_matches_metric(expected_large_gc_safe_point, value)
            for value in large_gc_values
        ),
        {
            "keyspace": args.large_keyspace,
            "expected": decimal_to_json(expected_large_gc_safe_point),
            "observed": [decimal_to_json(value) for value in large_gc_values],
            "observed_delta": [
                safe_point_delta(expected_large_gc_safe_point, value)
                for value in large_gc_values
            ],
            "rounding_tolerance": SAFE_POINT_ROUNDING_TOLERANCE,
        },
    )
    add_check(
        checks,
        "small_keyspace_gc_safe_point_absent",
        not small_gc_metric_present,
        {
            "keyspace": args.small_keyspace,
            "sample_count": len(small_gc_values),
            "observed": [decimal_to_json(value) for value in small_gc_values],
        },
    )
    add_check(
        checks,
        "legacy_gc_safe_point_present",
        legacy_null_keyspace_metric_present,
        {
            "sample_count": len(legacy_gc_values),
            "observed": [decimal_to_json(value) for value in legacy_gc_values],
        },
    )
    add_check(
        checks,
        "unknown_keyspace_labels_absent",
        args.allow_unknown_keyspace_label or len(unknown_keyspace_labels) == 0,
        {
            "allow_unknown_keyspace_label": args.allow_unknown_keyspace_label,
            "unknown_keyspace_labels": unknown_keyspace_labels,
        },
    )

    if args.small_keyspace_id is not None or args.large_keyspace_id is not None or args.expected_small_gc_safe_point is not None:
        if args.small_keyspace_id is None or args.large_keyspace_id is None or args.expected_small_gc_safe_point is None:
            raise ValueError(
                "--small-keyspace-id, --large-keyspace-id, and --expected-small-gc-safe-point must be set together"
            )
        add_pd_state_strict_checks(checks, pd_states, args)

    observed_large_gc_safe_point = large_gc_values[0] if large_gc_values else None
    report = {
        "data_dir": args.data_dir,
        "threshold_bytes": decimal_to_json(threshold),
        "keyspaces": {
            "small": {
                "name": args.small_keyspace,
                "size_bytes": decimal_to_json(small_size),
                "gc_metric_present": small_gc_metric_present,
            },
            "large": {
                "name": args.large_keyspace,
                "size_bytes": decimal_to_json(large_size),
                "gc_metric_present": large_gc_metric_present,
                "expected_gc_safe_point": decimal_to_json(expected_large_gc_safe_point),
                "observed_gc_safe_point": (
                    decimal_to_json(observed_large_gc_safe_point)
                    if observed_large_gc_safe_point is not None
                    else None
                ),
            },
        },
        "legacy_null_keyspace_metric_present": legacy_null_keyspace_metric_present,
        "unknown_keyspace_labels": unknown_keyspace_labels,
        "stale_cleanup": "skipped",
        "passed": all(check["passed"] for check in checks),
        "checks": checks,
        "inputs": {
            "large_keyspace": args.large_keyspace,
            "small_keyspace": args.small_keyspace,
            "threshold_bytes": decimal_to_json(threshold),
            "expected_large_gc_safe_point": decimal_to_json(expected_large_gc_safe_point),
        },
        "pd_states": pd_states,
        "sample_count": len(samples),
        "sizes_by_keyspace": {
            keyspace_name: decimal_to_json(sizes[keyspace_name])
            for keyspace_name in sorted(sizes)
        },
    }
    return report


def parse_args():
    parser = argparse.ArgumentParser(description="Verify GC metrics validation output.")
    parser.add_argument("--metrics", required=True)
    parser.add_argument("--pd-states", required=True)
    parser.add_argument("--report", required=True)
    parser.add_argument("--threshold-bytes", required=True)
    parser.add_argument("--small-keyspace", required=True)
    parser.add_argument("--large-keyspace", required=True)
    parser.add_argument("--expected-large-gc-safe-point", required=True)
    parser.add_argument("--allow-unknown-keyspace-label", action="store_true")
    parser.add_argument("--small-keyspace-id", type=int)
    parser.add_argument("--large-keyspace-id", type=int)
    parser.add_argument("--expected-small-gc-safe-point")
    parser.add_argument("--data-dir")
    return parser.parse_args()


def main():
    args = parse_args()
    try:
        report = verify(args)
    except Exception as exc:
        print(f"verify-metrics.py: {exc}", file=sys.stderr)
        return 2

    report_path = Path(args.report)
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    if report["passed"]:
        return 0
    print(f"metric verification failed; report written to {report_path}", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
