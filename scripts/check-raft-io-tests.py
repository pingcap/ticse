#!/usr/bin/env python3
# Copyright 2026 PingCAP, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Check the independently specified Raft IO matrix against executed nextest cases."""

import argparse
from collections import Counter
from itertools import product
from pathlib import Path
from xml.etree import ElementTree

BINARY = "tests::cloud_engine_failpoints"
FAIR = "cases::test_raft_io_fairness::"
CRASH = "cases::test_raft_io_crash::"
MODES = ("1_false", "2_true")
SIZES = ("1_ReadableSize_1_", "2_ReadableSize__kb_512_", "3_ReadableSize__mb_1_")
# These names are part of the acceptance contract. Never generate this
# inventory from the test binary or the JUnit file being checked.
SHAPES = {
    FAIR + "test_raft_io_fairness_split_crash_image": (
        "within_keyspace", "keyspace_boundary", "multiple_keyspaces", "api_v1_boundary",
    ),
    FAIR + "test_raft_io_fairness_deleted_keyspace_merge_crash_image": (
        "left", "right", "into_api_v1", "from_api_v1",
    ),
    FAIR + "test_raft_io_fairness_dependency_release_crash_image": (
        "destroy", "destroy_with_self_edge", "snapshot", "snapshot_with_self_edge",
    ),
    FAIR + "test_resplit_follower_log_catchup_and_crash_reopen": (None,),
    FAIR + "test_merged_follower_installs_snapshot_then_replays_log": (None,),
    CRASH + "test_kill_after_persist_before_notify": ("leader", "follower"),
    CRASH + "test_sync_write_error_stops_store": ("leader", "follower"),
}
SINGLES = (
    FAIR + "test_crash_image_requires_durable_files_without_copying_live_cache",
    FAIR + "test_async_write_origin_survives_proposal_and_persist",
    FAIR + "test_flush_barrier_precedes_victim_on_disk_and_reopen",
    FAIR + "test_follower_commit_only_manifest_fences_victim_with_or_without_recovery_edge",
    FAIR + "test_independent_memtable_switch_recovers_overtaking_victim",
    FAIR + "test_legacy_maintenance_marker_fences_follower_manifest",
    FAIR + "test_maintenance_recovers_writes_acknowledged_before_leader_persist",
    FAIR + "test_memtable_switch_is_marked_and_recovers_with_fairness_disabled",
    FAIR + "test_raft_io_fairness_destroy_clears_self_dependency_without_parent_metadata",
    FAIR + "test_row_compaction_barrier_precedes_victim_on_disk_and_reopen",
    "cases::test_rfengine::test_double_wal_repair_retry_after_failure_or_exit",
    "cases::test_rfengine::test_cross_keyspace_reopen_across_compaction_publish",
    "cases::test_rfengine::test_rlog_loss_from_ignored_sync_dir_error",
)


def required(lane):
    if lane == "unit":
        inventory = Path(__file__).with_name("raft-io-unit-tests.txt")
        for line in inventory.read_text().splitlines():
            crate, name = line.split()
            yield crate, name
    elif lane == "upgrade":
        # The separate binary lane must explicitly run the ignored test.
        yield "test_cloud_server", "cluster::raft_io_upgrade::test_raft_io_rolling_upgrade_and_original_disk_rollback"
    else:
        for name, shapes in SHAPES.items():
            for (n, shape), mode, size in product(enumerate(shapes, 1), MODES, SIZES):
                case = f"::case_{n}_{shape}" if shape else ""
                yield BINARY, f"{name}{case}::fairness_enabled_{mode}::batch_size_{size}"
        for mode in MODES:
            yield BINARY, FAIR + "test_keyspace_name_reuse_after_destroy_and_restart::fair_" + mode
            yield BINARY, FAIR + "test_lightweight_rotation_reopens_split_and_writes::fair_" + mode
        for name in SINGLES:
            yield BINARY, name


def verify(lane, report):
    expected = Counter(required(lane))
    totals = {"unit": 164, "integration": 125, "upgrade": 1}
    if len(expected) != totals[lane] or any(count != 1 for count in expected.values()):
        raise ValueError("acceptance inventory changed or contains duplicates")
    seen = Counter()
    problems = []
    for case in report.iter("testcase"):
        key = case.get("classname"), case.get("name")
        if key not in expected:
            scoped = (
                lane == "integration" and key[0] == BINARY
                and key[1].startswith((FAIR + "test_", CRASH + "test_"))
            ) or (
                lane == "unit" and key[0] == "rfstore"
                and ("::test_raft_io_reorder_" in key[1]
                     or key[1].startswith(("store::peer_worker::persistence_",
                                           "store::peer_worker::persist::tests::")))
            )
            if lane == "unit" and key[0] == "merged_engine" and key[1].startswith(
                ("unsafe_recover::tests::test_unsafe_recover_check_clear_regions",
                 "unsafe_recover::tests::test_unsafe_recover_execute_clear_regions")
            ):
                scoped = True
            if scoped:
                problems.append(f"unclassified: {key}")
            continue
        seen[key] += 1
        for child in case:
            if child.tag in ("failure", "error", "skipped", "flakyFailure", "flakyError"):
                problems.append(f"{child.tag}: {key}")
    for key in sorted(expected):
        if seen[key] != 1:
            problems.append(f"expected one execution, found {seen[key]}: {key}")
    if problems:
        raise ValueError("\n".join(problems))
    return len(expected)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("lane", choices=("unit", "integration", "upgrade"))
    parser.add_argument("report", type=Path)
    args = parser.parse_args()
    try:
        count = verify(args.lane, ElementTree.parse(args.report))
    except ValueError as error:
        parser.error(str(error))
    print(f"Raft IO {args.lane}: {count} required test cases passed once each")


if __name__ == "__main__":
    main()
