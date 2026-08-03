#!/usr/bin/env python3
# Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

from __future__ import annotations

import argparse
import configparser
import dataclasses
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


SCRIPT_DIR = Path(__file__).resolve().parents[1]
HARNESS_DIR = SCRIPT_DIR / "sysbench"
SPEC = importlib.util.spec_from_file_location(
    "sysbench_harness", HARNESS_DIR / "sysbench_harness.py"
)
assert SPEC is not None and SPEC.loader is not None
sysbench_harness = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = sysbench_harness
SPEC.loader.exec_module(sysbench_harness)

RUNNER_SPEC = importlib.util.spec_from_file_location(
    "sysbench_runner", HARNESS_DIR / "sysbench_runner.py"
)
assert RUNNER_SPEC is not None and RUNNER_SPEC.loader is not None
sysbench_runner = importlib.util.module_from_spec(RUNNER_SPEC)
sys.modules[RUNNER_SPEC.name] = sysbench_runner
RUNNER_SPEC.loader.exec_module(sysbench_runner)


class SysbenchHarnessTest(unittest.TestCase):
    def test_manifest_pins_exactly_ten_workloads_and_common_source(self) -> None:
        manifest = json.loads((HARNESS_DIR / "manifest.json").read_text())
        workloads = set(manifest["files"]) - {"oltp_common.lua"}

        self.assertEqual(10, len(workloads))
        self.assertEqual(workloads, set(manifest["event_sql_contract"]))
        self.assertEqual(
            "ebf1c90da05dea94648165e4f149abc20c979557",
            manifest["source_commit"],
        )
        self.assertEqual(
            "84373141a915b05c5542f719140481c5d21975b92124c8019e5ab63f7af9845c",
            manifest["binary_sha256"],
        )
        self.assertEqual(
            set(manifest["files"]) | {"prepare.lua"},
            set(manifest["generated_sha256"]),
        )

    def test_insert_normalization_allows_only_one_table_assignment(self) -> None:
        upstream = '''function event()
   local table_name = "sbtest" .. sysbench.rand.uniform(1, sysbench.opt.tables)
   con:query(table_name)
end
'''
        generated = '''function event()
   local table_name = "sbtest" .. worker_table_num
   con:query(table_name)
end
'''

        self.assertEqual(
            sysbench_harness.normalize_insert_table_assignment(upstream),
            sysbench_harness.normalize_insert_table_assignment(generated),
        )

    def test_bulk_compatibility_keeps_one_buffer_append_per_event(self) -> None:
        source = '''function event()
   if cursize == 0 then
      con:bulk_insert_init("INSERT")
   end
   cursize = cursize + 1
   con:bulk_insert_next("(1,1,'','')")
end
'''

        self.assertEqual(
            ["bulk_insert_init", "bulk_insert_next"],
            sysbench_harness.connection_calls(source),
        )
        self.assertNotIn("con:query", source)

    def test_bulk_patch_uses_one_fixed_primary_key_offset_per_phase(self) -> None:
        patch = (HARNESS_DIR / "patches" / "bulk_insert.patch").read_text()

        self.assertIn("bulk_insert_id_offset", patch)
        self.assertIn("cursize = sysbench.opt.bulk_insert_id_offset", patch)
        self.assertIn("bulk_insert_started = true", patch)

    def test_prepare_uses_exact_schema_and_bounded_thousand_row_batches(self) -> None:
        source = (HARNESS_DIR / "prepare.lua").read_text()

        self.assertIn("local load_batch_rows = 1000", source)
        self.assertIn("PRIMARY KEY (id)", source)
        self.assertIn("INDEX k_%d (k)", source)
        self.assertIn("INSERT INTO sbtest%d (id, k, c, pad) VALUES %s", source)
        self.assertNotIn("AUTO_INCREMENT", source)
        self.assertNotIn("CREATE INDEX", source)

    def test_create_database_routes_before_ddl(self) -> None:
        source = (HARNESS_DIR / "prepare.lua").read_text()

        self.assertRegex(
            source,
            r"(?s)local function create_database\(\).*"
            r"route_table\(connection, 1\)\s+"
            r'connection:query\("CREATE DATABASE sbtest"\)',
        )

    def test_prepare_ddl_stays_on_catalog_fragment_zero(self) -> None:
        source = (HARNESS_DIR / "prepare.lua").read_text()

        self.assertRegex(
            source,
            r"(?s)local function prepare_ddl\(\).*"
            r"local connection = connect\(\)\s+"
            r"route_table\(connection, 1\)\s+"
            r"for table_num = 1, sysbench\.opt\.tables do.*"
            r"create_table\(connection, table_num\)\s+end\s+"
            r"connection:disconnect\(\)",
        )
        self.assertRegex(
            source,
            r"local function create_table\(connection, table_num\)\s+"
            r"connection:query",
        )


class SysbenchRunnerTest(unittest.TestCase):
    def test_sysbench_shell_orchestrators_parse(self) -> None:
        for script in sorted(HARNESS_DIR.glob("*.sh")):
            with self.subTest(script=script.name):
                result = subprocess.run(
                    ["bash", "-n", str(script)],
                    check=False,
                    capture_output=True,
                    text=True,
                )
                self.assertEqual("", result.stderr)
                self.assertEqual(0, result.returncode)

    def test_baseline_restart_uses_valid_jq_scheduler_keys(self) -> None:
        source = (HARNESS_DIR / "restart_baseline_cluster.sh").read_text()

        self.assertIn('.["leader-schedule-limit"]', source)
        self.assertNotIn(".['", source)

    def test_baseline_restart_stops_candidate_topology_before_reusing_ports(self) -> None:
        source = (HARNESS_DIR / "restart_baseline_cluster.sh").read_text()

        self.assertIn('CANDIDATE_PD_UNIT="tg-m1-sysbench-clean1-pd"', source)
        self.assertIn('CANDIDATE_BULK_PD_UNIT="tg-m1-sb-bulk-pd"', source)
        self.assertIn('CANDIDATE_CSE_UNIT="tg-m1-sysbench-clean1-cse"', source)
        self.assertIn(
            'CANDIDATE_BOOTSTRAP_CSE_UNIT="tg-m1-sb-bulk-bootstrap-cse"',
            source,
        )
        self.assertIn(
            'CANDIDATE_TIPROXY_UNIT="tg-m1-sysbench-clean1-tiproxy"',
            source,
        )

    def test_baseline_prepare_fixes_scale_concurrency_and_presplit(self) -> None:
        source = (HARNESS_DIR / "prepare_baseline_populated_dataset.sh").read_text()

        self.assertIn('[[ "${TABLES}" == 32 ]]', source)
        self.assertIn('[[ "${TABLE_SIZE}" == 10000000 ]]', source)
        self.assertIn('[[ "${THREADS}" == 32 ]]', source)
        self.assertIn('[[ "${DATABASE}" == sbtest_baseline ]]', source)
        self.assertIn('"CREATE DATABASE ${DATABASE}"', source)
        self.assertEqual(2, source.count("REGIONS 8"))
        self.assertIn("INDEX k_%d", source)
        self.assertIn("table_group_routing=off prepare_data", source)
        self.assertIn("region-schedule-limit=2048", source)
        self.assertIn('distribution: "tiup-playground-nightly"', source)
        self.assertNotIn('-v load="${load_seconds}"', source)
        self.assertIn('logical_prepare_seconds: $total_seconds', source)
        self.assertIn('region_count_before_load: $region_count_before', source)
        self.assertIn('region_count_after_load: $region_count_after', source)

    def test_baseline_insert_reset_uses_bounded_deletes_and_exact_validation(self) -> None:
        source = (HARNESS_DIR / "reset_baseline_oltp_insert_rows.sh").read_text()

        self.assertIn("readonly DELETE_BATCH_ROWS=10000", source)
        self.assertIn("readonly DELETE_WORKERS=8", source)
        self.assertIn(
            "WHERE id < 1 OR id > ${TABLE_SIZE} LIMIT ${DELETE_BATCH_ROWS}",
            source,
        )
        self.assertIn('[[ "${positive}" == "${TABLE_SIZE}" ]]', source)
        self.assertIn('[[ "${total}" == "${TABLE_SIZE}" ]]', source)
        self.assertIn('[[ "${out_of_range_before}" == "${deleted}" ]]', source)
        self.assertIn('[[ "${out_of_range_after}" == 0 ]]', source)

    def test_baseline_bulk_insert_uses_a_verified_empty_database(self) -> None:
        source = (HARNESS_DIR / "run_baseline_bulk_insert_scenario.sh").read_text()

        self.assertIn('readonly database="sbtest_bulk_baseline_t${threads}_', source)
        self.assertIn("--table_group_routing=off prepare_ddl", source)
        self.assertIn('[[ "${table_count}" == 32 ]]', source)
        self.assertIn('[[ "${row_count}" == 0 ]]', source)
        self.assertIn("--workload bulk_insert.lua", source)
        self.assertIn('--mysql-db "${database}"', source)
        self.assertIn('cd "${BASELINE_ROOT}/harness"', source)
        self.assertIn('"${SYSBENCH_BINARY}" prepare.lua', source)
        self.assertNotIn('"${BASELINE_ROOT}/harness/prepare.lua"', source)

    def test_candidate_activation_restores_clean1_pd_after_stopping_baseline(self) -> None:
        source = (HARNESS_DIR / "activate_candidate_cluster.sh").read_text()

        self.assertIn('readonly -a STORAGE_HOSTS=(i4i-test-1 i4i-test-2 i4i-test-3)', source)
        self.assertIn("${BASELINE_TIDB_UNIT}.service ${BASELINE_TIKV_UNIT}.service", source)
        self.assertIn("--name=pd-clean1", source)
        self.assertIn("--data-dir=${CANDIDATE_ROOT}/runtime/pd-data", source)
        self.assertIn('bash "${RESTART_SCRIPT}"', source)

    def test_candidate_activation_invokes_restart_with_selected_root(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            stub_dir = Path(directory)
            ssh_stub = stub_dir / "ssh"
            ssh_stub.write_text("#!/bin/sh\nexit 0\n")
            ssh_stub.chmod(0o755)
            bash_stub = stub_dir / "bash"
            bash_stub.write_text(
                "#!/bin/sh\n"
                "case \"$1\" in\n"
                "  */restart_candidate_cluster.sh) ;;\n"
                "  *) exit 9 ;;\n"
                "esac\n"
                "printf '%s\\n' \"$CANDIDATE_ROOT\"\n"
            )
            bash_stub.chmod(0o755)
            candidate_root = "/tmp/table-group-m1-candidate"
            environment = os.environ.copy()
            environment.update(
                {
                    "CANDIDATE_ROOT": candidate_root,
                    "CONTROL_HOST": "stub-control-host",
                    "PATH": f"{stub_dir}:{environment['PATH']}",
                }
            )

            result = subprocess.run(
                ["/bin/bash", str(HARNESS_DIR / "activate_candidate_cluster.sh")],
                check=False,
                capture_output=True,
                env=environment,
                text=True,
            )

            self.assertEqual("", result.stderr)
            self.assertEqual(0, result.returncode)
            self.assertEqual(candidate_root, result.stdout.strip())

    def test_candidate_restart_waits_for_recovery_guard_acknowledgement(self) -> None:
        source = (HARNESS_DIR / "restart_candidate_cluster.sh").read_text()

        self.assertIn('readonly ready="${guard}.ready"', source)
        self.assertIn('touch "${ready}"', source)
        self.assertIn("wait_for_recovery_leader_guard_ready", source)
        self.assertIn('rm -f ${RECOVERY_LEADER_GUARD}.ready', source)

    def test_candidate_restart_starts_all_cse_concurrently_during_recovery(self) -> None:
        source = (HARNESS_DIR / "restart_candidate_cluster.sh").read_text()
        start_all = source.index("start_all_cse")
        start_all_body = source[start_all : source.index("\n}", start_all)]

        self.assertIn('for host in "${CSE_HOSTS[@]}"', start_all_body)
        self.assertIn('start_cse "${host}" &', start_all_body)
        self.assertIn('pids+=("$!")', start_all_body)

        orchestrator = source.index("start_and_wait_for_all_cse_with_recovery_guard")
        start_guard = source.index(
            'pin_recovery_leaders_during_recovery &', orchestrator
        )
        start_cse = source.index("start_all_cse", start_guard)
        guard_ready = source.index(
            "wait_for_recovery_leader_guard_ready", start_cse
        )
        wait_all = source.index("wait_for_all_cse", guard_ready)

        self.assertLess(start_guard, start_cse)
        self.assertLess(start_cse, guard_ready)
        self.assertLess(guard_ready, wait_all)

    def test_candidate_restart_pins_every_recovery_region_leader(self) -> None:
        source = (HARNESS_DIR / "restart_candidate_cluster.sh").read_text()

        self.assertIn('readonly RECOVERY_LEADER_BINDINGS_CSV="${RECOVERY_LEADER_BINDINGS_CSV:-20:5,24:4,28:1}"', source)
        self.assertIn("IFS=',' read -r -a recovery_leader_bindings", source)
        self.assertIn("capture_store_start_timestamps", source)
        self.assertIn('store_id=${binding##*:}', source)
        self.assertIn('old_start=$(jq -r --arg store_id "${store_id}"', source)
        self.assertIn('for binding in "${RECOVERY_LEADER_BINDINGS[@]}"', source)
        self.assertIn("expected_counts=$(jq -c", source)
        self.assertNotIn("[[ \"${counts}\" == '{\"1\":9,\"4\":11,\"5\":15}' ]]", source)

    def test_candidate_bulk_insert_uses_fresh_runtime_and_existing_gates(self) -> None:
        source = (HARNESS_DIR / "run_candidate_bulk_insert_scenario.sh").read_text()

        self.assertIn('readonly BULK_ROOT="${BULK_ROOT:-', source)
        self.assertIn("cse.bootstrap.toml", source)
        self.assertIn("/pd/api/v2/keyspaces/id", source)
        self.assertIn("--requested-table-group-id 600000001", source)
        self.assertIn("--partitions 32", source)
        self.assertIn("--replicas 3", source)
        self.assertIn('LEADER_LAYOUT="${runtime_leader_layout}"', source)
        self.assertIn('RECOVERY_LEADER_BINDINGS_CSV="${runtime_recovery_leader_bindings}"', source)
        self.assertEqual(4, source.count("restart_active_candidate"))
        self.assertIn("run_ddl_command create_database \"\"", source)
        self.assertIn("run_ddl_command prepare_ddl sbtest", source)
        self.assertIn("cse-ctl\" table-group inspect", source)

    def test_candidate_bulk_waits_for_replication_before_active_restart(self) -> None:
        source = (HARNESS_DIR / "run_candidate_bulk_insert_scenario.sh").read_text()
        start_bootstrap = source.rindex("start_all_bootstrap_cse")
        create_group = source.index("create_keyspace_and_table_group", start_bootstrap)
        freeze = source.index("freeze_pd_schedulers", create_group)
        wait_replication = source.index("wait_for_bootstrap_replication", freeze)
        stop_bootstrap = source.index("stop_bootstrap_cse", wait_replication)
        restart_active = source.index("restart_active_candidate", stop_bootstrap)

        self.assertLess(start_bootstrap, create_group)
        self.assertLess(create_group, freeze)
        self.assertLess(freeze, wait_replication)
        self.assertLess(wait_replication, stop_bootstrap)
        self.assertLess(stop_bootstrap, restart_active)
        self.assertIn(".fragments[].region_id", source)

    def test_candidate_bulk_bootstrap_translates_canonical_store_ids_by_address(
        self,
    ) -> None:
        source = (HARNESS_DIR / "run_candidate_bulk_insert_scenario.sh").read_text()
        start = source.index("start_all_bootstrap_cse()")
        body = source[start : source.index("\n}", start)]

        self.assertIn('for host in "${CSE_HOSTS[@]}"', body)
        self.assertIn('start_bootstrap_cse "${host}"', body)
        self.assertIn('start_bootstrap_cse "${host}" &', body)
        self.assertIn("capture_runtime_store_mapping", source)
        self.assertIn('"172.31.35.208:20160":"1"', source)
        self.assertIn('"172.31.40.73:20160":"4"', source)
        self.assertIn('"172.31.37.44:20160":"5"', source)
        self.assertIn(".leader.store_id =", source)
        self.assertIn("leader-layout.runtime.json", source)
        self.assertIn("(.peers | length) != 3", source)
        self.assertIn("(.pending_peers // [] | length) != 0", source)
        self.assertIn("(.down_peers // [] | length) != 0", source)
        self.assertIn(".catalog.tables == 32", source)
        self.assertIn(".keys.rows == 0", source)
        self.assertIn(".keys.secondary_indexes == 0", source)
        self.assertIn('rows_before_warmup:0', source)
        self.assertIn("freeze_pd_schedulers()", source)
        self.assertIn("create_keyspace_and_table_group\nfreeze_pd_schedulers", source)
        self.assertIn("--workload bulk_insert.lua", source)
        self.assertIn('cd "${BULK_ROOT}/harness"', source)
        self.assertIn('"${SYSBENCH_BINARY}" prepare.lua', source)
        self.assertNotIn('"${BULK_ROOT}/harness/prepare.lua"', source)

    def test_candidate_bulk_bootstrap_config_disables_sql_profiles(self) -> None:
        materializer = HARNESS_DIR / "materialize_candidate_bulk_cse_root.sh"
        with tempfile.TemporaryDirectory() as temporary_directory:
            temporary_root = Path(temporary_directory)
            source_root = temporary_root / "source"
            bulk_root = temporary_root / "bulk"
            (source_root / "config").mkdir(parents=True)
            (source_root / "config" / "cse.toml").write_text(
                """\
[embedded-sql]
enabled = true
listen-address = '127.0.0.1:4000'
max-connections = 33
max-prepared-statements = 512

[embedded-sql.sysbench]
enabled = true

[embedded-sql.tpcc]
enabled = false
"""
            )
            environment = os.environ.copy()
            environment.update(
                {"SOURCE_ROOT": str(source_root), "BULK_ROOT": str(bulk_root)}
            )

            subprocess.run(
                ["/bin/bash", str(materializer)], check=True, env=environment
            )
            config = configparser.ConfigParser()
            config.read(bulk_root / "config" / "cse.bootstrap.toml")

            self.assertFalse(config.getboolean("embedded-sql", "enabled"))
            self.assertFalse(config.getboolean("embedded-sql.sysbench", "enabled"))
            self.assertEqual(16, config.getint("embedded-sql", "max-connections"))
            self.assertEqual(
                256, config.getint("embedded-sql", "max-prepared-statements")
            )

    def test_candidate_bulk_routes_cse_ctl_logs_away_from_json(self) -> None:
        source = (HARNESS_DIR / "run_candidate_bulk_insert_scenario.sh").read_text()

        self.assertIn('LOG_FILE="${evidence}/table-group-create.log"', source)
        self.assertIn('2> "${evidence}/table-group-create.stderr"', source)
        self.assertIn('LOG_FILE="${evidence}/inspection-before-warmup.log"', source)
        self.assertIn('2> "${evidence}/inspection-before-warmup.stderr"', source)
        self.assertIn("--expected-database sbtest", source)

    def config(self, routing: bool = True) -> object:
        return sysbench_runner.RunConfig(
            topology="candidate" if routing else "baseline",
            sysbench_binary=Path("/tmp/sysbench"),
            harness_dir=Path("/tmp/harness"),
            evidence_root=Path("/tmp/evidence"),
            mysql_host="127.0.0.1",
            mysql_port=6000,
            mysql_db="sbtest",
            routing=routing,
            pd_config_url="http://127.0.0.1:2379/pd/api/v1/config",
            workloads=sysbench_runner.WORKLOADS,
            threads=sysbench_runner.THREAD_COUNTS,
            profile_endpoints=(),
            snapshot_endpoints=(),
        )

    def test_formal_matrix_is_exactly_ten_workloads_at_16_and_32_threads(self) -> None:
        self.assertEqual(10, len(sysbench_runner.WORKLOADS))
        self.assertEqual(9, len(sysbench_runner.POPULATED_WORKLOADS))
        self.assertNotIn("bulk_insert.lua", sysbench_runner.POPULATED_WORKLOADS)
        self.assertEqual((16, 32), sysbench_runner.THREAD_COUNTS)
        self.assertEqual(300, sysbench_runner.WARMUP_SECONDS)
        self.assertEqual(600, sysbench_runner.MEASUREMENT_SECONDS)
        self.assertEqual(30, sysbench_runner.PROFILE_SECONDS)

    def test_topologies_fix_three_compute_and_three_storage_baseline(self) -> None:
        self.assertEqual(
            {"cse": 0, "pd": 1, "tidb": 3, "tikv": 3, "tiproxy": 1},
            sysbench_runner.TOPOLOGY_COMPONENT_COUNTS["baseline"],
        )
        self.assertEqual(
            {"distribution": "nightly", "launcher": "tiup playground"},
            sysbench_runner.TOPOLOGY_DEPLOYMENT["baseline"],
        )
        self.assertEqual(
            {"cse": 3, "pd": 1, "tidb": 0, "tikv": 0, "tiproxy": 1},
            sysbench_runner.TOPOLOGY_COMPONENT_COUNTS["candidate"],
        )

    def test_candidate_timestamp_lease_state_requires_fixed_zero_refill_budget(
        self,
    ) -> None:
        metric_endpoints = tuple(
            sysbench_runner.NamedEndpoint(
                f"cse{index}-metrics", f"http://127.0.0.{index}:20180/metrics"
            )
            for index in range(1, 4)
        )
        config = dataclasses.replace(self.config(), snapshot_endpoints=metric_endpoints)
        metrics = "\n".join(
            (
                'tikv_local_transaction_lease_events_total{event="allocate",kind="timestamp"} 123',
                'tikv_local_transaction_lease_events_total{event="install",kind="timestamp"} 1',
                'tikv_local_transaction_lease_events_total{event="prefetch",kind="timestamp"} 256',
                'tikv_local_transaction_lease_events_total{event="refill",kind="timestamp"} 0',
                'tikv_local_transaction_path_total{path="lease_exhausted"} 0',
            )
        )
        with tempfile.TemporaryDirectory() as temporary_directory:
            directory = Path(temporary_directory)
            for endpoint in metric_endpoints:
                (directory / f"before-warmup.{endpoint.name}").write_text(metrics)

            evidence = sysbench_runner.require_candidate_timestamp_lease_state(
                config, directory, "before-warmup"
            )

            self.assertEqual(3, len(evidence))
            self.assertEqual(256, evidence["cse1-metrics"]["prefetched_windows"])

    def test_candidate_timestamp_lease_state_rejects_exhaustion(self) -> None:
        metric_endpoints = tuple(
            sysbench_runner.NamedEndpoint(
                f"cse{index}-metrics", f"http://127.0.0.{index}:20180/metrics"
            )
            for index in range(1, 4)
        )
        config = dataclasses.replace(self.config(), snapshot_endpoints=metric_endpoints)
        healthy_metrics = "\n".join(
            (
                'tikv_local_transaction_lease_events_total{event="allocate",kind="timestamp"} 123',
                'tikv_local_transaction_lease_events_total{event="install",kind="timestamp"} 1',
                'tikv_local_transaction_lease_events_total{event="prefetch",kind="timestamp"} 256',
                'tikv_local_transaction_lease_events_total{event="refill",kind="timestamp"} 0',
                'tikv_local_transaction_path_total{path="lease_exhausted"} 0',
            )
        )
        exhausted_metrics = healthy_metrics.replace(
            'path="lease_exhausted"} 0', 'path="lease_exhausted"} 1'
        )
        with tempfile.TemporaryDirectory() as temporary_directory:
            directory = Path(temporary_directory)
            for endpoint in metric_endpoints:
                metrics = (
                    exhausted_metrics
                    if endpoint.name == "cse1-metrics"
                    else healthy_metrics
                )
                (directory / f"after-measurement.{endpoint.name}").write_text(metrics)

            with self.assertRaisesRegex(
                sysbench_runner.RunnerError, "invalid timestamp lease state"
            ):
                sysbench_runner.require_candidate_timestamp_lease_state(
                    config, directory, "after-measurement"
                )

    def test_absent_lazy_prometheus_counter_is_zero_only_when_allowed(self) -> None:
        labels = {"path": "lease_exhausted"}

        self.assertEqual(
            0,
            sysbench_runner.prometheus_counter(
                "", "tikv_local_transaction_path_total", labels, missing_is_zero=True
            ),
        )
        with self.assertRaisesRegex(sysbench_runner.RunnerError, "expected one"):
            sysbench_runner.prometheus_counter(
                "", "tikv_local_transaction_path_total", labels
            )

    def test_candidate_command_fixes_dataset_duration_and_routing(self) -> None:
        argv = sysbench_runner.build_sysbench_argv(
            self.config(), "oltp_read_write.lua", 32, 600
        )

        self.assertEqual("oltp_read_write.lua", argv[1])
        self.assertIn("--threads=32", argv)
        self.assertIn("--tables=32", argv)
        self.assertIn("--table_size=10000000", argv)
        self.assertIn("--time=600", argv)
        self.assertIn("--table_group_routing=on", argv)
        self.assertIn("--db-ps-mode=auto", argv)
        self.assertEqual("run", argv[-1])

    def test_bulk_insert_uses_disjoint_phase_primary_key_ranges(self) -> None:
        warmup = sysbench_runner.build_sysbench_argv(
            self.config(), "bulk_insert.lua", 16, 300
        )
        measurement = sysbench_runner.build_sysbench_argv(
            self.config(), "bulk_insert.lua", 16, 600
        )

        self.assertNotIn("--table_size=10000000", warmup)
        self.assertNotIn("--table_size=10000000", measurement)
        self.assertIn("--tables=32", warmup)
        self.assertIn("--bulk_insert_id_offset=0", warmup)
        self.assertIn("--bulk_insert_id_offset=1000000000", measurement)

    def test_oltp_insert_uses_disjoint_scenario_primary_key_ranges(self) -> None:
        expected_offsets = {
            (16, 300): -2147483648,
            (16, 600): -1610612736,
            (32, 300): -1073741824,
            (32, 600): -536870912,
        }

        for (threads, duration), offset in expected_offsets.items():
            argv = sysbench_runner.build_sysbench_argv(
                self.config(), "oltp_insert.lua", threads, duration
            )
            self.assertIn(f"--oltp_insert_id_offset={offset}", argv)
            self.assertIn("--auto_inc=off", argv)

    def test_baseline_command_uses_identical_workload_with_routing_off(self) -> None:
        candidate = sysbench_runner.build_sysbench_argv(
            self.config(), "oltp_update_non_index.lua", 16, 300
        )
        baseline = sysbench_runner.build_sysbench_argv(
            self.config(routing=False), "oltp_update_non_index.lua", 16, 300
        )

        differences = {
            (left, right)
            for left, right in zip(candidate, baseline)
            if left != right
        }
        self.assertEqual(
            {("--table_group_routing=on", "--table_group_routing=off")},
            differences,
        )

    def test_result_parser_extracts_tps_p99_and_error_count(self) -> None:
        raw = """
SQL statistics:
    queries performed:
        read:                            10
    transactions:                        1234   (205.65 per sec.)
    queries:                             2468   (411.30 per sec.)
    ignored errors:                      0      (0.00 per sec.)
    reconnects:                          0      (0.00 per sec.)

Latency (ms):
         min:                                    0.10
         avg:                                    1.20
         max:                                   11.30
         99th percentile:                        3.40
         sum:                                 1480.80
"""
        result = sysbench_runner.parse_sysbench_result(raw)

        self.assertEqual(1234, result["transactions"]["total"])
        self.assertEqual(205.65, result["transactions"]["per_second"])
        self.assertEqual(3.4, result["latency_ms"]["p99"])
        self.assertEqual(0, result["ignored_errors"]["total"])
        self.assertEqual(0, result["reconnects"]["total"])
        self.assertEqual(0, result["fatal_line_count"])

    def test_named_endpoint_requires_safe_name_and_http_url(self) -> None:
        endpoint = sysbench_runner.parse_named_endpoint(
            "cse-1=http://172.31.37.44:20180"
        )
        self.assertEqual("cse-1", endpoint.name)
        self.assertEqual("http://172.31.37.44:20180", endpoint.url)

        with self.assertRaises(argparse.ArgumentTypeError):
            sysbench_runner.parse_named_endpoint("../bad=http://127.0.0.1")

    def test_formal_run_requires_one_scenario_and_three_profiles(self) -> None:
        arguments = sysbench_runner.build_parser().parse_args(
            [
                "--topology",
                "candidate",
                "--sysbench-binary",
                "/tmp/sysbench",
                "--harness-dir",
                "/tmp/harness",
                "--evidence-root",
                "/tmp/evidence",
                "--mysql-port",
                "6000",
                "--mysql-db",
                "sbtest",
                "--routing",
                "on",
                "--pd-config-url",
                "http://127.0.0.1:2379/pd/api/v1/config",
                "--workload",
                "oltp_read_only.lua",
                "--threads",
                "16",
                "--profile-endpoint",
                "cse-1=http://127.0.0.1:20180",
                "--profile-endpoint",
                "cse-2=http://127.0.0.1:20181",
                "--profile-endpoint",
                "cse-3=http://127.0.0.1:20182",
            ]
        )
        config = sysbench_runner.config_from_arguments(arguments)

        self.assertEqual(("oltp_read_only.lua",), config.workloads)
        self.assertEqual((16,), config.threads)
        self.assertEqual(3, len(config.profile_endpoints))

        arguments.workload = None
        arguments.threads = None
        with self.assertRaisesRegex(
            sysbench_runner.RunnerError, "exactly one workload/thread scenario"
        ):
            sysbench_runner.config_from_arguments(arguments)

    def test_bulk_insert_must_run_alone_on_isolated_empty_tables(self) -> None:
        arguments = sysbench_runner.build_parser().parse_args(
            [
                "--topology",
                "candidate",
                "--sysbench-binary",
                "/tmp/sysbench",
                "--harness-dir",
                "/tmp/harness",
                "--evidence-root",
                "/tmp/evidence",
                "--mysql-port",
                "6000",
                "--mysql-db",
                "sbtest",
                "--routing",
                "on",
                "--pd-config-url",
                "http://127.0.0.1:2379/pd/api/v1/config",
                "--workload",
                "bulk_insert.lua",
                "--workload",
                "oltp_read_only.lua",
                "--profile-endpoint",
                "cse-1=http://127.0.0.1:20180",
                "--profile-endpoint",
                "cse-2=http://127.0.0.1:20181",
                "--profile-endpoint",
                "cse-3=http://127.0.0.1:20182",
            ]
        )

        with self.assertRaisesRegex(
            sysbench_runner.RunnerError, "must run alone"
        ):
            sysbench_runner.config_from_arguments(arguments)

    def test_bulk_insert_requires_one_thread_count_per_empty_database(self) -> None:
        arguments = sysbench_runner.build_parser().parse_args(
            [
                "--topology",
                "candidate",
                "--sysbench-binary",
                "/tmp/sysbench",
                "--harness-dir",
                "/tmp/harness",
                "--evidence-root",
                "/tmp/evidence",
                "--mysql-port",
                "6000",
                "--mysql-db",
                "sbtest_bulk",
                "--routing",
                "on",
                "--pd-config-url",
                "http://127.0.0.1:2379/pd/api/v1/config",
                "--workload",
                "bulk_insert.lua",
                "--profile-endpoint",
                "cse-1=http://127.0.0.1:20180",
                "--profile-endpoint",
                "cse-2=http://127.0.0.1:20181",
                "--profile-endpoint",
                "cse-3=http://127.0.0.1:20182",
            ]
        )

        with self.assertRaisesRegex(
            sysbench_runner.RunnerError, "exactly one thread count"
        ):
            sysbench_runner.config_from_arguments(arguments)

        arguments.threads = [16]
        config = sysbench_runner.config_from_arguments(arguments)
        self.assertEqual((16,), config.threads)

    def test_formal_run_requires_all_pd_schedulers_frozen(self) -> None:
        frozen = {
            "schedule": {
                name: 0 for name in sysbench_runner.FROZEN_PD_SCHEDULER_LIMITS
            }
        }
        self.assertEqual(
            {name: 0 for name in sysbench_runner.FROZEN_PD_SCHEDULER_LIMITS},
            sysbench_runner.pd_scheduler_limits(frozen),
        )

        frozen["schedule"]["hot-region-schedule-limit"] = 4
        with self.assertRaisesRegex(
            sysbench_runner.RunnerError, "hot-region-schedule-limit.*4"
        ):
            sysbench_runner.require_pd_scheduler_freeze(frozen, "before-warmup")

    def test_candidate_leader_counts_match_accepted_layout(self) -> None:
        snapshot = {
            "stores": [
                {
                    "store": {"id": store_id, "state_name": "Up"},
                    "status": {"leader_count": leader_count},
                }
                for store_id, leader_count in ((5, 15), (1, 9), (4, 11))
            ]
        }

        self.assertEqual(
            sysbench_runner.CANDIDATE_LEADER_COUNTS,
            sysbench_runner.pd_store_leader_counts(snapshot),
        )

    def test_candidate_run_accepts_runtime_leader_layout(self) -> None:
        canonical_leaders = dict(sysbench_runner.CANDIDATE_FRAGMENT_LEADERS)
        canonical_leaders.update({2: 4, 6: 4, 8: 5})
        store_ids = {1: 4, 4: 5, 5: 1}
        runtime_leaders = {
            region_id: store_ids[store_id]
            for region_id, store_id in canonical_leaders.items()
        }
        leader_counts: dict[int, int] = {}
        for store_id in runtime_leaders.values():
            leader_counts[store_id] = leader_counts.get(store_id, 0) + 1

        with tempfile.TemporaryDirectory() as temporary_directory:
            directory = Path(temporary_directory)
            layout_path = directory / "runtime-layout.json"
            layout_path.write_text(
                json.dumps(
                    {
                        "regions": [
                            {"id": region_id, "leader": {"store_id": store_id}}
                            for region_id, store_id in runtime_leaders.items()
                        ]
                    }
                )
            )
            stores = {
                "stores": [
                    {
                        "store": {"id": store_id, "state_name": "Up"},
                        "status": {"leader_count": leader_count},
                    }
                    for store_id, leader_count in leader_counts.items()
                ]
            }
            regions = {
                "regions": [
                    {"id": region_id, "leader": {"store_id": store_id}}
                    for region_id, store_id in runtime_leaders.items()
                ]
            }
            (directory / "before-warmup.pd-stores").write_text(json.dumps(stores))
            (directory / "before-warmup.pd-regions").write_text(json.dumps(regions))
            config = dataclasses.replace(
                self.config(), candidate_leader_layout=layout_path
            )

            self.assertEqual(
                leader_counts,
                sysbench_runner.require_candidate_leader_layout(
                    config, directory, "before-warmup"
                ),
            )

    def test_candidate_leader_counts_reject_non_up_store(self) -> None:
        snapshot = {
            "stores": [
                {
                    "store": {"id": 5, "state_name": "Disconnected"},
                    "status": {"leader_count": 15},
                }
            ]
        }

        with self.assertRaisesRegex(sysbench_runner.RunnerError, "is not Up"):
            sysbench_runner.pd_store_leader_counts(snapshot)

    def test_candidate_run_rejects_skewed_leader_layout(self) -> None:
        snapshot = {
            "stores": [
                {
                    "store": {"id": store_id, "state_name": "Up"},
                    "status": {"leader_count": leader_count},
                }
                for store_id, leader_count in ((1, 24), (4, 10), (5, 1))
            ]
        }
        with tempfile.TemporaryDirectory() as temporary_directory:
            directory = Path(temporary_directory)
            (directory / "before-warmup.pd-stores").write_text(json.dumps(snapshot))

            with self.assertRaisesRegex(
                sysbench_runner.RunnerError, "candidate leader counts differ"
            ):
                sysbench_runner.require_candidate_leader_layout(
                    self.config(), directory, "before-warmup"
                )

    def test_candidate_run_rejects_wrong_fragment_leader(self) -> None:
        stores = {
            "stores": [
                {
                    "store": {"id": store_id, "state_name": "Up"},
                    "status": {"leader_count": leader_count},
                }
                for store_id, leader_count in ((1, 9), (4, 11), (5, 15))
            ]
        }
        fragment_leaders = dict(sysbench_runner.CANDIDATE_FRAGMENT_LEADERS)
        fragment_leaders[20] = 1
        regions = {
            "regions": [
                {"id": region_id, "leader": {"store_id": store_id}}
                for region_id, store_id in fragment_leaders.items()
            ]
        }
        with tempfile.TemporaryDirectory() as temporary_directory:
            directory = Path(temporary_directory)
            (directory / "before-warmup.pd-stores").write_text(json.dumps(stores))
            (directory / "before-warmup.pd-regions").write_text(json.dumps(regions))

            with self.assertRaisesRegex(
                sysbench_runner.RunnerError, "candidate fragment leaders differ"
            ):
                sysbench_runner.require_candidate_leader_layout(
                    self.config(), directory, "before-warmup"
                )


if __name__ == "__main__":
    unittest.main()
