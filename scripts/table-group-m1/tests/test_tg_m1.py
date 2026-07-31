#!/usr/bin/env python3
# Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

from __future__ import annotations

import contextlib
import copy
import dataclasses
import importlib.util
import io
import json
import os
from pathlib import Path
import re
import sys
import tempfile
import unittest
from unittest import mock


SCRIPT_DIR = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("tg_m1", SCRIPT_DIR / "tg_m1.py")
assert SPEC is not None and SPEC.loader is not None
tg_m1 = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = tg_m1
SPEC.loader.exec_module(tg_m1)


class ConfigTest(unittest.TestCase):
    def setUp(self) -> None:
        self.config = json.loads((SCRIPT_DIR / "config/baseline.json").read_text())

    def test_baseline_config_is_valid_and_fixed_at_16_threads(self) -> None:
        self.assertEqual([], tg_m1.validate_config(self.config))
        self.assertEqual(16, self.config["run"]["threads"])

    def test_config_rejects_17_threads(self) -> None:
        self.config["run"]["threads"] = 17
        issues = tg_m1.validate_config(self.config)
        self.assertTrue(any("between 1 and 16" in issue for issue in issues))

    def test_config_rejects_durability_disabled(self) -> None:
        self.config["topology"]["durability"]["raft_sync_log"] = False
        issues = tg_m1.validate_config(self.config)
        self.assertTrue(any("durability" in issue for issue in issues))

    def test_config_rejects_unbounded_tikv_cache(self) -> None:
        self.config["topology"]["tikv_block_cache_bytes"] = 0
        issues = tg_m1.validate_config(self.config)
        self.assertTrue(any("tikv_block_cache_bytes" in issue for issue in issues))

    def test_cli_rejects_17_threads_before_execution(self) -> None:
        parser = tg_m1.build_parser()
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            parser.parse_args(["run", "--threads", "17"])

    def test_cli_accepts_only_declared_supplemental_threads(self) -> None:
        parser = tg_m1.build_parser()
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            parser.parse_args(["prepare", "--threads", "12"])

    def test_tpcc_run_uses_explicit_duration_without_unsupported_warmup_flag(self) -> None:
        arguments = tg_m1.workload_arguments(self.config, "run", 16, 600)
        self.assertEqual("bench:v1.12.0", arguments[1])
        self.assertNotIn("--warm-up", arguments)
        self.assertEqual("600s", arguments[arguments.index("--time") + 1])
        self.assertEqual("16", arguments[arguments.index("--threads") + 1])

    def test_runtime_preflight_uses_six_gibibytes_as_headroom_unit(self) -> None:
        self.assertEqual(6 * tg_m1.GIB, 6 * 1024**3)

    def test_config_rejects_implicit_benchmark_component(self) -> None:
        self.config["tools"]["benchmark"]["component"] = "bench"
        issues = tg_m1.validate_config(self.config)
        self.assertTrue(any("tools.benchmark.component" in issue for issue in issues))

    def test_config_rejects_implicit_playground_component(self) -> None:
        self.config["topology"]["playground_component"] = "playground"
        issues = tg_m1.validate_config(self.config)
        self.assertTrue(any("topology.playground_component" in issue for issue in issues))

    def test_gate_f1_config_is_fixed_at_16_clients_and_formal_duration(self) -> None:
        gate = json.loads((SCRIPT_DIR / "config/gate-f1.json").read_text())
        self.assertEqual([], tg_m1.validate_gate_f1_config(gate))
        self.assertEqual(16, gate["gate_f1"]["formal"]["clients"])
        self.assertEqual(600, gate["gate_f1"]["formal"]["warm_up_seconds"])
        self.assertEqual(1800, gate["gate_f1"]["formal"]["measurement_seconds"])

    def test_gate_f1_kvproto_patch_matches_workspace_dependency(self) -> None:
        cargo_toml = (SCRIPT_DIR.parents[1] / "Cargo.toml").read_text()
        dependency = re.search(
            r'^kvproto = \{ git = "([^"]+)"',
            cargo_toml,
            flags=re.MULTILINE,
        )
        self.assertIsNotNone(dependency)
        self.assertEqual(dependency.group(1), tg_m1.KVPROTO_GIT_SOURCE)

    def test_gate_f1_config_rejects_17_clients(self) -> None:
        gate = json.loads((SCRIPT_DIR / "config/gate-f1.json").read_text())
        gate["gate_f1"]["formal"]["clients"] = 17
        issues = tg_m1.validate_gate_f1_config(gate)
        self.assertTrue(any("formal.clients" in issue for issue in issues))

        gate = json.loads((SCRIPT_DIR / "config/gate-f1.json").read_text())
        gate["gate_f1"]["smoke"]["clients"] = 17
        issues = tg_m1.validate_gate_f1_config(gate)
        self.assertTrue(any("smoke.clients" in issue for issue in issues))

    def test_gate_u6_config_fixes_direct_topology_deadlines_and_resources(self) -> None:
        gate = json.loads((SCRIPT_DIR / "config/gate-u6.json").read_text())
        self.assertEqual([], tg_m1.validate_gate_u6_config(gate))
        self.assertEqual({"threads": 16, "warehouses": 100}, gate["gate_u6"]["profile"])
        self.assertEqual(900, gate["gate_u6"]["prepare_deadline_seconds"])
        self.assertEqual(120, gate["gate_u6"]["check_deadline_seconds"])
        self.assertEqual(
            768 * 1024**2,
            gate["gate_u6"]["sql_retained_memory_budget_bytes"],
        )
        self.assertEqual(
            12 * tg_m1.GIB,
            gate["gate_u6"]["process_rss_increment_limit_bytes"],
        )
        self.assertEqual(
            {
                "block_cache_bytes": 6 * tg_m1.GIB,
                "memory_usage_limit_bytes": 10 * tg_m1.GIB,
            },
            gate["gate_u6"]["cse_resource_limits"],
        )
        self.assertEqual(0, gate["gate_u6"]["topology"]["tidb_count"])
        self.assertEqual(0, gate["gate_u6"]["topology"]["tiproxy_count"])
        self.assertEqual(1200, gate["gate_u6"]["runtime"]["cpu_quota_percent"])
        self.assertEqual(4096, gate["gate_u6"]["runtime"]["scan_page_keys"])
        self.assertEqual(
            {"maximum": 45_000_000, "minimum": 15_000_000},
            gate["gate_u6"]["expected"]["rows_by_table"]["order_line"],
        )

    def test_gate_u6_config_rejects_non_16_stress(self) -> None:
        gate = json.loads((SCRIPT_DIR / "config/gate-u6.json").read_text())
        gate["gate_u6"]["stress"]["threads"] = 17
        issues = tg_m1.validate_gate_u6_config(gate)
        self.assertTrue(any("gate_u6.stress" in issue for issue in issues))

    def test_gate_u7_config_fixes_formal_profile_and_five_p99_ceilings(self) -> None:
        gate = json.loads((SCRIPT_DIR / "config/gate-u7.json").read_text())
        self.assertEqual([], tg_m1.validate_gate_u7_config(gate))
        self.assertEqual({"threads": 16, "warehouses": 100}, gate["gate_u7"]["profile"])
        self.assertEqual(
            {"gate_eligible": True, "measured_seconds": 300, "warmup_seconds": 60},
            gate["gate_u7"]["profiles"]["formal"],
        )
        self.assertEqual(
            set(tg_m1.TPCC_TRANSACTION_NAMES),
            set(gate["gate_u7"]["benchmark"]["baseline_p99_ms"]),
        )
        self.assertEqual(
            100,
            gate["gate_u7"]["benchmark"]["minimum_successes_per_transaction"],
        )
        self.assertEqual(74_847.3, gate["gate_u7"]["benchmark"]["minimum_tpmc"])
        self.assertEqual(
            {"TG_M1_PROTOTYPE_LOCAL_LOCK_OWNERSHIP": "1"},
            gate["gate_u7"]["cse_environment"],
        )
        self.assertEqual(
            {"timestamp_lease_count": 262_142, "timestamp_lease_windows": 64},
            gate["gate_u7"]["timestamp_lease"],
        )
        rendered = tg_m1.render_gate_u6_cse_config(
            tg_m1.gate_u7_gate_u6_compat_config(gate),
            Path("/tmp/gate-u7"),
            embedded_sql=True,
            region_id=91,
        ).decode()
        self.assertIn("hibernate-regions = false", rendered)
        self.assertIn("timestamp-lease-windows = 64", rendered)
        self.assertIn("timestamp-lease-count = 262142", rendered)

    def test_gate_u7_config_rejects_duration_threads_p99_and_throughput_drift(self) -> None:
        gate = json.loads((SCRIPT_DIR / "config/gate-u7.json").read_text())
        gate["gate_u7"]["profiles"]["formal"]["measured_seconds"] = 299
        gate["gate_u7"]["profile"]["threads"] = 15
        gate["gate_u7"]["benchmark"]["baseline_p99_ms"]["payment"] = 29.0
        gate["gate_u7"]["benchmark"]["minimum_tpmc"] = 74_847.2
        gate["gate_u7"]["cse_environment"] = {}
        gate["gate_u7"]["timestamp_lease"]["timestamp_lease_windows"] = 63
        issues = tg_m1.validate_gate_u7_config(gate)
        self.assertTrue(any("gate_u7.profiles" in issue for issue in issues))
        self.assertTrue(any("gate_u7.profile" in issue for issue in issues))
        self.assertTrue(any("gate_u7.benchmark" in issue for issue in issues))
        self.assertTrue(any("gate_u7.cse_environment" in issue for issue in issues))
        self.assertTrue(any("gate_u7.timestamp_lease" in issue for issue in issues))

    def test_gate_u7_service_passes_explicit_cse_environment(self) -> None:
        gate = json.loads((SCRIPT_DIR / "config/gate-u7.json").read_text())
        config = tg_m1.gate_u7_gate_u6_compat_config(gate)
        result = tg_m1.CommandResult(
            argv=[],
            started_at="start",
            ended_at="end",
            elapsed_seconds=0.1,
            exit_code=0,
            stdout="",
            stderr="",
        )
        with mock.patch.object(tg_m1, "run_command", return_value=result) as run, mock.patch.object(
            tg_m1, "systemd_show_value", side_effect=("active", "123")
        ):
            pid = tg_m1.start_gate_u6_service(
                config,
                "gate-u7-test.service",
                Path("/tmp/gate-u7-test"),
                ["tikv-server"],
                environment=gate["gate_u7"]["cse_environment"],
            )

        self.assertEqual(123, pid)
        self.assertIn(
            "--setenv=TG_M1_PROTOTYPE_LOCAL_LOCK_OWNERSHIP=1",
            run.call_args.args[0],
        )

    def test_gate_u7_cli_routes_formal_profile_to_isolated_handler(self) -> None:
        arguments = tg_m1.build_parser().parse_args(
            ["gate-u7-run", "--run", "gate-u7-parser", "--profile", "formal"]
        )
        self.assertIs(tg_m1.command_gate_u7_run, arguments.handler)
        self.assertEqual("formal", arguments.profile)

    def test_gate_u7_public_run_gives_remote_cleanup_a_bounded_window(self) -> None:
        gate = json.loads((SCRIPT_DIR / "config/gate-u7.json").read_text())
        arguments = tg_m1.build_parser().parse_args(
            ["gate-u7-run", "--run", "gate-u7-timeout", "--profile", "formal"]
        )
        result = tg_m1.CommandResult(
            argv=[],
            started_at="start",
            ended_at="end",
            elapsed_seconds=1.0,
            exit_code=0,
            stdout="",
            stderr="",
        )

        with mock.patch.object(tg_m1, "verify_remote_host"), mock.patch.object(
            tg_m1, "remote_write_json"
        ), mock.patch.object(tg_m1, "remote_command", return_value=result) as remote_command:
            tg_m1.command_gate_u7_run(arguments, gate)

        remote_argv = remote_command.call_args.args[1]
        self.assertEqual(
            [
                "timeout",
                "--signal=TERM",
                f"--kill-after={tg_m1.GATE_U7_REMOTE_RUN_KILL_AFTER_SECONDS}s",
                f"{tg_m1.GATE_U7_REMOTE_RUN_TIMEOUT_SECONDS}s",
            ],
            remote_argv[:4],
        )
        self.assertEqual(
            tg_m1.GATE_U7_LOCAL_RUN_TIMEOUT_SECONDS,
            remote_command.call_args.kwargs["timeout"],
        )
        self.assertLess(
            tg_m1.GATE_U7_REMOTE_RUN_TIMEOUT_SECONDS
            + tg_m1.GATE_U7_REMOTE_RUN_KILL_AFTER_SECONDS,
            tg_m1.GATE_U7_LOCAL_RUN_TIMEOUT_SECONDS,
        )

    def test_gate_u7_public_run_materializes_the_requested_remote_config(self) -> None:
        gate = json.loads((SCRIPT_DIR / "config/gate-u7.json").read_text())
        arguments = tg_m1.build_parser().parse_args(
            ["gate-u7-run", "--run", "gate-u7-config", "--profile", "formal"]
        )
        result = tg_m1.CommandResult(
            argv=[],
            started_at="start",
            ended_at="end",
            elapsed_seconds=1.0,
            exit_code=0,
            stdout="",
            stderr="",
        )
        expected = (
            Path(gate["paths"]["remote_root"])
            / "control"
            / "gate-u7-configs"
            / f"{tg_m1.sha256_json(gate)}.json"
        )

        with mock.patch.object(tg_m1, "verify_remote_host"), mock.patch.object(
            tg_m1, "remote_write_json"
        ) as remote_write_json, mock.patch.object(
            tg_m1, "remote_command", return_value=result
        ) as remote_command:
            tg_m1.command_gate_u7_run(arguments, gate)

        remote_write_json.assert_called_once_with(gate, expected, gate)
        remote_argv = remote_command.call_args.args[1]
        self.assertEqual(str(expected), remote_argv[remote_argv.index("--config") + 1])

    def test_gate_u7_config_rejects_mechanics_gate_eligibility(self) -> None:
        gate = json.loads((SCRIPT_DIR / "config/gate-u7.json").read_text())
        gate["gate_u7"]["profiles"]["mechanics"]["gate_eligible"] = True
        issues = tg_m1.validate_gate_u7_config(gate)
        self.assertTrue(any("gate_u7.profiles" in issue for issue in issues))

    def test_gate_u7_config_rejects_runtime_and_evidence_overlap(self) -> None:
        gate = json.loads((SCRIPT_DIR / "config/gate-u7.json").read_text())
        gate["gate_u7"]["runtime"]["root"] = gate["gate_u7"]["evidence_root"]
        issues = tg_m1.validate_gate_u7_config(gate)
        self.assertTrue(any("gate_u7.runtime" in issue for issue in issues))

    def test_gate_u7_config_rejects_topology_and_resource_drift(self) -> None:
        gate = json.loads((SCRIPT_DIR / "config/gate-u7.json").read_text())
        gate["gate_u7"]["topology"]["tidb_count"] = 1
        gate["gate_u7"]["cse_resource_limits"]["block_cache_bytes"] += 1
        issues = tg_m1.validate_gate_u7_config(gate)
        self.assertTrue(any("gate_u7.topology" in issue for issue in issues))
        self.assertTrue(any("gate_u7.cse_resource_limits" in issue for issue in issues))


class PersistenceTest(unittest.TestCase):
    def test_canonical_json_has_stable_hash(self) -> None:
        left = {"b": [2, 1], "a": {"x": True}}
        right = {"a": {"x": True}, "b": [2, 1]}
        self.assertEqual(tg_m1.canonical_json_bytes(left), tg_m1.canonical_json_bytes(right))
        self.assertEqual(tg_m1.sha256_json(left), tg_m1.sha256_json(right))

    def test_atomic_write_replaces_complete_document(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "state.json"
            tg_m1.atomic_write_json(path, {"value": 1})
            tg_m1.atomic_write_json(path, {"value": 2})
            self.assertEqual({"value": 2}, json.loads(path.read_text()))
        self.assertEqual([], list(path.parent.glob(f".{path.name}.*")))

    def test_secret_like_values_are_redacted(self) -> None:
        value = {
            "access_key": "sensitive",
            "nested": {"password": "sensitive", "safe": "visible"},
        }
        redacted = tg_m1.redact_value(value)
        self.assertEqual("<redacted>", redacted["access_key"])
        self.assertEqual("<redacted>", redacted["nested"]["password"])
        self.assertEqual("visible", redacted["nested"]["safe"])

    def test_command_redacts_password_argument(self) -> None:
        self.assertEqual(
            ["tool", "--password", "<redacted>", "--token=<redacted>"],
            tg_m1.redact_command(["tool", "--password", "secret", "--token=secret"]),
        )

    def test_remote_path_must_stay_below_experiment_root(self) -> None:
        root = "/mnt/nvme/table-group-m1"
        self.assertEqual(
            "/mnt/nvme/table-group-m1/src/cse",
            str(tg_m1.safe_remote_path(root, "src/cse")),
        )
        with self.assertRaises(tg_m1.HarnessError):
            tg_m1.safe_remote_path(root, "../unrelated")

    def test_bundle_relative_path_rejects_parent_escape(self) -> None:
        with self.assertRaises(tg_m1.HarnessError):
            tg_m1.safe_relative_path("../secret")


class GateU7ProcessOwnershipTest(unittest.TestCase):
    def test_remote_run_preflight_records_cse_environment(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            config = json.loads((SCRIPT_DIR / "config/gate-u7.json").read_text())
            config["paths"]["remote_root"] = str(root)
            config["gate_u7"]["runtime"]["root"] = str(root / "runtime")
            config["gate_u7"]["evidence_root"] = str(root / "evidence")
            run_id = "gate-u7-preflight-environment"
            arguments = mock.Mock(run=run_id, profile="formal")

            with mock.patch.object(tg_m1, "process_inventory", return_value=[]), mock.patch.object(
                tg_m1, "reserved_port_owners", return_value=[]
            ), mock.patch.object(tg_m1, "gate_u7_source_manifest", return_value={}), mock.patch.object(
                tg_m1, "gate_u6_tool_pins", return_value={}
            ), mock.patch.object(
                tg_m1, "render_gate_u6_pd_config", return_value=b""
            ), mock.patch.object(
                tg_m1, "render_gate_u6_cse_config", return_value=b""
            ), mock.patch.object(
                tg_m1, "materialize_gate_u6_config", return_value={}
            ), mock.patch.object(
                tg_m1,
                "run_command",
                side_effect=tg_m1.HarnessError("stop after preflight"),
            ):
                with self.assertRaisesRegex(tg_m1.HarnessError, "stop after preflight"):
                    tg_m1._command_gate_u7_remote_run(arguments, config)

            preflight = json.loads(
                (Path(config["gate_u7"]["evidence_root"]) / run_id / "preflight.json").read_text()
            )
            self.assertEqual(
                config["gate_u7"]["cse_environment"], preflight["cse_environment"]
            )

    def test_remote_run_routes_sighup_through_cleanup_and_restores_handlers(self) -> None:
        self.assert_termination_routes_through_cleanup(tg_m1.signal.SIGHUP)

    def test_remote_run_routes_sigterm_through_cleanup_and_restores_handlers(self) -> None:
        self.assert_termination_routes_through_cleanup(tg_m1.signal.SIGTERM)

    def assert_termination_routes_through_cleanup(self, termination_signal: int) -> None:
        termination_signals = (tg_m1.signal.SIGHUP, tg_m1.signal.SIGTERM)
        previous_handlers = {
            signal_number: tg_m1.signal.getsignal(signal_number)
            for signal_number in termination_signals
        }

        def interrupt_remote_run(*_args: object) -> None:
            handler = tg_m1.signal.getsignal(termination_signal)
            self.assertTrue(callable(handler))
            try:
                handler(termination_signal, None)
            finally:
                for signal_number in termination_signals:
                    self.assertIs(
                        tg_m1.signal.SIG_IGN,
                        tg_m1.signal.getsignal(signal_number),
                    )

        signal_name = tg_m1.signal.Signals(termination_signal).name
        with mock.patch.object(
            tg_m1, "_command_gate_u7_remote_run", side_effect=interrupt_remote_run
        ), self.assertRaisesRegex(tg_m1.GateU7TerminationError, signal_name):
            tg_m1.command_gate_u7_remote_run(mock.Mock(), {})

        for signal_number, previous_handler in previous_handlers.items():
            self.assertIs(previous_handler, tg_m1.signal.getsignal(signal_number))


class ResultParsingTest(unittest.TestCase):
    def test_tpcc_parser_extracts_tpmc_and_p99(self) -> None:
        output = """
        tpmC: 12345.67
        new-order p99: 12.5
        payment p99: 8.0
        errors: 0
        """
        parsed = tg_m1.parse_tpcc_output(output)
        self.assertEqual(12345.67, parsed["tpmc"])
        self.assertEqual(12.5, parsed["p99"]["new-order"])
        self.assertEqual([], parsed["error_lines"])

    def test_tpcc_parser_retains_error_lines(self) -> None:
        parsed = tg_m1.parse_tpcc_output("fatal: transaction failed\n")
        self.assertEqual(["fatal: transaction failed"], parsed["error_lines"])

    def test_tpcc_parser_extracts_summary_p99_and_error_counts(self) -> None:
        output = """
        [Summary] NEW_ORDER - Takes(s): 1800.0, Count: 100, 99th(ms): 37.7
        [Summary] PAYMENT - Takes(s): 1800.0, Count: 100, 99th(ms): 28.3
        [Summary] ORDER_STATUS - Takes(s): 1800.0, Count: 100, 99th(ms): 29.4
        [Summary] DELIVERY - Takes(s): 1800.0, Count: 100, 99th(ms): 96.5
        [Summary] STOCK_LEVEL - Takes(s): 1800.0, Count: 100, 99th(ms): 48.2
        [Summary] NEW_ORDER_ERR - Takes(s): 1800.0, Count: 1, 99th(ms): 1000.0
        """
        parsed = tg_m1.parse_tpcc_output(output)
        self.assertEqual(37.7, parsed["p99"]["new-order"])
        self.assertEqual(100, parsed["counts"]["new-order"])
        self.assertEqual(5, len(parsed["p99"]))
        self.assertEqual({"new-order": 1}, parsed["error_counts"])
        self.assertEqual(1, len(parsed["error_lines"]))

    def test_gate_u7_commands_fix_every_workload_at_literal_16_threads(self) -> None:
        config = json.loads((SCRIPT_DIR / "config/gate-u7.json").read_text())
        for operation, duration in (
            ("prepare", None),
            ("check", None),
            ("run", 60),
            ("run", 300),
        ):
            arguments = tg_m1.gate_u7_workload_arguments(config, operation, duration)
            self.assertEqual(1, arguments.count("--threads"))
            self.assertEqual("16", arguments[arguments.index("--threads") + 1])
            self.assertEqual("100", arguments[arguments.index("--warehouses") + 1])
        self.assertEqual(
            "60s",
            tg_m1.gate_u7_workload_arguments(config, "run", 60)[
                tg_m1.gate_u7_workload_arguments(config, "run", 60).index("--time") + 1
            ],
        )

    def test_gate_u7_check_commands_use_phase_specific_check_all(self) -> None:
        config = json.loads((SCRIPT_DIR / "config/gate-u7.json").read_text())
        precheck = tg_m1.gate_u7_workload_arguments(
            config, "check", check_all=True
        )
        postcheck = tg_m1.gate_u7_workload_arguments(config, "check")

        self.assertEqual(1, precheck.count("--check-all"))
        self.assertNotIn("--check-all", postcheck)
        for arguments in (precheck, postcheck):
            threads = arguments.index("--threads")
            self.assertEqual(["--threads", "16"], arguments[threads : threads + 2])

    def test_gate_u7_post_transaction_check_parser_excludes_condition_11(self) -> None:
        output = "\n".join(
            [
                f"begin to check warehouse {warehouse} at condition 3.3.2.{plan}"
                for plan in tg_m1.TPCC_DEFAULT_CHECK_PLANS
                for warehouse in range(1, 101)
            ]
            + ["Finished"]
        )

        parsed = tg_m1.parse_tpcc_check_output(
            output, expected_plans=tg_m1.TPCC_DEFAULT_CHECK_PLANS
        )

        self.assertTrue(parsed["valid"])
        self.assertEqual(1_100, parsed["checked_pairs"])
        self.assertEqual(list(tg_m1.TPCC_DEFAULT_CHECK_PLANS), parsed["executed_plans"])
        self.assertEqual([], parsed["warehouses_by_plan"]["11"])

    def test_gate_u6_commands_fix_threads_warehouses_and_check_all(self) -> None:
        config = json.loads((SCRIPT_DIR / "config/gate-u6.json").read_text())
        prepare = tg_m1.gate_u6_workload_arguments(config, "prepare")
        check = tg_m1.gate_u6_workload_arguments(config, "check")
        self.assertEqual(
            config["gate_u6"]["runtime"]["go_tpc_binary"],
            prepare[prepare.index("--binpath") + 1],
        )
        self.assertEqual(["--warehouses", "100"], prepare[-4:-2])
        self.assertEqual(["--threads", "16"], prepare[-2:])
        self.assertNotIn("--check-all", prepare)
        self.assertEqual(["--threads", "16", "--check-all"], check[-3:])

    def test_gate_u6_check_parser_requires_every_warehouse_and_plan(self) -> None:
        output = "\n".join(
            [
                f"begin to check warehouse {warehouse} at condition 3.3.2.{plan}"
                for plan in range(1, 13)
                for warehouse in range(1, 101)
            ]
            + ["Finished"]
        )
        parsed = tg_m1.parse_tpcc_check_output(output)
        self.assertTrue(parsed["valid"])
        self.assertEqual(1_200, parsed["checked_pairs"])
        self.assertEqual(list(range(1, 13)), parsed["executed_plans"])
        self.assertEqual(list(range(1, 101)), parsed["warehouses_by_plan"]["11"])

    def test_gate_u6_check_parser_rejects_duplicate_missing_and_unfinished_output(self) -> None:
        output = "\n".join(
            f"begin to check warehouse {warehouse} at condition 3.3.2.{plan}"
            for plan in range(1, 13)
            for warehouse in range(1, 101)
            if (warehouse, plan) != (100, 11)
        )
        output += "\nbegin to check warehouse 1 at condition 3.3.2.1\n"
        parsed = tg_m1.parse_tpcc_check_output(output)
        self.assertFalse(parsed["valid"])
        self.assertEqual([[1, 1]], parsed["duplicate_pairs"])
        self.assertFalse(parsed["finished"])
        self.assertNotIn(11, parsed["executed_plans"])

    def test_prometheus_parser_and_counter_delta_preserve_exact_labels(self) -> None:
        before = tg_m1.parse_prometheus_metrics(
            'metric_total{outcome="success",phase="insert"} 41\nplain_gauge 2\n'
        )
        after = tg_m1.parse_prometheus_metrics(
            'metric_total{phase="insert",outcome="success"} 43\nplain_gauge 3\n'
        )
        self.assertEqual(
            2,
            tg_m1.prometheus_counter_delta(
                before, after, "metric_total", phase="insert", outcome="success"
            ),
        )
        self.assertEqual(3.0, tg_m1.prometheus_value(after, "plain_gauge"))

    def test_prometheus_parser_rejects_malformed_and_duplicate_samples(self) -> None:
        with self.assertRaises(tg_m1.HarnessError):
            tg_m1.parse_prometheus_metrics("not a sample\n")
        with self.assertRaises(tg_m1.HarnessError):
            tg_m1.parse_prometheus_metrics("metric 1\nmetric 2\n")


class GateU6TopologyPrimitiveTest(unittest.TestCase):
    def setUp(self) -> None:
        self.config = json.loads((SCRIPT_DIR / "config/gate-u6.json").read_text())

    def test_api_v2_transaction_bounds_are_memcomparable_and_adjacent(self) -> None:
        start, end = tg_m1.api_v2_txn_keyspace_bounds_hex(1001)
        self.assertEqual("780003E900000000FB", start)
        self.assertEqual("780003EA00000000FB", end)

    def test_keyspace_create_payload_persists_transactional_region_bounds(self) -> None:
        self.assertEqual(
            {
                "config": {"region_bound_type": "txn"},
                "id": 1001,
                "name": "table-group-m1-u6",
            },
            tg_m1.gate_u6_keyspace_create_payload(self.config),
        )

    def test_workload_uses_waitable_piped_service_not_scope(self) -> None:
        workload = tg_m1.gate_u6_workload_arguments(self.config, "prepare")
        unit, wrapper = tg_m1.gate_u6_workload_service_arguments(
            self.config, "gate-u6-prepare", workload
        )
        self.assertEqual("gate-u6-prepare.service", unit)
        self.assertIn("--wait", wrapper)
        self.assertIn("--pipe", wrapper)
        self.assertNotIn("--scope", wrapper)
        self.assertEqual(workload, wrapper[-len(workload) :])

    def test_rendered_cse_config_is_disabled_before_region_binding(self) -> None:
        rendered = tg_m1.render_gate_u6_cse_config(
            self.config, Path("/tmp/gate-u6"), embedded_sql=False
        ).decode()
        self.assertIn("api-version = 2", rendered)
        self.assertIn("[raftstore.table-group]", rendered)
        self.assertIn("[storage.local-transaction]", rendered)
        self.assertIn("region-id = 0", rendered)
        self.assertIn("max-connections = 16", rendered)
        self.assertIn("runtime-worker-threads = 2", rendered)
        self.assertIn("timestamp-lease-windows = 32", rendered)
        self.assertIn("timestamp-lease-count = 262142", rendered)
        self.assertIn("max-prepared-statements = 128", rendered)
        self.assertIn("max-parameters = 64", rendered)
        self.assertIn('max-parameter-bytes = "1MB"', rendered)
        self.assertNotIn("max-connections = 33", rendered)
        self.assertNotIn("max-parameters = 135", rendered)
        self.assertEqual(2, rendered.splitlines().count("enabled = false"))

    def test_rendered_cse_config_enables_exact_region_and_tpcc_limits(self) -> None:
        rendered = tg_m1.render_gate_u6_cse_config(
            self.config, Path("/tmp/gate-u6"), embedded_sql=True, region_id=91
        ).decode()
        self.assertIn("region-id = 91", rendered)
        self.assertIn("max-connections = 33", rendered)
        self.assertIn("runtime-worker-threads = 8", rendered)
        self.assertIn("timestamp-lease-windows = 32", rendered)
        self.assertIn("timestamp-lease-count = 262142", rendered)
        self.assertIn("max-prepared-statements = 128", rendered)
        self.assertIn("max-parameters = 135", rendered)
        self.assertIn('max-parameter-bytes = "1MB"', rendered)
        self.assertIn("max-mutations = 4096", rendered)
        self.assertIn('memory-usage-limit = "10GB"', rendered)
        self.assertIn("[storage.block-cache]", rendered)
        self.assertIn('capacity = "6GB"', rendered)
        self.assertIn("strict-capacity-limit = true", rendered)
        self.assertIn('aggregate-check-workspace-bytes = "132MB"', rendered)
        self.assertIn("retained-memory-budget = \"768MB\"", rendered)
        self.assertEqual(4, rendered.splitlines().count("enabled = true"))

    def test_cse_ctl_create_redacts_token_and_inspect_is_bounded(self) -> None:
        token = "ab" * 32
        create = tg_m1.gate_u6_cse_ctl_arguments(
            self.config, "create", region_id=91, operation_token_hex=token
        )
        self.assertNotIn(token, tg_m1.redact_command(create))
        inspect = tg_m1.gate_u6_cse_ctl_arguments(
            self.config, "inspect", table_group_id=92
        )
        self.assertEqual(["--scan-page-keys", "4096"], inspect[-2:])

    def test_materialize_config_arguments_use_release_cse_ctl_and_exact_paths(self) -> None:
        arguments = tg_m1.gate_u6_materialize_config_arguments(
            self.config, Path("/tmp/input.toml"), Path("/tmp/output.toml")
        )
        self.assertEqual(self.config["gate_u6"]["runtime"]["cse_ctl_binary"], arguments[0])
        self.assertEqual(
            [
                "materialize-config",
                "--config",
                "/tmp/input.toml",
                "--output",
                "/tmp/output.toml",
            ],
            arguments[1:],
        )

    def test_gate_u6_smoke_parser_routes_to_isolated_handler(self) -> None:
        arguments = tg_m1.build_parser().parse_args(
            ["gate-u6-smoke", "--run", "gate-u6-smoke-parser"]
        )
        self.assertIs(tg_m1.command_gate_u6_smoke, arguments.handler)
        self.assertEqual("gate-u6-smoke-parser", arguments.run)

    def test_empty_catalog_inspection_requires_controlled_failure(self) -> None:
        result = tg_m1.CommandResult(
            argv=["cse-ctl", "table-group", "inspect"],
            started_at="start",
            ended_at="end",
            elapsed_seconds=0.1,
            exit_code=1,
            stdout="",
            stderr="catalog root is missing\n",
        )
        self.assertEqual(
            {"error": "catalog root is missing", "exit_code": 1, "timed_out": False},
            tg_m1.gate_u6_empty_catalog_inspection_evidence(result),
        )
        with self.assertRaises(tg_m1.HarnessError):
            tg_m1.gate_u6_empty_catalog_inspection_evidence(
                dataclasses.replace(result, exit_code=101, stderr="panicked at transaction.rs")
            )

    def test_monitored_json_command_samples_the_complete_phase(self) -> None:
        process_sample = {"status": {"VmRSS": 1024}}
        with tempfile.TemporaryDirectory() as directory, mock.patch.object(
            tg_m1, "process_sample", return_value=process_sample
        ) as mocked_sample:
            document, samples, peak_rss = tg_m1.run_gate_u6_monitored_json_command(
                Path(directory),
                "inspection-test",
                [
                    sys.executable,
                    "-c",
                    "import time; time.sleep(1.1); print('{}')",
                ],
                timeout=5,
                cse_pid=os.getpid(),
            )
        self.assertEqual({}, document)
        self.assertGreaterEqual(len(samples), 1)
        self.assertEqual({"inspection-test"}, {sample["phase"] for sample in samples})
        self.assertEqual(1024, peak_rss)
        mocked_sample.assert_called_with({"command": "tikv-server", "pid": os.getpid()})


class CgroupMemoryEventsTest(unittest.TestCase):
    def test_event_delta_uses_cumulative_counter_difference(self) -> None:
        before = {"control_group": "/test", "events": {"oom": 5, "oom_kill": 2}}
        after = {"control_group": "/test", "events": {"oom": 5, "oom_kill": 2}}
        self.assertEqual({"oom": 0, "oom_kill": 0}, tg_m1.cgroup_memory_event_delta(before, after))

    def test_event_delta_rejects_cgroup_change(self) -> None:
        with self.assertRaises(tg_m1.HarnessError):
            tg_m1.cgroup_memory_event_delta(
                {"control_group": "/before", "events": {}},
                {"control_group": "/after", "events": {}},
            )


class BundleValidationTest(unittest.TestCase):
    REQUIRED_TEXT_FILES = {
        "benchmark.stderr": "",
        "benchmark.stdout": "tpmC: 1000\nerrors: 0\n",
        "postcheck.stderr": "",
        "postcheck.stdout": "check passed\n",
        "precheck.stderr": "",
        "precheck.stdout": "check passed\n",
        "telemetry.jsonl": '{"timestamp":"2026-07-21T00:00:00+00:00"}\n',
        "warmup.stderr": "",
        "warmup.stdout": "warm-up complete\n",
    }

    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.bundle = Path(self.temporary.name)
        self.topology = {
            "durability": {"raft_sync_log": True, "wal_enabled": True},
            "launch_command": ["tiup", "playground:v1.16.5", "nightly"],
            "replicas": 1,
            "schema_version": "1.0",
        }
        manifest = {
            "benchmark_elapsed_seconds": 2400.0,
            "benchmark_exit_code": 0,
            "cgroup_memory_events_delta": {"oom": 0, "oom_group_kill": 0, "oom_kill": 0},
            "measurement_seconds": 1800,
            "parsed_result": {
                "error_lines": [],
                "p99": {
                    "delivery": 10,
                    "new-order": 10,
                    "order-status": 10,
                    "payment": 10,
                    "stock-level": 10
                },
                "tpmc": 1000.0
            },
            "postcheck_exit_code": 0,
            "precheck_exit_code": 0,
            "run_id": "baseline-test",
            "schema_version": "1.0",
            "side": "baseline",
            "threads": 16,
            "topology_manifest_sha256": tg_m1.sha256_json(self.topology),
            "warm_up_seconds": 600,
            "warmup_exit_code": 0,
            "warehouses": 100,
        }
        self.write_json("run-manifest.json", manifest)
        self.write_json("topology.json", self.topology)
        self.write_json(
            "experiment.json",
            {
                "experiment_id": "test",
                "identity": {
                    "tools": {
                        "benchmark": {
                            "component": "bench:v1.12.0",
                            "go_tpc_archive_sha256": "481f53dfc25bd97c4983f2ec7277fc907803739e3804cced22991c01d546fe6a",
                            "go_tpc_binary_sha256": "864cf82c57ffdfb74a8d75644dcf3b4943ca264e16f684618f340bb0e9ce719d",
                            "go_tpc_source_sha": "688d62f3be7ea6b68c2bb5fbbeb925bde681fb05",
                        }
                    }
                },
                "schema_version": "1.0",
            },
        )
        background = {"reserved_port_owners": [{"owner": "databend", "port": 3307}]}
        self.write_json("background-profile.json", background)
        self.write_json(
            "preflight.json",
            {
                "reserved_port_owners": background["reserved_port_owners"],
                "valid": False,
                "violations": [{"code": "port_conflict"}],
            },
        )
        self.write_json(
            "telemetry.summary.json",
            {"average_cpu_percent": 0.5, "bytes_per_second": 1000, "schema_version": "1.0"},
        )
        memory_events = {
            "captured_at": "2026-07-21T00:00:00+00:00",
            "control_group": "/test",
            "events": {"oom": 5, "oom_group_kill": 0, "oom_kill": 2},
            "schema_version": "1.0",
        }
        self.write_json("cgroup-memory-events-before.json", memory_events)
        self.write_json("cgroup-memory-events-after.json", memory_events)
        components = [
            {"args": "pd-server", "command": "pd-server", "pid": 101, "ppid": 1},
            {"args": "tikv-server", "command": "tikv-server", "pid": 102, "ppid": 1},
            {"args": "tidb-server", "command": "tidb-server", "pid": 103, "ppid": 1},
        ]
        self.write_json("processes-before.json", components)
        self.write_json("processes-after.json", components)
        for name, value in self.REQUIRED_TEXT_FILES.items():
            (self.bundle / name).write_text(value)
        for operation in ("benchmark", "precheck", "postcheck", "warmup"):
            elapsed_seconds = {"benchmark": 1800, "warmup": 600}.get(operation, 1)
            argv = ["tiup", "bench:v1.12.0", "tpcc", "run"] if operation in {
                "benchmark",
                "warmup",
            } else ["tiup", "bench:v1.12.0", "tpcc", "check"]
            self.write_json(
                f"{operation}.command.json",
                {
                    "elapsed_seconds": elapsed_seconds,
                    "exit_code": 0,
                    "argv": argv,
                    "stderr_sha256": tg_m1.sha256_file(self.bundle / f"{operation}.stderr"),
                    "stdout_sha256": tg_m1.sha256_file(self.bundle / f"{operation}.stdout"),
                    "timed_out": False,
                },
            )
        self.reseal()

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def write_json(self, name: str, value: object) -> None:
        tg_m1.atomic_write_json(self.bundle / name, value)

    def reseal(self) -> None:
        (self.bundle / "bundle-index.json").unlink(missing_ok=True)
        tg_m1.atomic_write_json(self.bundle / "bundle-index.json", tg_m1.build_bundle_index(self.bundle))

    def issue_codes(self) -> set[str]:
        return {issue["code"] for issue in tg_m1.bundle_validation_issues(self.bundle)}

    def test_complete_bundle_is_valid(self) -> None:
        self.assertEqual([], tg_m1.bundle_validation_issues(self.bundle))

    def test_missing_artifact_is_rejected(self) -> None:
        (self.bundle / "telemetry.jsonl").unlink()
        self.assertIn("missing_artifact", self.issue_codes())

    def test_checksum_mismatch_is_rejected(self) -> None:
        (self.bundle / "benchmark.stdout").write_text("tampered\n")
        self.assertIn("artifact_checksum_mismatch", self.issue_codes())

    def test_unknown_schema_is_rejected(self) -> None:
        manifest = json.loads((self.bundle / "run-manifest.json").read_text())
        manifest["schema_version"] = "2.0"
        self.write_json("run-manifest.json", manifest)
        self.reseal()
        self.assertIn("unknown_schema", self.issue_codes())

    def test_failed_check_is_rejected(self) -> None:
        manifest = json.loads((self.bundle / "run-manifest.json").read_text())
        manifest["postcheck_exit_code"] = 1
        self.write_json("run-manifest.json", manifest)
        self.reseal()
        self.assertIn("invalid_postcheck_exit_code", self.issue_codes())

    def test_17_thread_run_is_rejected(self) -> None:
        manifest = json.loads((self.bundle / "run-manifest.json").read_text())
        manifest["threads"] = 17
        self.write_json("run-manifest.json", manifest)
        self.reseal()
        self.assertIn("invalid_threads", self.issue_codes())

    def test_short_run_is_rejected(self) -> None:
        manifest = json.loads((self.bundle / "run-manifest.json").read_text())
        manifest["benchmark_elapsed_seconds"] = 60
        self.write_json("run-manifest.json", manifest)
        self.reseal()
        self.assertIn("benchmark_too_short", self.issue_codes())

    def test_workload_error_is_rejected(self) -> None:
        manifest = json.loads((self.bundle / "run-manifest.json").read_text())
        manifest["parsed_result"]["error_lines"] = ["fatal: failed"]
        self.write_json("run-manifest.json", manifest)
        self.reseal()
        self.assertIn("workload_errors", self.issue_codes())

    def test_short_warmup_command_is_rejected(self) -> None:
        metadata = json.loads((self.bundle / "warmup.command.json").read_text())
        metadata["elapsed_seconds"] = 300
        self.write_json("warmup.command.json", metadata)
        self.reseal()
        self.assertIn("warmup_too_short", self.issue_codes())

    def test_short_measurement_command_is_rejected(self) -> None:
        metadata = json.loads((self.bundle / "benchmark.command.json").read_text())
        metadata["elapsed_seconds"] = 900
        self.write_json("benchmark.command.json", metadata)
        self.reseal()
        self.assertIn("benchmark_too_short", self.issue_codes())

    def test_cgroup_oom_delta_is_rejected(self) -> None:
        manifest = json.loads((self.bundle / "run-manifest.json").read_text())
        manifest["cgroup_memory_events_delta"]["oom_kill"] = 1
        self.write_json("run-manifest.json", manifest)
        self.reseal()
        self.assertIn("cgroup_oom_delta", self.issue_codes())

    def test_cgroup_event_manifest_mismatch_is_rejected(self) -> None:
        after = json.loads((self.bundle / "cgroup-memory-events-after.json").read_text())
        after["events"]["max"] = 1
        self.write_json("cgroup-memory-events-after.json", after)
        self.reseal()
        self.assertIn("cgroup_memory_event_delta_mismatch", self.issue_codes())

    def test_implicit_benchmark_command_is_rejected(self) -> None:
        metadata = json.loads((self.bundle / "benchmark.command.json").read_text())
        metadata["argv"] = ["tiup", "bench", "tpcc", "run"]
        self.write_json("benchmark.command.json", metadata)
        self.reseal()
        self.assertIn("benchmark_benchmark_component_mismatch", self.issue_codes())

    def test_benchmark_tool_pin_drift_is_rejected(self) -> None:
        experiment = json.loads((self.bundle / "experiment.json").read_text())
        experiment["identity"]["tools"]["benchmark"]["go_tpc_binary_sha256"] = "0" * 64
        self.write_json("experiment.json", experiment)
        self.reseal()
        self.assertIn("benchmark_tool_mismatch", self.issue_codes())

    def test_durability_drift_is_rejected(self) -> None:
        topology = copy.deepcopy(self.topology)
        topology["durability"]["raft_sync_log"] = False
        self.write_json("topology.json", topology)
        manifest = json.loads((self.bundle / "run-manifest.json").read_text())
        manifest["topology_manifest_sha256"] = tg_m1.sha256_json(topology)
        self.write_json("run-manifest.json", manifest)
        self.reseal()
        self.assertIn("durability_mismatch", self.issue_codes())

    def test_component_restart_is_rejected(self) -> None:
        processes = json.loads((self.bundle / "processes-after.json").read_text())
        processes[0]["pid"] = 999
        self.write_json("processes-after.json", processes)
        self.reseal()
        self.assertIn("component_process_drift", self.issue_codes())

    def test_preflight_violation_is_rejected(self) -> None:
        self.write_json(
            "preflight.json",
            {"valid": False, "violations": [{"code": "competing_build_process"}]},
        )
        self.reseal()
        self.assertIn("preflight_violation", self.issue_codes())

    def test_background_allowlist_drift_is_rejected(self) -> None:
        preflight = json.loads((self.bundle / "preflight.json").read_text())
        preflight["reserved_port_owners"] = [{"owner": "restarted", "port": 3307}]
        self.write_json("preflight.json", preflight)
        self.reseal()
        self.assertIn("background_allowlist_drift", self.issue_codes())

    def test_collector_overhead_is_rejected(self) -> None:
        self.write_json(
            "telemetry.summary.json",
            {"average_cpu_percent": 2.1, "bytes_per_second": 1000, "schema_version": "1.0"},
        )
        self.reseal()
        self.assertIn("collector_cpu_overhead", self.issue_codes())


class GateF1BundleValidationTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.bundle = Path(self.temporary.name)
        self.config = json.loads((SCRIPT_DIR / "config/gate-f1.json").read_text())
        self.result = {
            "applied_commits": 1000,
            "capacity": {
                "dimensions": {
                    "data_bytes": 1,
                    "raft_log_bytes": 2,
                    "recovery_seconds": 3,
                    "requests_per_second": 4,
                    "snapshot_bytes": 5,
                    "write_bytes_per_second": 6,
                },
                "final_age_millis": 100,
                "max_age_millis": 2000,
                "max_observed_age_millis": 900,
                "missing_observations": 0,
                "stale_observations": 0,
                "state": "fresh",
            },
            "clients": 16,
            "evidence": {
                "errors": 0,
                "lease_refills": 0,
                "measurement_generation": 1,
                "measurement_valid": True,
                "non_raft_internal_rpcs": 0,
                "one_pc_commits": 1000,
                "participant_total": 1000,
                "retained_samples": 8192,
                "transactions_begun": 1000,
                "transactions_committed": 1000,
                "transactions_rolled_back": 0,
                "two_pc_commits": 0,
            },
            "gate_eligible": True,
            "lease_budget": {"object_ids": 1048576, "timestamp_values": 8388544},
            "load_cap_per_minute": 84000.0,
            "measurement": {
                "applied_commits": 1000,
                "elapsed_seconds": 1800.0,
                "errors": 0,
                "requested_seconds": 1800,
                "transactions": 1000,
            },
            "profile": "formal",
            "raw_commit_latency_ns": [10000000, 11000000],
            "schema_version": "1.0",
            "stage_p99_ms": {stage: 10.0 for stage in tg_m1.GATE_F1_STAGES},
            "throughput_per_minute": 80000.0,
            "warehouses": 100,
            "warm_up": {
                "applied_commits": 100,
                "elapsed_seconds": 600.0,
                "errors": 0,
                "requested_seconds": 600,
                "transactions": 100,
            },
        }
        files = [{"path": "Cargo.toml", "sha256": "a" * 64, "size_bytes": 100}]
        self.source = {
            "config_sha256": tg_m1.sha256_json(self.config),
            "file_count": 1,
            "files": files,
            "git_head": "b" * 40,
            "git_status_sha256": "c" * 64,
            "schema_version": "1.0",
            "source_tree_sha256": tg_m1.sha256_json(files),
        }
        self.manifest = {
            "clients": 16,
            "command_elapsed_seconds": 2400.0,
            "command_exit_code": 0,
            "command_timed_out": False,
            "config_sha256": tg_m1.sha256_json(self.config),
            "gate_eligible": True,
            "measurement_seconds": 1800,
            "profile": "formal",
            "result_sha256": tg_m1.sha256_json(self.result),
            "run_id": "gate-f1-formal-test",
            "schema_version": "1.0",
            "source_manifest_sha256": tg_m1.sha256_json(self.source),
            "warm_up_seconds": 600,
            "warehouses": 100,
        }
        self.write_json("gate-config.json", self.config)
        self.write_json("gate-result.json", self.result)
        self.write_json("run-manifest.json", self.manifest)
        self.write_json("source-manifest.json", self.source)
        (self.bundle / "gate.stdout").write_text("Gate F1 complete\n")
        (self.bundle / "gate.stderr").write_text("")
        self.write_json(
            "gate.command.json",
            {
                "argv": [
                    "cargo",
                    "test",
                    self.config["gate_f1"]["test_filter"],
                    "--test-threads=1",
                ],
                "elapsed_seconds": 2400.0,
                "exit_code": 0,
                "stderr_sha256": tg_m1.sha256_file(self.bundle / "gate.stderr"),
                "stdout_sha256": tg_m1.sha256_file(self.bundle / "gate.stdout"),
                "timed_out": False,
            },
        )
        telemetry = {
            "processes": [
                {
                    "command": "cloud_engine",
                    "io": {"read_bytes": 1, "write_bytes": 2},
                    "pid": 100,
                    "status": {"VmRSS": 1024},
                }
            ],
            "system": {"memory_available_bytes": 1024, "network": {"eth0": {}}},
            "timestamp": "2026-07-22T00:00:00+00:00",
        }
        (self.bundle / "telemetry.jsonl").write_bytes(tg_m1.canonical_json_bytes(telemetry))
        self.write_json(
            "telemetry.summary.json",
            {
                "average_cpu_percent": 0.5,
                "bytes_per_second": 1000,
                "elapsed_seconds": 2400,
                "schema_version": "1.0",
            },
        )
        self.write_json("processes-before.json", [])
        self.write_json("processes-after.json", [])
        self.reseal()

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def write_json(self, name: str, value: object) -> None:
        tg_m1.atomic_write_json(self.bundle / name, value)

    def write_result(self) -> None:
        self.manifest["result_sha256"] = tg_m1.sha256_json(self.result)
        self.write_json("gate-result.json", self.result)
        self.write_json("run-manifest.json", self.manifest)

    def reseal(self) -> None:
        (self.bundle / "bundle-index.json").unlink(missing_ok=True)
        self.write_json("bundle-index.json", tg_m1.build_bundle_index(self.bundle))

    def issue_codes(self) -> set[str]:
        return {
            issue["code"]
            for issue in tg_m1.gate_f1_bundle_validation_issues(self.bundle, self.config)
        }

    def test_complete_formal_bundle_is_valid(self) -> None:
        self.assertEqual([], tg_m1.gate_f1_bundle_validation_issues(self.bundle, self.config))

    def test_smoke_bundle_validates_mechanics_but_is_not_gate_eligible(self) -> None:
        self.manifest.update(
            {
                "command_elapsed_seconds": 20.0,
                "gate_eligible": False,
                "measurement_seconds": 15,
                "profile": "smoke",
                "warm_up_seconds": 5,
            }
        )
        self.result.update({"gate_eligible": False, "profile": "smoke"})
        self.result["warm_up"].update({"elapsed_seconds": 5.0, "requested_seconds": 5})
        self.result["measurement"].update({"elapsed_seconds": 15.0, "requested_seconds": 15})
        command = json.loads((self.bundle / "gate.command.json").read_text())
        command["elapsed_seconds"] = 20.0
        self.write_json("gate.command.json", command)
        self.write_result()
        self.reseal()
        self.assertEqual([], tg_m1.gate_f1_bundle_validation_issues(self.bundle, self.config))

    def test_17_clients_are_rejected(self) -> None:
        self.manifest["clients"] = 17
        self.write_json("run-manifest.json", self.manifest)
        self.reseal()
        self.assertIn("invalid_clients", self.issue_codes())

    def test_short_measurement_is_rejected(self) -> None:
        self.result["measurement"]["elapsed_seconds"] = 60.0
        self.write_result()
        self.reseal()
        self.assertIn("measurement_too_short", self.issue_codes())

    def test_stale_capacity_is_rejected(self) -> None:
        self.result["capacity"]["state"] = "stale"
        self.write_result()
        self.reseal()
        self.assertIn("capacity_not_fresh", self.issue_codes())

    def test_missing_capacity_dimension_is_rejected(self) -> None:
        del self.result["capacity"]["dimensions"]["raft_log_bytes"]
        self.write_result()
        self.reseal()
        self.assertIn("capacity_dimensions_missing", self.issue_codes())

    def test_lease_refill_is_rejected(self) -> None:
        self.result["evidence"]["lease_refills"] = 1
        self.write_result()
        self.reseal()
        self.assertIn("lease_refill", self.issue_codes())

    def test_participant_drift_is_rejected(self) -> None:
        self.result["evidence"]["participant_total"] = 999
        self.write_result()
        self.reseal()
        self.assertIn("participant_count_mismatch", self.issue_codes())

    def test_one_pc_drift_is_rejected(self) -> None:
        self.result["evidence"]["one_pc_commits"] = 999
        self.write_result()
        self.reseal()
        self.assertIn("one_pc_count_mismatch", self.issue_codes())

    def test_successful_two_pc_is_rejected(self) -> None:
        self.result["evidence"]["two_pc_commits"] = 1
        self.write_result()
        self.reseal()
        self.assertIn("successful_two_pc", self.issue_codes())

    def test_non_raft_internal_rpc_is_rejected(self) -> None:
        self.result["evidence"]["non_raft_internal_rpcs"] = 1
        self.write_result()
        self.reseal()
        self.assertIn("non_raft_internal_rpc", self.issue_codes())

    def test_missing_stage_p99_is_rejected(self) -> None:
        del self.result["stage_p99_ms"]["persist"]
        self.write_result()
        self.reseal()
        self.assertIn("missing_stage_p99", self.issue_codes())

    def test_commit_p99_above_gate_is_rejected(self) -> None:
        self.result["stage_p99_ms"]["total_commit"] = 37.8
        self.write_result()
        self.reseal()
        self.assertIn("commit_p99_above_gate", self.issue_codes())

    def test_throughput_below_gate_is_rejected(self) -> None:
        self.result["throughput_per_minute"] = 74847.3
        self.write_result()
        self.reseal()
        self.assertIn("throughput_below_gate", self.issue_codes())

    def test_incomplete_resource_telemetry_is_rejected(self) -> None:
        (self.bundle / "telemetry.jsonl").write_text('{"processes":[],"system":{}}\n')
        self.reseal()
        self.assertIn("incomplete_resource_telemetry", self.issue_codes())

    def test_raw_output_hash_drift_is_rejected(self) -> None:
        (self.bundle / "gate.stdout").write_text("tampered\n")
        self.reseal()
        self.assertIn("gate_stdout_sha256_mismatch", self.issue_codes())

    def test_source_manifest_hash_drift_is_rejected(self) -> None:
        self.manifest["source_manifest_sha256"] = "0" * 64
        self.write_json("run-manifest.json", self.manifest)
        self.reseal()
        self.assertIn("source_manifest_mismatch", self.issue_codes())

    def test_config_hash_drift_is_rejected(self) -> None:
        self.manifest["config_sha256"] = "0" * 64
        self.write_json("run-manifest.json", self.manifest)
        self.reseal()
        self.assertIn("config_hash_mismatch", self.issue_codes())


class GateU6BundleValidationTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.bundle = Path(self.temporary.name)
        self.config = json.loads((SCRIPT_DIR / "config/gate-u6.json").read_text())
        expected = self.config["gate_u6"]["expected"]
        self.actual_order_line_rows = 30_000_000
        self.actual_row_keys = 50_001_100

        files = [{"path": "Cargo.toml", "sha256": "a" * 64, "size_bytes": 100}]
        self.source = {
            "config_sha256": tg_m1.sha256_json(self.config),
            "file_count": len(files),
            "files": files,
            "repositories": [
                {
                    "git_head": self.config["gate_u6"]["source_pins"][name],
                    "git_status_sha256": (character * 64),
                    "name": name,
                }
                for name, character in (("cse", "b"), ("kvproto", "c"), ("pd", "d"))
            ],
            "schema_version": "1.0",
            "source_tree_sha256": tg_m1.sha256_json(files),
        }
        self.tools = {
            "benchmark_component": "bench:v1.12.0",
            "cse_binary_sha256": "1" * 64,
            "cse_ctl_binary_sha256": "2" * 64,
            "go_tpc_binary_sha256": self.config["tools"]["benchmark"]["go_tpc"][
                "binary_sha256"
            ],
            "go_tpc_source_sha": self.config["tools"]["benchmark"]["go_tpc"]["source_sha"],
            "go_tpc_version": "1.0.12",
            "pd_binary_sha256": "3" * 64,
            "rust_toolchain": "nightly-2026-01-30",
            "schema_version": "1.0",
            "tiup_version": "1.16.5",
        }
        self.manifest = {
            "config_sha256": tg_m1.sha256_json(self.config),
            "run_id": "gate-u6-formal-test",
            "schema_version": "1.0",
            "source_manifest_sha256": tg_m1.sha256_json(self.source),
            "status": "complete",
            "threads": 16,
            "tool_pins_sha256": tg_m1.sha256_json(self.tools),
            "topology": self.config["gate_u6"]["topology"],
            "warehouses": 100,
        }
        self.write_json("gate-config.json", self.config)
        self.write_json("source-manifest.json", self.source)
        self.write_json("tool-pins.json", self.tools)
        self.write_json("run-manifest.json", self.manifest)

        self.write_command("prepare", "prepare", 800.0)
        self.write_command("check", "check", 100.0)
        self.write_command("restart-check", "check", 90.0)
        self.write_json(
            "check-results.json",
            {
                "after_restart": self.check_result(),
                "automatic": self.check_result(),
                "schema_version": "1.0",
                "standalone": self.check_result(),
            },
        )
        before = self.inspection(status_version=20)
        after = self.inspection(status_version=21)
        self.write_json("inspection-before-restart.json", before)
        self.write_json("inspection-after-restart.json", after)
        runtime = self.config["gate_u6"]["runtime"]
        runtime_dir = Path(runtime["root"]) / self.manifest["run_id"]
        materialized_configs = {}
        for name, embedded_sql, input_name, output_name in (
            ("bootstrap", False, "cse-bootstrap.toml", "cse-bootstrap.materialized.toml"),
            ("active", True, "cse.toml", "cse.materialized.toml"),
        ):
            input_path = runtime_dir / input_name
            output_path = runtime_dir / output_name
            materialized_configs[name] = {
                "command": {
                    "argv": tg_m1.gate_u6_materialize_config_arguments(
                        self.config, input_path, output_path
                    ),
                    "elapsed_seconds": 0.1,
                    "ended_at": "2026-07-26T00:00:00+00:00",
                    "exit_code": 0,
                    "started_at": "2026-07-26T00:00:00+00:00",
                    "timed_out": False,
                },
                "input_sha256": tg_m1.sha256_bytes(
                    tg_m1.render_gate_u6_cse_config(
                        self.config,
                        runtime_dir,
                        embedded_sql=embedded_sql,
                        region_id=before["region"]["region_id"] if embedded_sql else 0,
                    )
                ),
                "output_sha256": "4" * 64,
                "output_size_bytes": 1024,
                "stderr_sha256": "5" * 64,
                "stdout_sha256": "6" * 64,
            }
        self.write_json(
            "preflight.json",
            {
                "candidate_ports": [12379, 12380, 22160, 22180, 24000],
                "competing_build_processes": [],
                "materialized_configs": materialized_configs,
                "schema_version": "1.0",
                "valid": True,
            },
        )

        common_epoch = {
            "check_executions": [100] * 12,
            "internal_execution_rpcs": 0,
            "pd_refills": {"object_id": 0, "table_group": 0, "timestamp": 0},
            "residue": {
                "callbacks": 0,
                "ddl_active": 0,
                "ddl_waiting": 0,
                "sessions": 0,
                "transactions": 0,
            },
            "two_pc_commits": 0,
            "u3_ready_regions": 1,
            "valid": True,
        }
        prepare = copy.deepcopy(common_epoch)
        prepare.update(
            {
                "catalog_one_pc_commits": 19,
                "ddl_commits": 10,
                "insert_mutations": self.actual_row_keys + expected["secondary_index_keys"],
                "insert_rows": self.actual_row_keys,
                "insert_statements": 100_000,
                "one_participant_commits": 100_019,
                "one_pc_commits": 100_019,
            }
        )
        self.counters = {
            "after_restart_check": copy.deepcopy(common_epoch),
            "prepare": prepare,
            "schema_version": "1.0",
            "standalone_check": copy.deepcopy(common_epoch),
        }
        self.write_json("counter-evidence.json", self.counters)

        self.resources = {
            "capacity": {"admitted": True, "state": "fresh"},
            "cgroup": {
                "events_after": {"oom": 4, "oom_group_kill": 0, "oom_kill": 1},
                "events_before": {"oom": 4, "oom_group_kill": 0, "oom_kill": 1},
                "events_delta": {"oom": 0, "oom_group_kill": 0, "oom_kill": 0},
                "memory_max_bytes": 48 * tg_m1.GIB,
            },
            "rss": {
                "idle_bytes": 2 * tg_m1.GIB,
                "increment_bytes": 512 * 1024**2,
                "stress_peak_bytes": 2 * tg_m1.GIB + 512 * 1024**2,
            },
            "schema_version": "1.0",
            "sql_retained_memory": {
                "budget_bytes": self.config["gate_u6"][
                    "sql_retained_memory_budget_bytes"
                ],
                "evidence": "validated_config_bounds",
            },
            "stress": {"batch_rows": 1024, "completed": True, "threads": 16},
            "telemetry_samples": 5,
        }
        self.write_json("resource-evidence.json", self.resources)
        peak_rss = self.resources["rss"]["stress_peak_bytes"]
        self.telemetry = [
            {
                "cse": {"status": {"VmRSS": peak_rss if index == 0 else peak_rss - 1}},
                "phase": phase,
            }
            for index, phase in enumerate(
                (
                    "prepare",
                    "check",
                    "table-group-inspect-before",
                    "restart-check",
                    "table-group-inspect-after",
                )
            )
        ]
        self.write_telemetry()

        active = [self.process("pd-server"), self.process("tikv-server")]
        self.write_processes("processes-active.json", active)
        self.write_processes("processes-restarted.json", active)
        self.write_processes("processes-workload.json", [*active, self.process("go-tpc")])
        self.write_processes("processes-cleanup.json", [])
        self.restart = {
            "catalog_recovered": True,
            "exit_code": 0,
            "graceful_stop": True,
            "listener_ready": True,
            "new_pid": 201,
            "old_pid": 200,
            "recovery_seconds": 10.0,
            "same_binary_sha256": True,
            "same_data_directory": True,
            "schema_version": "1.0",
        }
        self.cleanup = {
            "collectors_stopped": True,
            "complete": True,
            "errors": [],
            "owned_processes_remaining": 0,
            "ports_released": True,
            "schema_version": "1.0",
        }
        self.write_json("restart-manifest.json", self.restart)
        self.write_json("cleanup-manifest.json", self.cleanup)
        self.reseal()

    def tearDown(self) -> None:
        self.temporary.cleanup()

    @staticmethod
    def check_result() -> dict[str, object]:
        return {
            "checked_pairs": 1_200,
            "duplicate_pairs": [],
            "executed_plans": list(range(1, 13)),
            "failure_lines": [],
            "finished": True,
            "invalid_pairs": [],
            "invalid_rows": 0,
            "valid": True,
            "warehouses_by_plan": {
                str(plan): list(range(1, 101)) for plan in range(1, 13)
            },
        }

    @staticmethod
    def process(command: str, *, owned: bool = True) -> dict[str, object]:
        return {"command": command, "owned": owned, "pid": 100}

    def inspection(self, *, status_version: int) -> dict[str, object]:
        expected = self.config["gate_u6"]["expected"]
        rows_by_table = dict(expected["rows_by_table"])
        rows_by_table["order_line"] = self.actual_order_line_rows
        region_id = 101
        shard_id = 101
        return {
            "catalog": {
                "databases": 1,
                "manifest_valid": True,
                "membership_version": 10,
                "metadata_version": 19,
                "pending_operations": 0,
                "schema_version": 10,
                "secondary_indexes": 4,
                "staged_operations": 0,
                "state": "ready",
                "tables": 9,
            },
            "identity": {"keyspace_id": 1, "table_group_id": 2},
            "keys": {
                "catalog": expected["catalog_records"],
                "decode_rejections": 0,
                "decoded": self.actual_row_keys
                + expected["secondary_index_keys"]
                + expected["catalog_records"],
                "outside_region": 0,
                "region_ids": [region_id],
                "rows": self.actual_row_keys,
                "secondary_indexes": expected["secondary_index_keys"],
                "total": self.actual_row_keys
                + expected["secondary_index_keys"]
                + expected["catalog_records"],
            },
            "membership": {
                "active_membership_version": 10,
                "applied_metadata_version": 19,
                "index_members": 4,
                "metadata_version": 19,
                "pending_operation": False,
                "prepared_membership": False,
                "region_id": region_id,
                "shard_id": shard_id,
                "state": "active",
                "status_version": status_version,
                "table_members": 9,
            },
            "region": {
                "contains_complete_group_range": True,
                "region_id": region_id,
                "shard_id": shard_id,
                "split_count": 0,
            },
            "rows_by_table": rows_by_table,
            "schema_version": "1.0",
        }

    def write_json(self, name: str, value: object) -> None:
        tg_m1.atomic_write_json(self.bundle / name, value)

    def write_processes(self, name: str, processes: list[dict[str, object]]) -> None:
        self.write_json(name, {"processes": processes, "schema_version": "1.0"})

    def write_command(self, name: str, operation: str, elapsed_seconds: float) -> None:
        stdout = self.bundle / f"{name}.stdout"
        stderr = self.bundle / f"{name}.stderr"
        stdout.write_text("check passed\nerrors: 0\n")
        stderr.write_text("")
        argv = [
            "tiup",
            "--binpath",
            self.config["gate_u6"]["runtime"]["go_tpc_binary"],
            "bench:v1.12.0",
            "tpcc",
            operation,
            "--warehouses",
            "100",
            "--threads",
            "16",
        ]
        if operation == "check":
            argv.append("--check-all")
        self.write_json(
            f"{name}.command.json",
            {
                "argv": argv,
                "elapsed_seconds": elapsed_seconds,
                "exit_code": 0,
                "stderr_sha256": tg_m1.sha256_file(stderr),
                "stdout_sha256": tg_m1.sha256_file(stdout),
                "timed_out": False,
            },
        )

    def write_telemetry(self) -> None:
        with (self.bundle / "telemetry.jsonl").open("wb") as destination:
            for sample in self.telemetry:
                destination.write(tg_m1.canonical_json_bytes(sample))

    def command(self, name: str) -> dict[str, object]:
        return json.loads((self.bundle / f"{name}.command.json").read_text())

    def reseal(self) -> None:
        (self.bundle / "bundle-index.json").unlink(missing_ok=True)
        self.write_json("bundle-index.json", tg_m1.build_bundle_index(self.bundle))

    def issue_codes(self) -> set[str]:
        return {
            issue["code"]
            for issue in tg_m1.gate_u6_bundle_validation_issues(self.bundle, self.config)
        }

    def test_complete_direct_bundle_is_valid(self) -> None:
        self.assertEqual([], tg_m1.gate_u6_bundle_validation_issues(self.bundle, self.config))

    def test_missing_literal_threads_is_rejected(self) -> None:
        command = self.command("prepare")
        index = command["argv"].index("--threads")
        del command["argv"][index : index + 2]
        self.write_json("prepare.command.json", command)
        self.reseal()
        self.assertIn("invalid_threads", self.issue_codes())

    def test_17_threads_are_rejected(self) -> None:
        command = self.command("check")
        command["argv"][command["argv"].index("--threads") + 1] = "17"
        self.write_json("check.command.json", command)
        self.reseal()
        self.assertIn("invalid_threads", self.issue_codes())

    def test_equals_form_thread_flag_is_rejected(self) -> None:
        command = self.command("check")
        index = command["argv"].index("--threads")
        command["argv"][index : index + 2] = ["--threads=16"]
        self.write_json("check.command.json", command)
        self.reseal()
        self.assertIn("nonliteral_threads", self.issue_codes())

    def test_workload_binary_drift_is_rejected(self) -> None:
        command = self.command("prepare")
        command["argv"][command["argv"].index("--binpath") + 1] = "/tmp/unpinned-go-tpc"
        self.write_json("prepare.command.json", command)
        self.reseal()
        self.assertIn("invalid_workload_binary", self.issue_codes())

    def test_standalone_check_requires_check_all(self) -> None:
        command = self.command("check")
        command["argv"].remove("--check-all")
        self.write_json("check.command.json", command)
        self.reseal()
        self.assertIn("invalid_check_all", self.issue_codes())

    def test_zero_exit_with_failure_line_is_rejected(self) -> None:
        (self.bundle / "prepare.stderr").write_text("worker failed to execute statement\n")
        command = self.command("prepare")
        command["stderr_sha256"] = tg_m1.sha256_file(self.bundle / "prepare.stderr")
        self.write_json("prepare.command.json", command)
        self.reseal()
        self.assertIn("go_tpc_failure_lines", self.issue_codes())

    def test_prepare_deadline_is_enforced(self) -> None:
        command = self.command("prepare")
        command["elapsed_seconds"] = 900.001
        self.write_json("prepare.command.json", command)
        self.reseal()
        self.assertIn("command_deadline", self.issue_codes())

    def test_all_twelve_checks_are_required(self) -> None:
        checks = json.loads((self.bundle / "check-results.json").read_text())
        checks["automatic"]["executed_plans"].pop()
        self.write_json("check-results.json", checks)
        self.reseal()
        self.assertIn("check_plan_mismatch", self.issue_codes())

    def test_complete_row_counts_are_required(self) -> None:
        inspection = json.loads((self.bundle / "inspection-before-restart.json").read_text())
        inspection["rows_by_table"]["stock"] -= 1
        self.write_json("inspection-before-restart.json", inspection)
        self.reseal()
        self.assertIn("row_count_mismatch", self.issue_codes())

    def test_order_line_count_below_randomized_minimum_is_rejected(self) -> None:
        inspection = json.loads((self.bundle / "inspection-before-restart.json").read_text())
        inspection["rows_by_table"]["order_line"] = 14_999_999
        inspection["keys"]["rows"] = 35_001_099
        inspection["keys"]["decoded"] = 47_001_111
        inspection["keys"]["total"] = 47_001_111
        self.write_json("inspection-before-restart.json", inspection)
        self.reseal()
        self.assertIn("row_count_mismatch", self.issue_codes())

    def test_dynamic_order_line_count_must_match_restart_and_counters(self) -> None:
        inspection = json.loads((self.bundle / "inspection-after-restart.json").read_text())
        inspection["rows_by_table"]["order_line"] += 1
        inspection["keys"]["rows"] += 1
        inspection["keys"]["decoded"] += 1
        inspection["keys"]["total"] += 1
        self.write_json("inspection-after-restart.json", inspection)
        self.reseal()
        self.assertIn("restart_inspection_drift", self.issue_codes())

    def test_materialized_config_input_hash_drift_is_rejected(self) -> None:
        preflight = json.loads((self.bundle / "preflight.json").read_text())
        preflight["materialized_configs"]["active"]["input_sha256"] = "0" * 64
        self.write_json("preflight.json", preflight)
        self.reseal()
        self.assertIn("config_materialization_mismatch", self.issue_codes())

    def test_restart_membership_drift_is_rejected(self) -> None:
        inspection = json.loads((self.bundle / "inspection-after-restart.json").read_text())
        inspection["membership"]["table_members"] = 8
        self.write_json("inspection-after-restart.json", inspection)
        self.reseal()
        self.assertIn("restart_membership_drift", self.issue_codes())

    def test_successful_two_pc_is_rejected(self) -> None:
        self.counters["prepare"]["two_pc_commits"] = 1
        self.write_json("counter-evidence.json", self.counters)
        self.reseal()
        self.assertIn("successful_two_pc", self.issue_codes())

    def test_catalog_one_pc_commit_drift_is_rejected(self) -> None:
        self.counters["prepare"]["catalog_one_pc_commits"] = 18
        self.counters["prepare"]["one_participant_commits"] -= 1
        self.counters["prepare"]["one_pc_commits"] -= 1
        self.write_json("counter-evidence.json", self.counters)
        self.reseal()
        self.assertIn("catalog_one_pc_count_mismatch", self.issue_codes())

    def test_pd_refill_is_rejected(self) -> None:
        self.counters["standalone_check"]["pd_refills"]["timestamp"] = 1
        self.write_json("counter-evidence.json", self.counters)
        self.reseal()
        self.assertIn("pd_refill", self.issue_codes())

    def test_process_rss_increment_above_limit_is_rejected(self) -> None:
        self.resources["rss"]["increment_bytes"] = (
            self.config["gate_u6"]["process_rss_increment_limit_bytes"] + 1
        )
        self.resources["rss"]["stress_peak_bytes"] = (
            self.resources["rss"]["idle_bytes"] + self.resources["rss"]["increment_bytes"]
        )
        self.write_json("resource-evidence.json", self.resources)
        self.reseal()
        self.assertIn("rss_increment_exceeded", self.issue_codes())

    def test_missing_inspection_telemetry_is_rejected(self) -> None:
        self.telemetry = [
            sample
            for sample in self.telemetry
            if sample["phase"] != "table-group-inspect-before"
        ]
        self.resources["telemetry_samples"] = len(self.telemetry)
        self.write_telemetry()
        self.write_json("resource-evidence.json", self.resources)
        self.reseal()
        self.assertIn("incomplete_resource_telemetry", self.issue_codes())

    def test_rss_peak_must_match_raw_telemetry(self) -> None:
        self.telemetry[0]["cse"]["status"]["VmRSS"] += 1
        self.write_telemetry()
        self.reseal()
        self.assertIn("rss_telemetry_peak_mismatch", self.issue_codes())

    def test_sql_retained_memory_budget_drift_is_rejected(self) -> None:
        self.resources["sql_retained_memory"]["budget_bytes"] += 1
        self.write_json("resource-evidence.json", self.resources)
        self.reseal()
        self.assertIn("invalid_sql_retained_memory", self.issue_codes())

    def test_cgroup_oom_delta_is_rejected(self) -> None:
        self.resources["cgroup"]["events_after"]["oom_kill"] += 1
        self.resources["cgroup"]["events_delta"]["oom_kill"] = 1
        self.write_json("resource-evidence.json", self.resources)
        self.reseal()
        self.assertIn("cgroup_oom_delta", self.issue_codes())

    def test_tidb_process_is_rejected(self) -> None:
        processes = json.loads((self.bundle / "processes-active.json").read_text())
        processes["processes"].append(self.process("tidb-server"))
        self.write_json("processes-active.json", processes)
        self.reseal()
        self.assertIn("prohibited_process", self.issue_codes())

    def test_second_load_generator_is_rejected(self) -> None:
        processes = json.loads((self.bundle / "processes-workload.json").read_text())
        processes["processes"].append(self.process("go-tpc"))
        self.write_json("processes-workload.json", processes)
        self.reseal()
        self.assertIn("load_generator_count", self.issue_codes())

    def test_restart_must_replace_process_identity(self) -> None:
        self.restart["new_pid"] = self.restart["old_pid"]
        self.write_json("restart-manifest.json", self.restart)
        self.reseal()
        self.assertIn("restart_pid_reused", self.issue_codes())

    def test_cleanup_residue_is_rejected(self) -> None:
        self.write_processes("processes-cleanup.json", [self.process("tikv-server")])
        self.reseal()
        self.assertIn("owned_process_residue", self.issue_codes())

    def test_source_pin_drift_is_rejected(self) -> None:
        self.source["repositories"][0]["git_head"] = "0" * 40
        self.manifest["source_manifest_sha256"] = tg_m1.sha256_json(self.source)
        self.write_json("source-manifest.json", self.source)
        self.write_json("run-manifest.json", self.manifest)
        self.reseal()
        self.assertIn("source_pin_mismatch", self.issue_codes())

    def test_missing_candidate_binary_pin_is_rejected(self) -> None:
        self.tools["cse_binary_sha256"] = "unknown"
        self.manifest["tool_pins_sha256"] = tg_m1.sha256_json(self.tools)
        self.write_json("tool-pins.json", self.tools)
        self.write_json("run-manifest.json", self.manifest)
        self.reseal()
        self.assertIn("missing_binary_pin", self.issue_codes())


class GateU7BundleValidationTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.bundle = Path(self.temporary.name)
        self.config = json.loads((SCRIPT_DIR / "config/gate-u7.json").read_text())
        self.compatible = tg_m1.gate_u7_gate_u6_compat_config(self.config)
        self.expected = self.config["gate_u7"]["expected"]
        self.prepare_order_line_rows = 30_000_000
        self.prepare_row_keys = 50_001_100
        self.warmup_successes = {name: 10 for name in tg_m1.TPCC_TRANSACTION_NAMES}
        self.benchmark_successes = {name: 100 for name in tg_m1.TPCC_TRANSACTION_NAMES}
        self.workload_success_totals = {
            name: self.warmup_successes[name] + self.benchmark_successes[name]
            for name in tg_m1.TPCC_TRANSACTION_NAMES
        }
        self.new_order_rollbacks = {"benchmark": 2, "warmup": 1}

        files = [{"path": "Cargo.toml", "sha256": "a" * 64, "size_bytes": 100}]
        self.source = {
            "config_sha256": tg_m1.sha256_json(self.config),
            "file_count": len(files),
            "files": files,
            "repositories": [
                {
                    "git_head": self.config["gate_u7"]["source_pins"][name],
                    "git_status_sha256": character * 64,
                    "name": name,
                }
                for name, character in (("cse", "b"), ("kvproto", "c"), ("pd", "d"))
            ],
            "schema_version": "1.0",
            "source_tree_sha256": tg_m1.sha256_json(files),
        }
        self.tools = {
            "benchmark_component": "bench:v1.12.0",
            "cse_binary_sha256": "1" * 64,
            "cse_ctl_binary_sha256": "2" * 64,
            "go_tpc_binary_sha256": self.config["tools"]["benchmark"]["go_tpc"][
                "binary_sha256"
            ],
            "go_tpc_source_sha": self.config["tools"]["benchmark"]["go_tpc"][
                "source_sha"
            ],
            "go_tpc_version": "1.0.12",
            "pd_binary_sha256": "3" * 64,
            "rust_toolchain": "nightly-2026-01-30",
            "schema_version": "1.0",
            "tiup_version": "1.16.5",
        }
        self.manifest = {
            "config_sha256": tg_m1.sha256_json(self.config),
            "gate_eligible": True,
            "measured_seconds": 300,
            "profile": "formal",
            "run_id": "gate-u7-formal-test",
            "schema_version": "1.0",
            "source_manifest_sha256": tg_m1.sha256_json(self.source),
            "status": "complete",
            "threads": 16,
            "tool_pins_sha256": tg_m1.sha256_json(self.tools),
            "topology": self.config["gate_u7"]["topology"],
            "warehouses": 100,
            "warmup_seconds": 60,
        }
        self.write_json("gate-config.json", self.config)
        self.write_json("source-manifest.json", self.source)
        self.write_json("tool-pins.json", self.tools)
        self.write_json("run-manifest.json", self.manifest)

        all_check_output = self.check_output(tg_m1.TPCC_ALL_CHECK_PLANS)
        default_check_output = self.check_output(tg_m1.TPCC_DEFAULT_CHECK_PLANS)
        self.write_command("prepare", "prepare", 800.0, all_check_output)
        self.write_command("precheck", "check", 100.0, all_check_output)
        self.write_command(
            "warmup",
            "run",
            60.0,
            self.run_output(
                {
                    **self.warmup_successes,
                    "new-order": self.warmup_successes["new-order"]
                    + self.new_order_rollbacks["warmup"],
                    "payment": self.warmup_successes["payment"] - 1,
                }
            ),
            duration_seconds=60,
        )
        self.write_command(
            "benchmark",
            "run",
            300.0,
            self.run_output(
                {
                    **self.benchmark_successes,
                    "new-order": self.benchmark_successes["new-order"]
                    + self.new_order_rollbacks["benchmark"],
                }
            ),
            duration_seconds=300,
        )
        self.write_command("postcheck", "check", 100.0, default_check_output)
        self.write_command("restart-check", "check", 100.0, default_check_output)
        for name in (
            "table-group-create",
            "table-group-inspect-after",
            "table-group-inspect-after-prepare",
            "table-group-inspect-before",
            "table-group-show-after",
            "table-group-show-before",
        ):
            self.write_control_command(name)

        all_check_result = tg_m1.parse_tpcc_check_output(all_check_output)
        default_check_result = tg_m1.parse_tpcc_check_output(
            default_check_output, expected_plans=tg_m1.TPCC_DEFAULT_CHECK_PLANS
        )
        self.write_json(
            "check-results.json",
            {
                "after_restart": default_check_result,
                "automatic": all_check_result,
                "post_run": default_check_result,
                "pre_run": all_check_result,
                "schema_version": "1.0",
            },
        )
        self.workload_results = {
            "benchmark": self.summary("benchmark"),
            "profile": "formal",
            "schema_version": "1.0",
            "warmup": self.summary("warmup"),
        }
        self.write_json("workload-results.json", self.workload_results)

        prepared = self.inspection(status_version=19, workload_applied=False)
        before = self.inspection(status_version=20, workload_applied=True)
        after = self.inspection(status_version=21, workload_applied=True)
        self.write_json("inspection-after-prepare.json", prepared)
        self.write_json("inspection-before-restart.json", before)
        self.write_json("inspection-after-restart.json", after)
        self.write_json("authority-before-restart.json", {"schema_version": "1.0"})
        self.write_json("authority-after-restart.json", {"schema_version": "1.0"})
        self.write_json(
            "keyspace-region.json",
            {
                "keyspace_id": self.config["gate_u7"]["runtime"]["keyspace_id"],
                "region": {"id": before["region"]["region_id"]},
                "schema_version": "1.0",
            },
        )
        self.write_json(
            "table-group-created.json",
            {"identity": before["identity"], "schema_version": "1.0"},
        )

        runtime = self.config["gate_u7"]["runtime"]
        runtime_dir = Path(runtime["root"]) / self.manifest["run_id"]
        materialized_configs = {}
        for name, embedded_sql, input_name, output_name in (
            ("bootstrap", False, "cse-bootstrap.toml", "cse-bootstrap.materialized.toml"),
            ("active", True, "cse.toml", "cse.materialized.toml"),
        ):
            input_path = runtime_dir / input_name
            output_path = runtime_dir / output_name
            materialized_configs[name] = {
                "command": {
                    "argv": tg_m1.gate_u6_materialize_config_arguments(
                        self.compatible, input_path, output_path
                    ),
                    "elapsed_seconds": 0.1,
                    "ended_at": "2026-07-28T00:00:00+00:00",
                    "exit_code": 0,
                    "started_at": "2026-07-28T00:00:00+00:00",
                    "timed_out": False,
                },
                "input_sha256": tg_m1.sha256_bytes(
                    tg_m1.render_gate_u6_cse_config(
                        self.compatible,
                        runtime_dir,
                        embedded_sql=embedded_sql,
                        region_id=before["region"]["region_id"] if embedded_sql else 0,
                    )
                ),
                "output_sha256": "4" * 64,
                "output_size_bytes": 1024,
                "stderr_sha256": "5" * 64,
                "stdout_sha256": "6" * 64,
            }
        self.write_json(
            "preflight.json",
            {
                "candidate_ports": [12379, 12380, 22160, 22180, 24000],
                "competing_build_processes": [],
                "cse_environment": self.config["gate_u7"]["cse_environment"],
                "materialized_configs": materialized_configs,
                "schema_version": "1.0",
                "valid": True,
            },
        )

        all_check_epoch = self.check_epoch(tg_m1.TPCC_ALL_CHECK_PLANS)
        default_check_epoch = self.check_epoch(tg_m1.TPCC_DEFAULT_CHECK_PLANS)
        prepare = copy.deepcopy(all_check_epoch)
        prepare.update(
            {
                "catalog_one_pc_commits": 19,
                "ddl_commits": 10,
                "insert_mutations": self.prepare_row_keys
                + self.expected["secondary_index_keys"],
                "insert_rows": self.prepare_row_keys,
                "insert_statements": 100_000,
                "one_participant_commits": 100_019,
                "one_pc_commits": 100_019,
            }
        )
        self.counters = {
            "after_restart_check": copy.deepcopy(default_check_epoch),
            "benchmark": self.run_epoch(
                self.benchmark_successes,
                new_order_rollbacks=self.new_order_rollbacks["benchmark"],
            ),
            "post_run_check": copy.deepcopy(default_check_epoch),
            "pre_run_check": copy.deepcopy(all_check_epoch),
            "prepare": prepare,
            "schema_version": "1.0",
            "warmup": self.run_epoch(
                self.warmup_successes,
                new_order_rollbacks=self.new_order_rollbacks["warmup"],
            ),
        }
        self.write_json("counter-evidence.json", self.counters)

        self.resources = {
            "capacity": {"admitted": True, "state": "fresh"},
            "cgroup": {
                "events_after": {"oom": 4, "oom_group_kill": 0, "oom_kill": 1},
                "events_before": {"oom": 4, "oom_group_kill": 0, "oom_kill": 1},
                "events_delta": {"oom": 0, "oom_group_kill": 0, "oom_kill": 0},
                "memory_max_bytes": 48 * tg_m1.GIB,
            },
            "rss": {
                "idle_bytes": 2 * tg_m1.GIB,
                "increment_bytes": 512 * 1024**2,
                "stress_peak_bytes": 2 * tg_m1.GIB + 512 * 1024**2,
            },
            "schema_version": "1.0",
            "sql_retained_memory": {
                "budget_bytes": self.config["gate_u7"]["sql_retained_memory_budget_bytes"],
                "evidence": "validated_config_bounds",
            },
            "stress": {"batch_rows": 1024, "completed": True, "threads": 16},
            "telemetry_samples": 10,
        }
        self.write_json("resource-evidence.json", self.resources)
        peak_rss = self.resources["rss"]["stress_peak_bytes"]
        self.telemetry = [
            {"cse": {"status": {"VmRSS": peak_rss}}, "phase": phase}
            for phase in (
                "prepare",
                "table-group-inspect-after-prepare",
                "lease-refresh",
                "precheck",
                "warmup",
                "benchmark",
                "postcheck",
                "table-group-inspect-before",
                "restart-check",
                "table-group-inspect-after",
            )
        ]
        self.write_telemetry()

        active = [self.process("pd-server", pid=101), self.process("tikv-server", pid=200)]
        lease_refreshed = [
            self.process("pd-server", pid=101),
            self.process("tikv-server", pid=201),
        ]
        restarted = [self.process("pd-server", pid=101), self.process("tikv-server", pid=202)]
        self.write_processes("processes-active.json", active)
        self.write_processes("processes-lease-refreshed.json", lease_refreshed)
        self.write_processes("processes-restarted.json", restarted)
        for phase in (
            "prepare",
        ):
            self.write_processes(
                f"processes-{phase}.json", [*active, self.process("go-tpc")]
            )
        for phase in ("precheck", "warmup", "benchmark", "postcheck"):
            self.write_processes(
                f"processes-{phase}.json", [*lease_refreshed, self.process("go-tpc")]
            )
        self.write_processes(
            "processes-restart-check.json", [*restarted, self.process("go-tpc")]
        )
        self.write_processes("processes-cleanup.json", [])
        self.lease_refresh = {
            "catalog_recovered": True,
            "exit_code": 0,
            "graceful_stop": True,
            "listener_ready": True,
            "new_pid": 201,
            "old_pid": 200,
            "reason": "post_inspection_timestamp_lease_refresh",
            "recovery_seconds": 5.0,
            "same_binary_sha256": True,
            "same_data_directory": True,
            "schema_version": "1.0",
        }
        self.restart = {
            "catalog_recovered": True,
            "exit_code": 0,
            "graceful_stop": True,
            "listener_ready": True,
            "new_pid": 202,
            "old_pid": 201,
            "recovery_seconds": 10.0,
            "same_binary_sha256": True,
            "same_data_directory": True,
            "schema_version": "1.0",
        }
        self.cleanup = {
            "collectors_stopped": True,
            "complete": True,
            "errors": [],
            "owned_processes_remaining": 0,
            "ports_released": True,
            "schema_version": "1.0",
        }
        self.write_json("lease-refresh-manifest.json", self.lease_refresh)
        self.write_json("restart-manifest.json", self.restart)
        self.write_json("cleanup-manifest.json", self.cleanup)
        self.reseal()

    def tearDown(self) -> None:
        self.temporary.cleanup()

    @staticmethod
    def check_output(plans: tuple[int, ...]) -> str:
        return "\n".join(
            [
                f"begin to check warehouse {warehouse} at condition 3.3.2.{plan}"
                for plan in plans
                for warehouse in range(1, 101)
            ]
            + ["Finished"]
        )

    @staticmethod
    def run_output(counts: dict[str, int]) -> str:
        labels = {
            "delivery": "DELIVERY",
            "new-order": "NEW_ORDER",
            "order-status": "ORDER_STATUS",
            "payment": "PAYMENT",
            "stock-level": "STOCK_LEVEL",
        }
        lines = ["tpmC: 80000.0"]
        lines.extend(
            f"[Summary] {labels[name]} - Takes(s): 300.0, Count: {counts[name]}, 99th(ms): 10.0"
            for name in tg_m1.TPCC_TRANSACTION_NAMES
        )
        return "\n".join(lines) + "\n"

    @staticmethod
    def check_epoch(plans: tuple[int, ...]) -> dict[str, object]:
        return {
            "check_executions": [
                100 if plan in plans else 0 for plan in tg_m1.TPCC_ALL_CHECK_PLANS
            ],
            "internal_execution_rpcs": 0,
            "pd_refills": {"object_id": 0, "table_group": 0, "timestamp": 0},
            "residue": {
                "callbacks": 0,
                "ddl_active": 0,
                "ddl_waiting": 0,
                "sessions": 0,
                "transactions": 0,
            },
            "two_pc_commits": 0,
            "u3_ready_regions": 1,
            "valid": True,
        }

    @staticmethod
    def run_epoch(
        counts: dict[str, int], *, new_order_rollbacks: int = 0
    ) -> dict[str, object]:
        total = sum(counts.values())
        one_pc = counts["delivery"] + counts["new-order"] + counts["payment"]
        read_only = counts["order-status"] + counts["stock-level"]
        commits = {"one_pc": one_pc, "read_only": read_only, "two_pc": 0}
        failures = {outcome: 0 for outcome in tg_m1.TPCC_RUN_FAILURE_OUTCOMES}
        transaction_failures = dict(failures)
        transaction_failures["rollback"] = new_order_rollbacks
        rollbacks = {name: 0 for name in tg_m1.TPCC_TRANSACTION_NAMES}
        rollbacks["new-order"] = new_order_rollbacks
        path_misses = {
            path: 0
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
        statements = total * 10
        return {
            "access_successes": statements - total,
            "commits": commits,
            "internal_execution_rpcs": 0,
            "local_path_hits": statements * 2,
            "local_path_misses": path_misses,
            "lock_successes": statements,
            "mutation_successes": statements,
            "pd_refills": {"object_id": 0, "table_group": 0, "timestamp": 0},
            "plan_failures": dict(failures),
            "plan_successes": statements,
            "proof_successes": {
                "apply": one_pc,
                "catalog": statements + total,
                "cleanup": new_order_rollbacks,
                "group": statements + total,
                "locality": statements + total,
            },
            "residue": {
                "callbacks": 0,
                "ddl_active": 0,
                "ddl_waiting": 0,
                "sessions": 0,
                "transactions": 0,
            },
            "schema_version": "1.0",
            "statement_failures": dict(failures),
            "statement_successes": statements,
            "transaction_failures": transaction_failures,
            "transaction_rollbacks": rollbacks,
            "transaction_successes": counts,
            "u3_ready_regions": 1,
            "u4_commits": dict(commits),
            "valid": True,
        }

    def inspection(self, *, status_version: int, workload_applied: bool) -> dict[str, object]:
        rows_by_table = dict(self.expected["rows_by_table"])
        rows_by_table["order_line"] = self.prepare_order_line_rows
        secondary_index_keys = self.expected["secondary_index_keys"]
        if workload_applied:
            delivery = self.workload_success_totals["delivery"]
            new_order = self.workload_success_totals["new-order"]
            payment = self.workload_success_totals["payment"]
            rows_by_table["history"] += payment
            rows_by_table["new_order"] += new_order - 10 * delivery
            rows_by_table["order_line"] += 10 * new_order
            rows_by_table["orders"] += new_order
            secondary_index_keys += 2 * payment + new_order
        row_keys = sum(rows_by_table.values())
        region_id = 101
        return {
            "catalog": {
                "databases": 1,
                "manifest_valid": True,
                "membership_version": 10,
                "metadata_version": 19,
                "pending_operations": 0,
                "schema_version": 10,
                "secondary_indexes": 4,
                "staged_operations": 0,
                "state": "ready",
                "tables": 9,
            },
            "identity": {
                "keyspace_id": self.config["gate_u7"]["runtime"]["keyspace_id"],
                "table_group_id": 2,
            },
            "keys": {
                "catalog": self.expected["catalog_records"],
                "decode_rejections": 0,
                "decoded": row_keys
                + secondary_index_keys
                + self.expected["catalog_records"],
                "outside_region": 0,
                "region_ids": [region_id],
                "rows": row_keys,
                "secondary_indexes": secondary_index_keys,
                "total": row_keys
                + secondary_index_keys
                + self.expected["catalog_records"],
            },
            "membership": {
                "active_membership_version": 10,
                "applied_metadata_version": 19,
                "index_members": 4,
                "metadata_version": 19,
                "pending_operation": False,
                "prepared_membership": False,
                "region_id": region_id,
                "shard_id": region_id,
                "state": "active",
                "status_version": status_version,
                "table_members": 9,
            },
            "region": {
                "contains_complete_group_range": True,
                "region_id": region_id,
                "shard_id": region_id,
                "split_count": 0,
            },
            "rows_by_table": rows_by_table,
            "schema_version": "1.0",
        }

    @staticmethod
    def process(command: str, *, owned: bool = True, pid: int = 100) -> dict[str, object]:
        process: dict[str, object] = {"command": command, "owned": owned, "pid": pid}
        if command == "tikv-server":
            process["environment"] = {"TG_M1_PROTOTYPE_LOCAL_LOCK_OWNERSHIP": "1"}
        return process

    def summary(self, phase: str) -> dict[str, object]:
        parsed = tg_m1.parse_tpcc_output(
            (self.bundle / f"{phase}.stdout").read_text()
            + "\n"
            + (self.bundle / f"{phase}.stderr").read_text()
        )
        return {
            "counts": parsed["counts"],
            "error_counts": parsed["error_counts"],
            "error_lines": parsed["error_lines"],
            "p99_ms": parsed["p99"],
            "schema_version": "1.0",
            "tpmc": parsed["tpmc"],
        }

    def write_json(self, name: str, value: object) -> None:
        tg_m1.atomic_write_json(self.bundle / name, value)

    def write_processes(self, name: str, processes: list[dict[str, object]]) -> None:
        self.write_json(name, {"processes": processes, "schema_version": "1.0"})

    def write_command(
        self,
        name: str,
        operation: str,
        elapsed_seconds: float,
        stdout_value: str,
        *,
        duration_seconds: int | None = None,
    ) -> None:
        stdout = self.bundle / f"{name}.stdout"
        stderr = self.bundle / f"{name}.stderr"
        stdout.write_text(stdout_value)
        stderr.write_text("")
        argv = tg_m1.gate_u7_workload_arguments(
            self.config,
            operation,
            duration_seconds,
            check_all=name == "precheck",
        )
        self.write_json(
            f"{name}.command.json",
            {
                "argv": argv,
                "elapsed_seconds": elapsed_seconds,
                "exit_code": 0,
                "input_hash": tg_m1.sha256_json(argv),
                "stderr_sha256": tg_m1.sha256_file(stderr),
                "stdout_sha256": tg_m1.sha256_file(stdout),
                "timed_out": False,
            },
        )

    def write_control_command(self, name: str) -> None:
        stdout = self.bundle / f"{name}.stdout"
        stderr = self.bundle / f"{name}.stderr"
        stdout.write_text("{}\n")
        stderr.write_text("")
        self.write_json(
            f"{name}.command.json",
            {
                "argv": ["cse-ctl", name],
                "elapsed_seconds": 0.1,
                "exit_code": 0,
                "stderr_sha256": tg_m1.sha256_file(stderr),
                "stdout_sha256": tg_m1.sha256_file(stdout),
                "timed_out": False,
            },
        )

    def write_telemetry(self) -> None:
        with (self.bundle / "telemetry.jsonl").open("wb") as destination:
            for sample in self.telemetry:
                destination.write(tg_m1.canonical_json_bytes(sample))

    def command(self, name: str) -> dict[str, object]:
        return json.loads((self.bundle / f"{name}.command.json").read_text())

    def reseal(self) -> None:
        (self.bundle / "bundle-index.json").unlink(missing_ok=True)
        self.write_json("bundle-index.json", tg_m1.build_bundle_index(self.bundle))

    def issue_codes(self) -> set[str]:
        return {
            issue["code"]
            for issue in tg_m1.gate_u7_bundle_validation_issues(self.bundle, self.config)
        }

    def test_complete_formal_bundle_is_valid_and_gate_eligible(self) -> None:
        self.assertEqual([], tg_m1.gate_u7_bundle_validation_issues(self.bundle, self.config))
        self.assertTrue(self.manifest["gate_eligible"])

    def test_mechanics_bundle_is_valid_but_not_gate_eligible(self) -> None:
        self.manifest.update(
            {
                "gate_eligible": False,
                "measured_seconds": 5,
                "profile": "mechanics",
                "warmup_seconds": 5,
            }
        )
        self.workload_results["profile"] = "mechanics"
        self.write_json("run-manifest.json", self.manifest)
        self.write_json("workload-results.json", self.workload_results)
        for phase in ("warmup", "benchmark"):
            command = self.command(phase)
            command["argv"] = tg_m1.gate_u7_workload_arguments(self.config, "run", 5)
            command["input_hash"] = tg_m1.sha256_json(command["argv"])
            command["elapsed_seconds"] = 5.0
            if phase == "benchmark":
                output = (self.bundle / "benchmark.stdout").read_text().replace(
                    "tpmC: 80000.0", "tpmC: 1.0"
                )
                (self.bundle / "benchmark.stdout").write_text(output)
                command["stdout_sha256"] = tg_m1.sha256_file(
                    self.bundle / "benchmark.stdout"
                )
                self.workload_results["benchmark"] = self.summary("benchmark")
            self.write_json(f"{phase}.command.json", command)
        self.write_json("workload-results.json", self.workload_results)
        self.reseal()
        self.assertEqual([], tg_m1.gate_u7_bundle_validation_issues(self.bundle, self.config))
        self.assertFalse(self.manifest["gate_eligible"])

    def test_missing_literal_threads_is_rejected(self) -> None:
        command = self.command("benchmark")
        index = command["argv"].index("--threads")
        del command["argv"][index : index + 2]
        command["input_hash"] = tg_m1.sha256_json(command["argv"])
        self.write_json("benchmark.command.json", command)
        self.reseal()
        self.assertIn("invalid_threads", self.issue_codes())

    def test_joined_threads_flag_is_rejected(self) -> None:
        command = self.command("warmup")
        index = command["argv"].index("--threads")
        command["argv"][index : index + 2] = ["--threads=16"]
        command["input_hash"] = tg_m1.sha256_json(command["argv"])
        self.write_json("warmup.command.json", command)
        self.reseal()
        self.assertIn("nonliteral_threads", self.issue_codes())

    def test_17_threads_are_rejected(self) -> None:
        command = self.command("precheck")
        command["argv"][command["argv"].index("--threads") + 1] = "17"
        command["input_hash"] = tg_m1.sha256_json(command["argv"])
        self.write_json("precheck.command.json", command)
        self.reseal()
        self.assertIn("invalid_workload_command", self.issue_codes())

    def test_precheck_requires_check_all(self) -> None:
        command = self.command("precheck")
        command["argv"].remove("--check-all")
        command["input_hash"] = tg_m1.sha256_json(command["argv"])
        self.write_json("precheck.command.json", command)
        self.reseal()
        self.assertIn("invalid_workload_command", self.issue_codes())

    def test_postcheck_rejects_check_all(self) -> None:
        command = self.command("postcheck")
        command["argv"].append("--check-all")
        command["input_hash"] = tg_m1.sha256_json(command["argv"])
        self.write_json("postcheck.command.json", command)
        self.reseal()
        self.assertIn("invalid_workload_command", self.issue_codes())

    def test_restart_check_rejects_check_all(self) -> None:
        command = self.command("restart-check")
        command["argv"].append("--check-all")
        command["input_hash"] = tg_m1.sha256_json(command["argv"])
        self.write_json("restart-check.command.json", command)
        self.reseal()
        self.assertIn("invalid_workload_command", self.issue_codes())

    def test_formal_duration_drift_is_rejected(self) -> None:
        command = self.command("benchmark")
        command["argv"][command["argv"].index("--time") + 1] = "299s"
        command["input_hash"] = tg_m1.sha256_json(command["argv"])
        self.write_json("benchmark.command.json", command)
        self.reseal()
        self.assertIn("invalid_workload_command", self.issue_codes())

    def test_measured_command_too_short_is_rejected(self) -> None:
        command = self.command("benchmark")
        command["elapsed_seconds"] = 294.0
        self.write_json("benchmark.command.json", command)
        self.reseal()
        self.assertIn("command_too_short", self.issue_codes())

    def test_command_timeout_and_failure_are_rejected(self) -> None:
        command = self.command("prepare")
        command["exit_code"] = 124
        command["timed_out"] = True
        self.write_json("prepare.command.json", command)
        self.reseal()
        codes = self.issue_codes()
        self.assertIn("command_failed", codes)
        self.assertIn("command_timeout", codes)

    def test_command_input_hash_drift_is_rejected(self) -> None:
        command = self.command("postcheck")
        command["input_hash"] = "0" * 64
        self.write_json("postcheck.command.json", command)
        self.reseal()
        self.assertIn("command_input_hash_mismatch", self.issue_codes())

    def test_insufficient_transaction_samples_are_rejected(self) -> None:
        output = self.run_output(
            {
                **{name: 100 for name in tg_m1.TPCC_TRANSACTION_NAMES},
                "delivery": 99,
            }
        )
        (self.bundle / "benchmark.stdout").write_text(output)
        command = self.command("benchmark")
        command["stdout_sha256"] = tg_m1.sha256_file(self.bundle / "benchmark.stdout")
        self.write_json("benchmark.command.json", command)
        self.reseal()
        self.assertIn("insufficient_transaction_samples", self.issue_codes())

    def test_per_transaction_p99_ceiling_is_enforced(self) -> None:
        output = (self.bundle / "benchmark.stdout").read_text().replace(
            "[Summary] PAYMENT - Takes(s): 300.0, Count: 100, 99th(ms): 10.0",
            "[Summary] PAYMENT - Takes(s): 300.0, Count: 100, 99th(ms): 28.4",
        )
        (self.bundle / "benchmark.stdout").write_text(output)
        command = self.command("benchmark")
        command["stdout_sha256"] = tg_m1.sha256_file(self.bundle / "benchmark.stdout")
        self.write_json("benchmark.command.json", command)
        self.reseal()
        self.assertIn("p99_exceeded", self.issue_codes())

    def test_formal_throughput_must_exceed_three_times_baseline(self) -> None:
        output = (self.bundle / "benchmark.stdout").read_text().replace(
            "tpmC: 80000.0", "tpmC: 74847.3"
        )
        (self.bundle / "benchmark.stdout").write_text(output)
        command = self.command("benchmark")
        command["stdout_sha256"] = tg_m1.sha256_file(self.bundle / "benchmark.stdout")
        self.write_json("benchmark.command.json", command)
        self.reseal()
        self.assertIn("throughput_below_gate", self.issue_codes())

    def test_missing_transaction_type_and_tpmc_are_rejected(self) -> None:
        output = "\n".join(
            line
            for line in (self.bundle / "benchmark.stdout").read_text().splitlines()
            if "STOCK_LEVEL" not in line and not line.startswith("tpmC:")
        )
        (self.bundle / "benchmark.stdout").write_text(output + "\n")
        command = self.command("benchmark")
        command["stdout_sha256"] = tg_m1.sha256_file(self.bundle / "benchmark.stdout")
        self.write_json("benchmark.command.json", command)
        self.reseal()
        codes = self.issue_codes()
        self.assertIn("transaction_type_coverage", codes)
        self.assertIn("missing_tpmc", codes)

    def test_raw_error_summary_is_rejected(self) -> None:
        with (self.bundle / "benchmark.stdout").open("a") as output:
            output.write(
                "[Summary] PAYMENT_ERR - Takes(s): 300.0, Count: 1, 99th(ms): 10.0\n"
            )
        command = self.command("benchmark")
        command["stdout_sha256"] = tg_m1.sha256_file(self.bundle / "benchmark.stdout")
        self.write_json("benchmark.command.json", command)
        self.reseal()
        self.assertIn("workload_errors", self.issue_codes())

    def test_summary_cannot_exceed_server_transaction_counter(self) -> None:
        output = (self.bundle / "benchmark.stdout").read_text().replace(
            "[Summary] NEW_ORDER - Takes(s): 300.0, Count: 102, 99th(ms): 10.0",
            "[Summary] NEW_ORDER - Takes(s): 300.0, Count: 103, 99th(ms): 10.0",
        )
        (self.bundle / "benchmark.stdout").write_text(output)
        command = self.command("benchmark")
        command["stdout_sha256"] = tg_m1.sha256_file(self.bundle / "benchmark.stdout")
        self.write_json("benchmark.command.json", command)
        self.workload_results["benchmark"] = self.summary("benchmark")
        self.write_json("workload-results.json", self.workload_results)
        self.reseal()
        self.assertIn("transaction_counter_mismatch", self.issue_codes())

    def test_new_order_summary_accepts_one_lost_go_tpc_measurement(self) -> None:
        output = (self.bundle / "benchmark.stdout").read_text().replace(
            "[Summary] NEW_ORDER - Takes(s): 300.0, Count: 102, 99th(ms): 10.0",
            "[Summary] NEW_ORDER - Takes(s): 300.0, Count: 101, 99th(ms): 10.0",
        )
        (self.bundle / "benchmark.stdout").write_text(output)
        command = self.command("benchmark")
        command["stdout_sha256"] = tg_m1.sha256_file(self.bundle / "benchmark.stdout")
        self.write_json("benchmark.command.json", command)
        self.workload_results["benchmark"] = self.summary("benchmark")
        self.write_json("workload-results.json", self.workload_results)
        self.reseal()
        self.assertEqual(set(), self.issue_codes())

    def test_only_new_order_may_roll_back(self) -> None:
        self.counters["benchmark"]["transaction_rollbacks"]["payment"] = 1
        self.counters["benchmark"]["transaction_failures"]["rollback"] += 1
        self.counters["benchmark"]["proof_successes"]["cleanup"] += 1
        self.write_json("counter-evidence.json", self.counters)
        self.reseal()
        self.assertIn("unexpected_transaction_rollback", self.issue_codes())

    def test_new_order_summary_tail_accepts_one_thread_cohort(self) -> None:
        tail = tg_m1.MAX_TPCC_THREADS
        self.counters["benchmark"]["transaction_rollbacks"]["new-order"] += tail
        self.counters["benchmark"]["transaction_failures"]["rollback"] += tail
        self.counters["benchmark"]["proof_successes"]["cleanup"] += tail
        self.write_json("counter-evidence.json", self.counters)
        self.reseal()
        self.assertEqual(set(), self.issue_codes())

    def test_new_order_summary_tail_beyond_threads_is_rejected(self) -> None:
        tail = tg_m1.MAX_TPCC_THREADS + 1
        self.counters["benchmark"]["transaction_rollbacks"]["new-order"] += tail
        self.counters["benchmark"]["transaction_failures"]["rollback"] += tail
        self.counters["benchmark"]["proof_successes"]["cleanup"] += tail
        self.write_json("counter-evidence.json", self.counters)
        self.reseal()
        self.assertIn("transaction_counter_mismatch", self.issue_codes())

    def test_cleanup_proof_must_equal_new_order_rollbacks(self) -> None:
        self.counters["benchmark"]["proof_successes"]["cleanup"] -= 1
        self.write_json("counter-evidence.json", self.counters)
        self.reseal()
        self.assertIn("cleanup_counter_mismatch", self.issue_codes())

    def test_non_new_order_summary_tail_is_bounded_by_threads(self) -> None:
        self.counters["benchmark"]["transaction_successes"]["payment"] += (
            tg_m1.MAX_TPCC_THREADS + 1
        )
        self.write_json("counter-evidence.json", self.counters)
        self.reseal()
        self.assertIn("transaction_counter_mismatch", self.issue_codes())

    def test_transaction_and_statement_failures_are_rejected(self) -> None:
        self.counters["benchmark"]["transaction_failures"]["deadlock"] = 1
        self.counters["benchmark"]["statement_failures"]["deadlock"] = 1
        self.write_json("counter-evidence.json", self.counters)
        self.reseal()
        codes = self.issue_codes()
        self.assertIn("transaction_failure_counter", codes)
        self.assertIn("statement_failure_counter", codes)

    def test_plan_and_operator_counter_drift_is_rejected(self) -> None:
        self.counters["benchmark"]["plan_failures"]["invalid"] = 1
        self.counters["benchmark"]["plan_successes"] -= 1
        self.counters["benchmark"]["access_successes"] = 0
        self.counters["benchmark"]["lock_successes"] -= 1
        self.counters["benchmark"]["mutation_successes"] -= 1
        self.write_json("counter-evidence.json", self.counters)
        self.reseal()
        codes = self.issue_codes()
        self.assertIn("plan_failure_counter", codes)
        self.assertIn("local_plan_counter_mismatch", codes)
        self.assertIn("access_counter_mismatch", codes)
        self.assertIn("lock_counter_mismatch", codes)
        self.assertIn("mutation_counter_mismatch", codes)

    def test_access_counter_cannot_exceed_statement_count(self) -> None:
        self.counters["benchmark"]["access_successes"] = (
            self.counters["benchmark"]["statement_successes"] + 1
        )
        self.write_json("counter-evidence.json", self.counters)
        self.reseal()
        self.assertIn("access_counter_mismatch", self.issue_codes())

    def test_commit_and_proof_counter_drift_is_rejected(self) -> None:
        self.counters["benchmark"]["commits"]["one_pc"] -= 1
        self.counters["benchmark"]["u4_commits"]["one_pc"] -= 1
        self.counters["benchmark"]["proof_successes"]["locality"] -= 1
        self.write_json("counter-evidence.json", self.counters)
        self.reseal()
        codes = self.issue_codes()
        self.assertIn("commit_counter_mismatch", codes)
        self.assertIn("proof_counter_mismatch", codes)
        self.assertIn("apply_counter_mismatch", codes)

    def test_u4_two_pc_counter_is_rejected(self) -> None:
        self.counters["benchmark"]["u4_commits"]["two_pc"] = 1
        self.write_json("counter-evidence.json", self.counters)
        self.reseal()
        self.assertIn("u4_u7_commit_mismatch", self.issue_codes())

    def test_u7_two_pc_counter_is_rejected(self) -> None:
        self.counters["benchmark"]["commits"]["two_pc"] = 1
        self.counters["benchmark"]["u4_commits"]["two_pc"] = 1
        self.write_json("counter-evidence.json", self.counters)
        self.reseal()
        self.assertIn("successful_two_pc", self.issue_codes())

    def test_measurement_refill_is_rejected(self) -> None:
        self.counters["benchmark"]["pd_refills"]["timestamp"] = 1
        self.write_json("counter-evidence.json", self.counters)
        self.reseal()
        self.assertIn("pd_refill", self.issue_codes())

    def test_malformed_counter_epoch_fails_closed_without_validator_crash(self) -> None:
        self.counters["benchmark"] = []
        self.write_json("counter-evidence.json", self.counters)
        self.reseal()
        self.assertIn("invalid_counter_epoch", self.issue_codes())

    def test_locality_miss_is_rejected(self) -> None:
        self.counters["benchmark"]["local_path_misses"]["stale_epoch"] = 1
        self.write_json("counter-evidence.json", self.counters)
        self.reseal()
        self.assertIn("local_path_miss", self.issue_codes())

    def test_missing_local_hit_internal_rpc_and_residue_are_rejected(self) -> None:
        self.counters["benchmark"]["local_path_hits"] = 0
        self.counters["benchmark"]["internal_execution_rpcs"] = 1
        self.counters["benchmark"]["residue"]["sessions"] = 1
        self.write_json("counter-evidence.json", self.counters)
        self.reseal()
        codes = self.issue_codes()
        self.assertIn("missing_local_path_hits", codes)
        self.assertIn("non_raft_internal_rpc", codes)
        self.assertIn("runtime_residue", codes)

    def test_check_counter_and_u3_region_drift_are_rejected(self) -> None:
        self.counters["post_run_check"]["check_executions"][0] = 99
        self.counters["post_run_check"]["u3_ready_regions"] = 2
        self.write_json("counter-evidence.json", self.counters)
        self.reseal()
        codes = self.issue_codes()
        self.assertIn("check_counter_mismatch", codes)
        self.assertIn("u3_region_count_mismatch", codes)

    def test_postcheck_condition_11_counter_must_remain_zero(self) -> None:
        self.counters["post_run_check"]["check_executions"][10] = 100
        self.write_json("counter-evidence.json", self.counters)
        self.reseal()
        self.assertIn("check_counter_mismatch", self.issue_codes())

    def test_incomplete_check_is_rejected_from_raw_output(self) -> None:
        (self.bundle / "postcheck.stdout").write_text("Finished\n")
        command = self.command("postcheck")
        command["stdout_sha256"] = tg_m1.sha256_file(self.bundle / "postcheck.stdout")
        self.write_json("postcheck.command.json", command)
        self.reseal()
        self.assertIn("check_pair_count_mismatch", self.issue_codes())

    def test_check_summary_cannot_override_raw_output(self) -> None:
        checks = json.loads((self.bundle / "check-results.json").read_text())
        checks["pre_run"]["checked_pairs"] = 1199
        self.write_json("check-results.json", checks)
        self.reseal()
        self.assertIn("check_summary_mismatch", self.issue_codes())

    def test_split_region_is_rejected(self) -> None:
        inspection = json.loads((self.bundle / "inspection-before-restart.json").read_text())
        inspection["region"]["split_count"] = 1
        self.write_json("inspection-before-restart.json", inspection)
        self.reseal()
        self.assertIn("group_locality_mismatch", self.issue_codes())

    def test_post_workload_transaction_growth_is_enforced(self) -> None:
        inspection = json.loads((self.bundle / "inspection-before-restart.json").read_text())
        inspection["rows_by_table"]["history"] += 1
        inspection["keys"]["rows"] += 1
        inspection["keys"]["decoded"] += 1
        inspection["keys"]["total"] += 1
        self.write_json("inspection-before-restart.json", inspection)
        self.reseal()
        self.assertIn("post_workload_row_growth_mismatch", self.issue_codes())

    def test_post_workload_index_growth_is_enforced(self) -> None:
        inspection = json.loads((self.bundle / "inspection-before-restart.json").read_text())
        inspection["keys"]["secondary_indexes"] += 1
        inspection["keys"]["decoded"] += 1
        inspection["keys"]["total"] += 1
        self.write_json("inspection-before-restart.json", inspection)
        self.reseal()
        self.assertIn("post_workload_index_growth_mismatch", self.issue_codes())

    def test_prepare_inspection_is_required(self) -> None:
        (self.bundle / "inspection-after-prepare.json").unlink()
        self.reseal()
        self.assertIn("missing_required_artifact", self.issue_codes())

    def test_server_success_minimum_is_enforced(self) -> None:
        self.counters["benchmark"]["transaction_successes"]["delivery"] = 99
        self.write_json("counter-evidence.json", self.counters)
        self.reseal()
        self.assertIn("insufficient_transaction_successes", self.issue_codes())

    def test_preflight_port_and_topology_manifest_drift_are_rejected(self) -> None:
        preflight = json.loads((self.bundle / "preflight.json").read_text())
        preflight["candidate_ports"][0] += 1
        self.manifest["topology"] = copy.deepcopy(self.manifest["topology"])
        self.manifest["topology"]["tidb_count"] = 1
        self.write_json("preflight.json", preflight)
        self.write_json("run-manifest.json", self.manifest)
        self.reseal()
        codes = self.issue_codes()
        self.assertIn("preflight_port_mismatch", codes)
        self.assertIn("invalid_topology", codes)

    def test_cgroup_oom_delta_is_rejected(self) -> None:
        self.resources["cgroup"]["events_after"]["oom_kill"] += 1
        self.resources["cgroup"]["events_delta"]["oom_kill"] = 1
        self.write_json("resource-evidence.json", self.resources)
        self.reseal()
        self.assertIn("cgroup_oom_delta", self.issue_codes())

    def test_rss_limit_and_raw_telemetry_peak_are_enforced(self) -> None:
        self.resources["rss"]["increment_bytes"] = (
            self.config["gate_u7"]["process_rss_increment_limit_bytes"] + 1
        )
        self.resources["rss"]["stress_peak_bytes"] = (
            self.resources["rss"]["idle_bytes"] + self.resources["rss"]["increment_bytes"]
        )
        self.write_json("resource-evidence.json", self.resources)
        self.reseal()
        codes = self.issue_codes()
        self.assertIn("rss_increment_exceeded", codes)
        self.assertIn("rss_telemetry_peak_mismatch", codes)

    def test_resource_budget_capacity_and_stress_drift_are_rejected(self) -> None:
        self.resources["sql_retained_memory"]["budget_bytes"] += 1
        self.resources["capacity"]["admitted"] = False
        self.resources["stress"]["threads"] = 15
        self.write_json("resource-evidence.json", self.resources)
        self.reseal()
        codes = self.issue_codes()
        self.assertIn("invalid_sql_retained_memory", codes)
        self.assertIn("capacity_not_fresh", codes)
        self.assertIn("invalid_memory_stress", codes)

    def test_missing_telemetry_phase_is_rejected(self) -> None:
        self.telemetry = [
            sample for sample in self.telemetry if sample["phase"] != "benchmark"
        ]
        self.resources["telemetry_samples"] = len(self.telemetry)
        self.write_telemetry()
        self.write_json("resource-evidence.json", self.resources)
        self.reseal()
        self.assertIn("incomplete_resource_telemetry", self.issue_codes())

    def test_tidb_process_is_rejected(self) -> None:
        processes = json.loads((self.bundle / "processes-active.json").read_text())
        processes["processes"].append(self.process("tidb-server"))
        self.write_json("processes-active.json", processes)
        self.reseal()
        self.assertIn("prohibited_process", self.issue_codes())

    def test_cse_environment_drift_is_rejected(self) -> None:
        processes = json.loads((self.bundle / "processes-active.json").read_text())
        cse = next(
            process
            for process in processes["processes"]
            if process["command"] == "tikv-server"
        )
        cse["environment"] = {}
        self.write_json("processes-active.json", processes)
        self.reseal()
        self.assertIn("cse_environment_mismatch", self.issue_codes())

    def test_second_load_generator_is_rejected(self) -> None:
        processes = json.loads((self.bundle / "processes-benchmark.json").read_text())
        processes["processes"].append(self.process("go-tpc"))
        self.write_json("processes-benchmark.json", processes)
        self.reseal()
        self.assertIn("load_generator_count", self.issue_codes())

    def test_missing_topology_process_is_rejected(self) -> None:
        self.write_processes("processes-restarted.json", [self.process("pd-server")])
        self.reseal()
        self.assertIn("topology_process_count", self.issue_codes())

    def test_restart_pid_deadline_and_identity_are_enforced(self) -> None:
        self.restart["new_pid"] = self.restart["old_pid"]
        self.restart["recovery_seconds"] = 61.0
        self.restart["same_binary_sha256"] = False
        self.write_json("restart-manifest.json", self.restart)
        self.reseal()
        codes = self.issue_codes()
        self.assertIn("restart_pid_reused", codes)
        self.assertIn("restart_recovery_deadline", codes)
        self.assertIn("restart_identity_drift", codes)

    def test_lease_refresh_pid_reason_and_deadline_are_enforced(self) -> None:
        self.lease_refresh["new_pid"] = self.lease_refresh["old_pid"]
        self.lease_refresh["reason"] = "unspecified"
        self.lease_refresh["recovery_seconds"] = 61.0
        self.write_json("lease-refresh-manifest.json", self.lease_refresh)
        self.reseal()
        codes = self.issue_codes()
        self.assertIn("lease_refresh_incomplete", codes)
        self.assertIn("lease_refresh_pid_reused", codes)
        self.assertIn("lease_refresh_recovery_deadline", codes)

    def test_cleanup_residue_is_rejected(self) -> None:
        self.write_processes("processes-cleanup.json", [self.process("tikv-server")])
        self.reseal()
        self.assertIn("owned_process_residue", self.issue_codes())

    def test_cleanup_manifest_port_residue_is_rejected(self) -> None:
        self.cleanup["complete"] = False
        self.cleanup["ports_released"] = False
        self.cleanup["errors"] = ["port still owned"]
        self.write_json("cleanup-manifest.json", self.cleanup)
        self.reseal()
        self.assertIn("cleanup_incomplete", self.issue_codes())

    def test_source_tool_and_config_hash_drift_are_rejected(self) -> None:
        self.source["repositories"][0]["git_head"] = "0" * 40
        self.tools["cse_binary_sha256"] = "unknown"
        self.manifest["config_sha256"] = "0" * 64
        self.manifest["source_manifest_sha256"] = tg_m1.sha256_json(self.source)
        self.manifest["tool_pins_sha256"] = tg_m1.sha256_json(self.tools)
        self.write_json("source-manifest.json", self.source)
        self.write_json("tool-pins.json", self.tools)
        self.write_json("run-manifest.json", self.manifest)
        self.reseal()
        codes = self.issue_codes()
        self.assertIn("source_pin_mismatch", codes)
        self.assertIn("missing_binary_pin", codes)
        self.assertIn("config_hash_mismatch", codes)

    def test_missing_required_artifact_is_rejected(self) -> None:
        (self.bundle / "benchmark.stdout").unlink()
        self.reseal()
        self.assertIn("missing_required_artifact", self.issue_codes())

    def test_tampered_indexed_artifact_is_rejected(self) -> None:
        (self.bundle / "benchmark.stdout").write_text("tampered\n")
        self.assertIn("artifact_checksum_mismatch", self.issue_codes())

    def test_unindexed_artifact_is_rejected(self) -> None:
        (self.bundle / "late-artifact.txt").write_text("late\n")
        self.assertIn("unindexed_artifact", self.issue_codes())


if __name__ == "__main__":
    unittest.main()
