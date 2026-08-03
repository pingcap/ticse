#!/usr/bin/env python3
# Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

from __future__ import annotations

import copy
import hashlib
import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


SCRIPT_DIR = Path(__file__).resolve().parents[1]
HARNESS_DIR = SCRIPT_DIR / "web3"
SPEC = importlib.util.spec_from_file_location(
    "web3_harness", HARNESS_DIR / "web3_harness.py"
)
assert SPEC is not None and SPEC.loader is not None
web3_harness = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = web3_harness
SPEC.loader.exec_module(web3_harness)


class Web3ContractTest(unittest.TestCase):
    def setUp(self) -> None:
        self.contract = json.loads((HARNESS_DIR / "manifest.json").read_text())

    @staticmethod
    def issue_codes(issues: list[web3_harness.Issue]) -> set[str]:
        return {issue.code for issue in issues}

    def test_checked_in_contract_is_valid(self) -> None:
        self.assertEqual(
            [], web3_harness.validate_contract(self.contract, HARNESS_DIR)
        )

    def test_frozen_contract_rejects_binary_schema_and_limit_drift(self) -> None:
        changed = copy.deepcopy(self.contract)
        changed["binary"]["sha256"] = "0" * 64
        changed["schema"]["visible_columns"] = 49
        changed["schema"]["candidate_placement"]["region_count"] = 2
        changed["evidence_limits"]["maximum_summary_bytes"] *= 2

        codes = self.issue_codes(
            web3_harness.validate_contract(changed, HARNESS_DIR)
        )

        self.assertIn("contract.binary", codes)
        self.assertIn("contract.schema", codes)
        self.assertIn("contract.limit", codes)

    def test_frozen_contract_rejects_dataset_bound_expansion(self) -> None:
        changed = copy.deepcopy(self.contract)
        changed["dataset"]["maximum_manifest_bytes"] *= 2

        codes = self.issue_codes(
            web3_harness.validate_contract(changed, HARNESS_DIR)
        )

        self.assertIn("contract.limit", codes)

    def test_frozen_contract_rejects_runner_profile_drift(self) -> None:
        changed = copy.deepcopy(self.contract)
        changed["profile"]["parameter_cycle_length"] = 1
        changed["correctness"]["cross_topology"] = False

        codes = self.issue_codes(
            web3_harness.validate_contract(changed, HARNESS_DIR)
        )

        self.assertIn("contract.profile", codes)
        self.assertIn("contract.correctness", codes)

    def test_frozen_contract_rejects_reduced_source_inventory(self) -> None:
        changed = copy.deepcopy(self.contract)
        del changed["source"]["required_files"]["go.sum"]

        codes = self.issue_codes(
            web3_harness.validate_contract(changed, HARNESS_DIR)
        )

        self.assertIn("contract.source", codes)


class Web3EvidenceWriterTest(unittest.TestCase):
    def test_existing_evidence_is_never_replaced(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary) / "summary.json"
            web3_harness.atomic_write_json(output, {"generation": 1})
            first = output.read_bytes()

            with self.assertRaisesRegex(
                web3_harness.HarnessError, "already exists"
            ):
                web3_harness.atomic_write_json(output, {"generation": 2})

            self.assertEqual(first, output.read_bytes())


class Web3BoundedInputTest(unittest.TestCase):
    def test_invalid_encoding_and_excessive_nesting_fail_cleanly(self) -> None:
        values = {
            "invalid-utf8": b"\xff",
            "excessive-nesting": b"[" * 2_000 + b"]" * 2_000,
        }

        with tempfile.TemporaryDirectory() as temporary:
            for name, content in values.items():
                with self.subTest(name=name):
                    path = Path(temporary) / f"{name}.json"
                    path.write_bytes(content)
                    with self.assertRaisesRegex(
                        web3_harness.HarnessError, "not valid JSON"
                    ):
                        web3_harness.load_json_bounded(path, 16 * 1_024)


class Web3DatasetManifestTest(unittest.TestCase):
    def setUp(self) -> None:
        self.contract = json.loads((HARNESS_DIR / "manifest.json").read_text())

    def listing(self) -> dict[str, object]:
        expected_bytes = self.contract["dataset"]["expected_bytes"]
        contents = [
            {
                "Key": f"lake_export/web3_test_01/part-{index:05}.parquet",
                "Size": 1,
                "ETag": f'"{index:032x}"',
                "LastModified": "2026-08-02T00:00:00Z",
            }
            for index in range(302)
        ]
        contents.append(
            {
                "Key": "lake_export/web3_test_01/part-00302.parquet",
                "Size": expected_bytes - 302,
                "ChecksumSHA256": "a" * 44,
            }
        )
        return {"IsTruncated": False, "Contents": contents}

    @staticmethod
    def issue_codes(issues: list[web3_harness.Issue]) -> set[str]:
        return {issue.code for issue in issues}

    def test_complete_listing_produces_only_sanitized_fields(self) -> None:
        manifest, issues = web3_harness.sanitize_dataset_listing(
            self.contract, self.listing()
        )

        self.assertEqual([], issues)
        assert manifest is not None
        self.assertEqual(303, manifest["object_count"])
        self.assertEqual(21_250_837_292, manifest["total_bytes"])
        self.assertEqual(
            {"integrity", "key", "size"}, set(manifest["objects"][0])
        )

    def test_listing_requires_explicit_non_truncated_state(self) -> None:
        listing = self.listing()
        del listing["IsTruncated"]

        manifest, issues = web3_harness.sanitize_dataset_listing(
            self.contract, listing
        )

        self.assertIsNone(manifest)
        self.assertIn("dataset.truncated", self.issue_codes(issues))

    def test_listing_rejects_truncation_duplicates_and_shape_drift(self) -> None:
        mutations = {
            "truncated": ("dataset.truncated", lambda value: value.update(IsTruncated=True)),
            "duplicate": (
                "dataset.duplicate",
                lambda value: value["Contents"][-1].update(
                    Key=value["Contents"][0]["Key"]
                ),
            ),
            "wrong-count": (
                "dataset.object_count",
                lambda value: value["Contents"].pop(),
            ),
            "wrong-bytes": (
                "dataset.total_bytes",
                lambda value: value["Contents"][-1].update(
                    Size=value["Contents"][-1]["Size"] + 1
                ),
            ),
            "secret-field": (
                "security.secret_field",
                lambda value: value.update(session_token="forbidden"),
            ),
        }

        for name, (expected_code, mutate) in mutations.items():
            with self.subTest(name=name):
                listing = self.listing()
                mutate(listing)
                manifest, issues = web3_harness.sanitize_dataset_listing(
                    self.contract, listing
                )
                self.assertIsNone(manifest)
                self.assertIn(expected_code, self.issue_codes(issues))

    def test_listing_rejects_prefix_relative_path_traversal(self) -> None:
        listing = self.listing()
        listing["Contents"][0]["Key"] = (
            "lake_export/web3_test_01/../outside-prefix.parquet"
        )

        manifest, issues = web3_harness.sanitize_dataset_listing(
            self.contract, listing
        )

        self.assertIsNone(manifest)
        self.assertIn("dataset.key", self.issue_codes(issues))


class Web3SourceVerificationTest(unittest.TestCase):
    def setUp(self) -> None:
        self.contract = json.loads((HARNESS_DIR / "manifest.json").read_text())

    @staticmethod
    def run_git(root: Path, *arguments: str) -> str:
        result = subprocess.run(
            ["git", *arguments],
            cwd=root,
            check=True,
            capture_output=True,
            text=True,
        )
        return result.stdout.strip()

    def test_clean_pinned_source_and_binary_are_verified(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary) / "source"
            root.mkdir()
            query_path = root / self.contract["source"]["query_source"]
            query_path.parent.mkdir(parents=True)
            query_path.write_text(
                "\n\n".join(
                    f'const {template["constant"]} = `{template["sql"]}`'
                    for template in self.contract["source"]["query_templates"].values()
                )
                + "\n"
            )
            for pool_name, pool in self.contract["source"]["parameter_pools"].items():
                pool_path = root / pool["path"]
                pool_path.parent.mkdir(parents=True, exist_ok=True)
                offset = 0 if pool_name == "token" else 1_000
                pool_path.write_text(
                    "".join(f"0x{offset + index:040x}\n" for index in range(200))
                )
            for relative in ("cmd/web3lake/main_test.go", "go.mod", "go.sum"):
                path = root / relative
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(f"fixture for {relative}\n")

            binary = Path(temporary) / "web3lake-linux-amd64"
            binary.write_bytes(b"reproducible web3 fixture\n")

            self.run_git(root, "init", "--quiet")
            self.run_git(root, "add", ".")
            self.run_git(
                root,
                "-c",
                "user.name=Web3 Harness",
                "-c",
                "user.email=web3-harness@example.invalid",
                "commit",
                "--quiet",
                "-m",
                "fixture",
            )

            contract = copy.deepcopy(self.contract)
            contract["source"]["commit"] = self.run_git(root, "rev-parse", "HEAD")
            contract["source"]["required_files"] = {
                relative: hashlib.sha256((root / relative).read_bytes()).hexdigest()
                for relative in contract["source"]["required_files"]
            }
            contract["binary"]["sha256"] = hashlib.sha256(
                binary.read_bytes()
            ).hexdigest()

            result = web3_harness.verify_source(contract, root, binary)

        self.assertTrue(result["passed"])
        self.assertEqual([], result["issues"])


class Web3QualificationTest(unittest.TestCase):
    DATASET_HASH = "d" * 64
    RAW_HASH = "e" * 64

    def setUp(self) -> None:
        self.contract = json.loads((HARNESS_DIR / "manifest.json").read_text())

    def make_run(self, role: str, query: str) -> dict[str, object]:
        p99 = 10.0 if role == "baseline" else 5.0
        qps = 100.0 if role == "baseline" else 1_000.0
        successful_requests = 60_000 if role == "baseline" else 600_000
        lookups = 1_000_000
        candidate = role == "candidate"
        return {
            "schema_version": "1.0",
            "kind": "web3-run-evidence",
            "role": role,
            "query": query,
            "contract_sha256": web3_harness.sha256_json(self.contract),
            "dataset_manifest_sha256": self.DATASET_HASH,
            "schema_contract_sha256": self.contract["schema"]["contract_sha256"],
            "parameter_stream_sha256": "f" * 64,
            "raw_evidence_sha256": self.RAW_HASH,
            "profile": {
                key: self.contract["profile"][key]
                for key in (
                    "driver",
                    "client_entry",
                    "database",
                    "projection",
                    "platform_id",
                    "limit",
                    "concurrency",
                    "seed",
                    "warmup_per_worker",
                    "duration_seconds",
                    "query_timeout_seconds",
                )
            }
            | {"query": query, "table": self.contract["schema"]["table"]},
            "client_result": {
                "query": query,
                "table": self.contract["schema"]["table"],
                "driver": "mysql",
                "projection": "all",
                "fixed_parameter": False,
                "concurrency": 16,
                "warmup_per_worker": 20,
                "statement_mode": "prepared-per-connection",
                "parameter_stream_sha256": "f" * 64,
                "parameter_pool_count": 200,
                "parameter_cycle_length": 4_096,
                "duration_seconds": 600.0,
                "successful_requests": successful_requests,
                "errors": 0,
                "rows_read": 1_000_000,
                "qps": qps,
                "latency_ms": {
                    "min": 1.0,
                    "p50": 2.0,
                    "p90": 3.0,
                    "p95": 4.0,
                    "p99": p99,
                    "max": p99 + 2.0,
                    "mean": 2.5,
                },
            },
            "locality": {
                "index_entries_scanned": 1_200_000,
                "table_rows_looked_up": lookups,
                "rows_returned": 1_000_000,
                "local_cache_hits": lookups if candidate else 0,
                "local_cache_misses": 0 if candidate else lookups,
                "participants": 1,
                "regions_contacted": 1 if candidate else 100,
                "execution_rpcs": 0 if candidate else 100,
                "remote_row_lookup_rpcs": 0 if candidate else 100,
                "remote_execution_fallbacks": 0,
                "retries": 0,
            },
            "health_before": self.health(role),
            "health_after": self.health(role),
            "process_evidence": {
                "sql_process_count": 3,
                "cpu_profile_count": 3,
                "rss_sample_count": 120,
                "reconnects": 0,
                "cpu_profile_sha256": ["a" * 64, "b" * 64, "c" * 64],
            },
        }

    def health(self, role: str) -> dict[str, object]:
        topology = self.contract["topologies"][role]
        return {
            "all_stores_up": True,
            "missing_peers": 0,
            "down_peers": 0,
            "pending_peers": 0,
            "unresolved_operators": 0,
            "store_count": topology["tikv_count"] + topology["cse_count"],
        }

    def make_correctness(self, query: str) -> dict[str, object]:
        return {
            "schema_version": "1.0",
            "kind": "web3-cross-topology-correctness",
            "contract_sha256": web3_harness.sha256_json(self.contract),
            "query": query,
            "seed": 20_260_803,
            "cross_topology": True,
            "left_driver": "mysql",
            "right_driver": "mysql",
            "projection": "all",
            "fixed_parameter": False,
            "concurrency": 16,
            "warmup_per_worker": 20,
            "statement_mode": "prepared-per-connection",
            "parameter_pool_count": 200,
            "parameter_cycle_length": 4_096,
            "dataset_manifest_sha256": self.DATASET_HASH,
            "iterations": 320,
            "matches": 320,
            "mismatches": 0,
            "errors": 0,
            "parameter_stream_sha256": "f" * 64,
            "baseline_ordered_rows_sha256": "1" * 64,
            "candidate_ordered_rows_sha256": "1" * 64,
            "full_ordered_rows": True,
            "values_equal": True,
            "types_equal": True,
            "nulls_equal": True,
            "collation_equal": True,
            "errors_equal": True,
            "raw_evidence_sha256": self.RAW_HASH,
        }

    def qualification_inputs(
        self,
    ) -> tuple[dict[tuple[str, str], object], dict[str, object]]:
        runs = {
            (role, query): self.make_run(role, query)
            for role in ("baseline", "candidate")
            for query in web3_harness.REQUIRED_QUERIES
        }
        correctness = {
            query: self.make_correctness(query)
            for query in web3_harness.REQUIRED_QUERIES
        }
        return runs, correctness

    @staticmethod
    def issue_codes(result: dict[str, object]) -> set[str]:
        return {issue["code"] for issue in result["issues"]}

    def qualify(
        self,
        runs: dict[tuple[str, str], object],
        correctness: dict[str, object],
    ) -> dict[str, object]:
        return web3_harness.qualify(self.contract, runs, correctness)

    def test_valid_matched_evidence_passes(self) -> None:
        runs, correctness = self.qualification_inputs()

        result = self.qualify(runs, correctness)

        self.assertTrue(result["passed"])
        self.assertEqual(10.0, result["comparisons"]["q1"]["qps_multiple"])
        self.assertEqual([], result["issues"])

    def test_each_primary_query_requires_ten_x_qps(self) -> None:
        runs, correctness = self.qualification_inputs()
        runs[("candidate", "q2")]["client_result"]["qps"] = 999.0

        result = self.qualify(runs, correctness)

        self.assertFalse(result["passed"])
        self.assertIn("gate.qps", self.issue_codes(result))

    def test_each_primary_query_rejects_p99_regression(self) -> None:
        runs, correctness = self.qualification_inputs()
        runs[("candidate", "q1")]["client_result"]["latency_ms"]["p99"] = 10.01

        result = self.qualify(runs, correctness)

        self.assertFalse(result["passed"])
        self.assertIn("gate.p99", self.issue_codes(result))

    def test_candidate_rejects_remote_lookup_and_execution_fallback(self) -> None:
        runs, correctness = self.qualification_inputs()
        locality = runs[("candidate", "q1")]["locality"]
        locality["remote_row_lookup_rpcs"] = 1
        locality["remote_execution_fallbacks"] = 1

        result = self.qualify(runs, correctness)

        self.assertFalse(result["passed"])
        self.assertIn("run.remote_lookup", self.issue_codes(result))
        self.assertIn("run.remote_fallback", self.issue_codes(result))

    def test_missing_profile_rss_and_health_evidence_are_rejected(self) -> None:
        mutations = {
            "profile": lambda run: run["process_evidence"].update(
                cpu_profile_count=2, cpu_profile_sha256=["a" * 64, "b" * 64]
            ),
            "rss": lambda run: run["process_evidence"].update(rss_sample_count=0),
            "health": lambda run: run.update(health_after=None),
        }
        expected = {
            "profile": "run.profile",
            "rss": "run.rss",
            "health": "run.health",
        }

        for name, mutate in mutations.items():
            with self.subTest(name=name):
                runs, correctness = self.qualification_inputs()
                mutate(runs[("candidate", "q1")])
                result = self.qualify(runs, correctness)
                self.assertFalse(result["passed"])
                self.assertIn(expected[name], self.issue_codes(result))

    def test_secret_shaped_evidence_fields_are_rejected(self) -> None:
        runs, correctness = self.qualification_inputs()
        runs[("baseline", "q1")]["process_evidence"]["access_key_id"] = (
            "forbidden"
        )

        result = self.qualify(runs, correctness)

        self.assertFalse(result["passed"])
        self.assertIn("security.secret_field", self.issue_codes(result))

    def test_forged_pass_flags_and_ratios_are_ignored(self) -> None:
        runs, correctness = self.qualification_inputs()
        candidate = runs[("candidate", "q1")]
        candidate["client_result"]["qps"] = 500.0
        candidate["passed"] = True
        candidate["qps_multiple"] = 100.0
        correctness["q1"]["passed"] = True

        result = self.qualify(runs, correctness)

        self.assertFalse(result["passed"])
        self.assertEqual(5.0, result["comparisons"]["q1"]["qps_multiple"])
        self.assertIn("gate.qps", self.issue_codes(result))

    def test_all_query_runs_share_one_dataset_manifest(self) -> None:
        runs, correctness = self.qualification_inputs()
        for role in ("baseline", "candidate"):
            runs[(role, "q2")]["dataset_manifest_sha256"] = "c" * 64
        correctness["q2"]["dataset_manifest_sha256"] = "c" * 64

        result = self.qualify(runs, correctness)

        self.assertFalse(result["passed"])
        self.assertIn("match.dataset", self.issue_codes(result))

    def test_qps_must_match_successful_requests_and_duration(self) -> None:
        runs, correctness = self.qualification_inputs()
        runs[("candidate", "q1")]["client_result"]["successful_requests"] = 60_000

        result = self.qualify(runs, correctness)

        self.assertFalse(result["passed"])
        self.assertIn("run.qps_consistency", self.issue_codes(result))

    def test_latency_and_locality_counters_must_be_internally_consistent(self) -> None:
        mutations = {
            "latency-order": (
                "run.latency_order",
                lambda run: run["client_result"]["latency_ms"].update(p95=11.0),
            ),
            "cache-coverage": (
                "run.cache",
                lambda run: run["locality"].update(local_cache_hits=1_000_001),
            ),
            "lookup-order": (
                "run.locality_consistency",
                lambda run: run["locality"].update(table_rows_looked_up=999_999),
            ),
            "counter-bound": (
                "run.locality",
                lambda run: run["locality"].update(
                    index_entries_scanned=1 << 63
                ),
            ),
        }

        for name, (expected_code, mutate) in mutations.items():
            with self.subTest(name=name):
                runs, correctness = self.qualification_inputs()
                mutate(runs[("candidate", "q1")])
                result = self.qualify(runs, correctness)
                self.assertFalse(result["passed"])
                self.assertIn(expected_code, self.issue_codes(result))

    def test_measurement_and_correctness_parameter_streams_must_match(self) -> None:
        runs, correctness = self.qualification_inputs()
        runs[("candidate", "q1")]["parameter_stream_sha256"] = "2" * 64

        result = self.qualify(runs, correctness)

        self.assertFalse(result["passed"])
        self.assertIn("match.parameters", self.issue_codes(result))

    def test_client_and_correctness_shortcut_profiles_are_rejected(self) -> None:
        mutations = {
            "fixed-parameter": (
                "run.client",
                lambda runs, correctness: runs[("candidate", "q1")][
                    "client_result"
                ].update(fixed_parameter=True),
            ),
            "reduced-projection": (
                "run.client",
                lambda runs, correctness: runs[("candidate", "q1")][
                    "client_result"
                ].update(projection="keys"),
            ),
            "wrong-driver": (
                "run.client",
                lambda runs, correctness: runs[("candidate", "q1")][
                    "client_result"
                ].update(driver="lake"),
            ),
            "reduced-parameter-pool": (
                "run.client",
                lambda runs, correctness: runs[("candidate", "q1")][
                    "client_result"
                ].update(parameter_pool_count=1),
            ),
            "changed-cycle": (
                "run.client",
                lambda runs, correctness: runs[("candidate", "q1")][
                    "client_result"
                ].update(parameter_cycle_length=1),
            ),
            "non-cross-topology-correctness": (
                "correctness.profile",
                lambda runs, correctness: correctness["q1"].update(
                    cross_topology=False
                ),
            ),
            "unprepared-correctness": (
                "correctness.profile",
                lambda runs, correctness: correctness["q1"].update(
                    statement_mode="direct"
                ),
            ),
        }

        for name, (expected_code, mutate) in mutations.items():
            with self.subTest(name=name):
                runs, correctness = self.qualification_inputs()
                mutate(runs, correctness)
                result = self.qualify(runs, correctness)
                self.assertFalse(result["passed"])
                self.assertIn(expected_code, self.issue_codes(result))

    def test_each_run_requires_a_protected_raw_evidence_hash(self) -> None:
        runs, correctness = self.qualification_inputs()
        del runs[("baseline", "q1")]["raw_evidence_sha256"]

        result = self.qualify(runs, correctness)

        self.assertFalse(result["passed"])
        self.assertIn("run.raw", self.issue_codes(result))

    def test_correctness_requires_complete_parameter_and_row_digests(self) -> None:
        mutations = {
            "incomplete-matches": (
                "correctness.matches",
                lambda evidence: evidence.update(matches=319),
            ),
            "missing-parameter-stream": (
                "correctness.parameters",
                lambda evidence: evidence.pop("parameter_stream_sha256"),
            ),
            "different-ordered-rows": (
                "correctness.digest",
                lambda evidence: evidence.update(
                    candidate_ordered_rows_sha256="2" * 64
                ),
            ),
        }

        for name, (expected_code, mutate) in mutations.items():
            with self.subTest(name=name):
                runs, correctness = self.qualification_inputs()
                mutate(correctness["q1"])
                result = self.qualify(runs, correctness)
                self.assertFalse(result["passed"])
                self.assertIn(expected_code, self.issue_codes(result))


if __name__ == "__main__":
    unittest.main()
