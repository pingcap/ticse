from __future__ import annotations

import ast
import re
import subprocess
import unittest
from pathlib import Path

ROOT = Path(__file__).parent.parent
REPO_ROOT = ROOT.parent.parent
GENERATOR = REPO_ROOT / "scripts" / "gen-tikv-details-dashboard"
DETAILS_SOURCE = ROOT / "tikv_details.dashboard.py"
DETAILS_JSON = ROOT / "tikv_details.json"
SERVERLESS_DETAILS_JSON = ROOT / "tikv_details_serverless.json"
SERVERLESS_WORKER_JSON = ROOT / "tikv_worker_serverless.json"


def jq(filter_expression: str, *paths: Path) -> str:
    result = subprocess.run(
        ["jq", "-s", "-e", filter_expression, *(str(path) for path in paths)],
        check=True,
        capture_output=True,
        text=True,
    )
    return result.stdout.strip()


def setUpModule() -> None:
    for output in (SERVERLESS_DETAILS_JSON, SERVERLESS_WORKER_JSON):
        output.unlink(missing_ok=True)
    _ = subprocess.run(
        [str(GENERATOR)],
        check=True,
        cwd=REPO_ROOT,
    )


class DashboardContractsTest(unittest.TestCase):
    def test_thread_cpu_pair_selectors_use_sanitized_thread_names(self):
        source = ast.parse(DETAILS_SOURCE.read_text(encoding="utf-8"))
        selectors: list[str] = []
        for node in ast.walk(source):
            if not (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Name)
                and node.func.id == "thread_cpu_panel_pair"
            ):
                continue
            for keyword in node.keywords:
                if (
                    keyword.arg == "label_selector"
                    and isinstance(keyword.value, ast.Constant)
                    and isinstance(keyword.value.value, str)
                ):
                    selectors.append(keyword.value.value)

        self.assertTrue(selectors)
        selectors_without_character_classes = [
            re.sub(r"\[[^]]*\]", "", selector) for selector in selectors
        ]
        self.assertFalse(
            [
                selector
                for selector in selectors_without_character_classes
                if "-" in selector
            ]
        )

    def test_ia_panels_are_in_a_standalone_row(self):
        for path in (DETAILS_JSON, SERVERLESS_DETAILS_JSON):
            with self.subTest(path=path.name):
                self.assertEqual(
                    jq(
                        """.[0] | ([.panels[].title] | index("IA") != null) and
                        ([.panels[] | select(.title == "Kv Engine") |
                        .panels[].title] | all(startswith("IA ") | not))""",
                        path,
                    ),
                    "true",
                )

    def test_details_ia_row_follows_kv_engine_compaction(self):
        for path in (DETAILS_JSON, SERVERLESS_DETAILS_JSON):
            with self.subTest(path=path.name):
                self.assertEqual(
                    jq(
                        """.[0] | [.panels[].title] as $titles |
                        ($titles | index("Kv Engine - Compaction")) as $index |
                        $titles[$index + 1] == "IA"
                        """,
                        path,
                    ),
                    "true",
                )

    def test_serverless_ia_and_cluster_resources_select_tikv_container(self):
        self.assertEqual(
            jq(
                """.[0] | ([.panels[] | select(.title == "IA") |
                .panels[].targets[]?.expr] | length > 0 and all(contains("container=\\\"tikv\\\"")))
                and ([.panels[] | select(.title == "Cluster") | .panels[] |
                select(.title == "CPU" or .title == "Memory" or
                .title == "Uptime") | .targets[].expr] | length > 0 and
                all(contains("container=\\\"tikv\\\"") and
                (contains("job=") | not)))""",
                SERVERLESS_DETAILS_JSON,
            ),
            "true",
        )

    def test_serverless_worker_dashboard_owns_worker_rows_and_configuration(self):
        self.assertEqual(
            jq(
                """.[0] as $details | .[1] as $worker |
                ($worker.__inputs == $details.__inputs) and
                ([$worker.panels[].title] == ["Cloud Worker Service",
                "Cloud Worker - Native BR", "Cloud Worker - Schema Manager", "IA",
                "Thread CPU"]) and
                ([$details.panels[].title] |
                index("Cloud Worker Service") == null and
                index("Cloud Worker - Native BR") == null and
                index("Cloud Worker - Schema Manager") == null)""",
                SERVERLESS_DETAILS_JSON,
                SERVERLESS_WORKER_JSON,
            ),
            "true",
        )

    def test_serverless_worker_dashboard_shows_worker_thread_cpu(self):
        self.assertEqual(
            jq(
                """.[0] | [.panels[] | select(.title == "Thread CPU") |
                .panels[].targets[]?.expr] as $expressions |
                ($expressions | length == 2) and
                any($expressions[]; contains("tikv_worker_thread_cpu_seconds_total")) and
                any($expressions[];
                contains("tikv_worker_thread_cpu_detail_seconds_total")) and
                all($expressions[];
                contains("instance=~\\\"${worker_instance:regex}\\\"") and
                contains("container=~\\\"tikv-worker|cop-worker\\\""))""",
                SERVERLESS_WORKER_JSON,
            ),
            "true",
        )

    def test_serverless_worker_dashboard_uses_only_worker_instance_variable(self):
        self.assertEqual(
            jq(
                """.[0] | ([.templating.list[].name] |
                index("instance") == null and index("worker_instance") != null) and
                ([.panels[].panels[].targets[]?.expr] |
                length > 0 and all(
                (contains("${worker_instance:regex}") or contains("$worker_instance")) and
                (contains("${instance:regex}") | not)))""",
                SERVERLESS_WORKER_JSON,
            ),
            "true",
        )

    def test_serverless_native_br_targets_select_worker_instances(self):
        self.assertEqual(
            jq(
                """.[0] | [.panels[] | select(.title == "Cloud Worker - Native BR") |
                .panels[].targets[]?.expr] | length > 0 and
                all(contains("instance=~\\\"${worker_instance:regex}\\\""))""",
                SERVERLESS_WORKER_JSON,
            ),
            "true",
        )

    def test_serverless_remote_compaction_selects_worker_instances(self):
        self.assertEqual(
            jq(
                """.[0] | [.panels[] | select(.title == "Kv Engine - Compaction") |
                .panels[] | select(.title ==
                "Remote Compaction Exceed Memory Limit Rate") | .targets[].expr] |
                length == 1 and
                all(contains("instance=~\\\"${worker_instance:regex}\\\""))""",
                SERVERLESS_DETAILS_JSON,
            ),
            "true",
        )

    def test_cold_region_row_follows_serverless_resource_control(self):
        self.assertEqual(
            jq(
                '.[0] | [.panels[].title] | index("Cold Region") == null',
                DETAILS_JSON,
            ),
            "true",
        )
        self.assertEqual(
            jq(
                """.[0] | [.panels[].title] as $titles |
                ($titles | index("Resource Control (Serverless)")) as $index |
                ($titles[$index + 1] == "Cold Region") and
                ($titles[$index + 2] == "Status Server") and
                ([.panels[] | select(.title == "Cold Region") |
                .panels[].targets[]?.expr] as $expressions |
                ($expressions | length == 4) and
                any($expressions[]; contains("rfstore_cold_regions_count")) and
                any($expressions[]; contains("rfstore_cold_region_state_transitions_total")) and
                any($expressions[]; contains("rfstore_cold_leader_probe_pending_count")) and
                any($expressions[]; contains("rfstore_cold_campaign_events_total")))""",
                SERVERLESS_DETAILS_JSON,
            ),
            "true",
        )

    def test_serverless_worker_prefetch_panel_follows_duration(self):
        self.assertEqual(
            jq(
                """.[0] | ([.panels[] | select(.title == "IA") |
                .panels[].targets[]?.expr] | length > 0 and
                all(contains("container=~\\\"tikv-worker|cop-worker\\\""))) and
                ([.panels[] | select(.title == "IA") | .panels[].title] |
                index("Cop Worker IA Prefetch Cache Hit") == null) and
                ([.panels[] | select(.title == "Cloud Worker Service") |
                .panels[].title] |
                index("Cop Worker IA Prefetch Cache Hit") ==
                (index("TiKV/Cop Worker Duration (P99)") + 1)) and
                ([.panels[] | select(.title == "Cloud Worker Service") |
                .panels[] | select(.title == "Cop Worker IA Prefetch Cache Hit") |
                .targets[].expr] | length > 0 and
                all(contains("container=\\\"cop-worker\\\"") and
                contains("instance=~\\\"$worker_instance\\\"")))""",
                SERVERLESS_WORKER_JSON,
            ),
            "true",
        )

    def test_serverless_worker_resource_panels_use_container_limits(self):
        self.assertEqual(
            jq(
                """.[0] | [.panels[] | select(.title == "Cloud Worker Service") |
                .panels[] | select(.title == "Copr Worker CPU" or
                .title == "Copr Worker Memory" or .title == "TiKV Worker CPU" or
                .title == "TiKV Worker Memory")] as $resource_panels |
                ([$resource_panels[] | select(.title | endswith("CPU")) |
                .targets[] | select(.legendFormat == "quota-{{instance}}" or
                .legendFormat == "max-quota" or .legendFormat == "min-quota") |
                .expr] | length == 6 and all(contains("container_spec_cpu_quota") and
                contains("container_spec_cpu_period") and contains(" / "))) and
                ([$resource_panels[] | select(.title | endswith("Memory")) |
                .targets[] | select(.legendFormat == "quota-{{instance}}" or
                .legendFormat == "max-quota" or .legendFormat == "min-quota") |
                .expr] | length == 6 and
                all(contains("container_spec_memory_limit_bytes") and
                contains(" > 0"))) and
                ([$resource_panels[] | select(.title | startswith("Copr Worker ")) |
                .targets[].expr] | all(contains("container=\\\"cop-worker\\\"") and
                (contains("job=") | not))) and
                ([$resource_panels[] | select(.title | startswith("TiKV Worker ")) |
                .targets[].expr] | all(contains("container=\\\"tikv-worker\\\"") and
                (contains("job=") | not))) and
                ([$resource_panels[].targets[].expr] |
                all(contains("tikv_server_cpu_cores_quota") | not) and
                all(contains("tikv_server_memory_quota_bytes") | not))""",
                SERVERLESS_WORKER_JSON,
            ),
            "true",
        )

    def test_worker_quota_targets_use_process_selectors(self):
        self.assertEqual(
            jq(
                """.[0] | [.panels[] | select(.title == "Cloud Worker Service") |
                .panels[] | select(.title == "Copr Worker CPU" or
                .title == "Copr Worker Memory") | .targets[] |
                select(.legendFormat == "quota-{{instance}}" or
                .legendFormat == "max-quota" or .legendFormat == "min-quota") |
                .expr] as $copr_quotas |
                [.panels[] | select(.title == "Cloud Worker Service") |
                .panels[] | select(.title == "TiKV Worker CPU" or
                .title == "TiKV Worker Memory") | .targets[] |
                select(.legendFormat == "quota-{{instance}}" or
                .legendFormat == "max-quota" or .legendFormat == "min-quota") |
                .expr] as $tikv_quotas |
                ($copr_quotas | length == 6 and
                all(contains("job=~\\\"coprocessor-worker\\\"") and
                (contains("container=") | not))) and
                ($tikv_quotas | length == 6 and
                all(contains("job=~\\\"tikv-worker\\\"") and
                (contains("container=") | not)))""",
                DETAILS_JSON,
            ),
            "true",
        )


if __name__ == "__main__":
    _ = unittest.main()
