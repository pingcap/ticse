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

import json
import unittest
from pathlib import Path

DETAILS_JSON = Path(__file__).resolve().parents[1] / "tikv_details.json"


def find_row(dashboard, title):
    (row,) = (panel for panel in dashboard["panels"] if panel["title"] == title)
    return row


find_graph_panel = find_row


def target_expressions(panel):
    return [target["expr"] for target in panel["targets"]]


class DashboardContractsTest(unittest.TestCase):
    def test_compaction_scheduler_gauges_use_store_selectors_and_grouping(self):
        expected = (
            (
                "Pending Compaction Tasks",
                "tikv_server_pending_tasks",
                "sum",
                "",
                "short",
                "pending",
            ),
            (
                "Oldest Pending Compaction Age",
                "tikv_server_pending_tasks_oldest_age_seconds",
                "max",
                "",
                "s",
                "oldest",
            ),
            (
                "Running Compaction Tasks",
                "tikv_server_running_tasks",
                "sum",
                "location, ",
                "short",
                "{{location}}",
            ),
        )
        row = find_row(json.loads(DETAILS_JSON.read_text()), "Kv Engine - Compaction")
        self.assertEqual(
            [panel["title"] for panel in row["panels"][-3:]],
            [title for title, *_ in expected],
        )
        for title, metric, aggregation, grouping, unit, legend in expected:
            with self.subTest(panel=title):
                panel = find_graph_panel(row, title)
                (expr,) = target_expressions(panel)
                self.assertTrue(expr.startswith(f"{aggregation}(("))
                self.assertIn(f"\n    {metric}\n", expr)
                self.assertIn('workload_type="compaction"', expr)
                self.assertIn('instance=~"${instance:regex}"', expr)
                self.assertNotIn("worker_instance", expr)
                self.assertIn(f"by ({grouping}$additional_groupby)", expr)
                self.assertNotIn("vector(0)", expr)
                self.assertEqual(
                    panel["targets"][0]["legendFormat"],
                    legend + " {{$additional_groupby}}",
                )
                self.assertEqual(panel["yaxes"][0]["format"], unit)
                self.assertEqual(panel["nullPointMode"], "null")
                self.assertFalse(panel["legend"]["hideZero"])
                self.assertIn('k8s_cluster="$k8s_cluster"', expr)
                self.assertIn('tidb_cluster="$tidb_cluster"', expr)

    def test_raft_io_fairness_keeps_store_and_tenant_populations_separate(self):
        tenant_panels = (
            "Keyspace Charged Throughput",
            "Keyspace Pending Units",
            "Keyspace IO Queue Wait",
            "Keyspace Shared Persist Duration",
            "Barrier Blocked Entry Ratio",
            "Barrier Wait Duration",
        )
        store_panels = (
            "Fairness Mode",
            "Queued Work",
            "Active Keyspaces",
            "Barrier Selections by Reason",
            "MVCC Bytes Carried by Barriers",
            "Persistence Unit Size",
            "Persist Batch Size",
        )
        dashboard = json.loads(DETAILS_JSON.read_text())
        row = find_row(dashboard, "Raft IO Keyspace Fairness")
        self.assertEqual(len(row["panels"]), len(tenant_panels) + len(store_panels))
        for title in tenant_panels:
            for expression in target_expressions(find_graph_panel(row, title)):
                self.assertIn('keyspace_id=~"$keyspace_id"', expression)
                self.assertRegex(expression, r"by \(instance,\s*keyspace_id[,)]")
                self.assertIn('instance=~"${instance:regex}"', expression)
                self.assertNotIn("$worker_instance", expression)
                self.assertNotIn("${worker_instance", expression)
        for title in store_panels:
            for expression in target_expressions(find_graph_panel(row, title)):
                self.assertNotIn("$keyspace_id", expression)
                self.assertIn("instance", expression)
        # Gauge snapshots must not turn into rates or manufacture zeroes
        # for disabled/older stores. FIFO queue and persist latency remains visible.
        for title in (
            "Fairness Mode",
            "Queued Work",
            "Active Keyspaces",
            "Keyspace Pending Units",
        ):
            for expression in target_expressions(find_graph_panel(row, title)):
                self.assertNotIn("rate(", expression)
        for title in ("Keyspace IO Queue Wait", "Keyspace Shared Persist Duration"):
            for expression in target_expressions(find_graph_panel(row, title)):
                self.assertNotIn("rfstore_io_fair_enabled", expression)
        for panel in row["panels"]:
            self.assertEqual(panel["nullPointMode"], "null")
            for expression in target_expressions(panel):
                self.assertNotIn("vector(0)", expression)
                self.assertIn('k8s_cluster="$k8s_cluster"', expression)
                self.assertIn('tidb_cluster="$tidb_cluster"', expression)

    def test_raft_io_fairness_ratios_sizes_and_keyspace_discovery(self):
        dashboard = json.loads(DETAILS_JSON.read_text())
        row = find_row(dashboard, "Raft IO Keyspace Fairness")
        ratio = target_expressions(
            find_graph_panel(row, "Barrier Blocked Entry Ratio")
        )[0]
        self.assertIn('blocked="true"', ratio)
        self.assertIn(" > 0", ratio)
        self.assertIn("and on(instance)", ratio)
        self.assertNotIn("clamp_min", ratio)
        self.assertEqual(ratio.count('blocked="true"'), 1)
        for title in (
            "Keyspace Charged Throughput",
            "Barrier Selections by Reason",
            "MVCC Bytes Carried by Barriers",
        ):
            for expression in target_expressions(find_graph_panel(row, title)):
                self.assertIn("$__rate_interval", expression)
                self.assertIn("and on(instance)", expression)
        batch_queries = target_expressions(
            find_graph_panel(row, "Persist Batch Size")
        )
        self.assertTrue(
            any(
                "rfstore_io_persist_batch_target_bytes" in query
                for query in batch_queries
            )
        )
        for query in batch_queries:
            if "histogram_quantile" in query:
                self.assertRegex(query, r"by \(instance,\s*kind,\s*stage,\s*le\)")
        variable = next(
            v for v in dashboard["templating"]["list"] if v["name"] == "keyspace_id"
        )
        query = str(variable["query"])
        self.assertIn("rfstore_io_keyspace_persist_stage_seconds_count", query)
        self.assertIn("rfstore_io_fair_keyspace_pending_units", query)
        self.assertTrue(variable["includeAll"])

    def test_worker_sync_ia_reads_show_cumulative_totals_per_instance(self):
        dashboard = json.loads(DETAILS_JSON.read_text())
        row = find_row(dashboard, "Cloud Worker Service")
        panel = find_graph_panel(row, "Worker Synchronous IA Reads")
        expressions = target_expressions(panel)
        self.assertTrue(expressions)
        for expression in expressions:
            for term in (
                "kv_engine_ia_cop_worker_sync_read_total",
                'instance=~"$worker_instance"',
                'job=~"coprocessor-worker"',
                "by (instance)",
            ):
                self.assertIn(term, expression)
            for term in ("rate(", "increase(", "keyspace_id", 'name="cop-worker"'):
                self.assertNotIn(term, expression)


if __name__ == "__main__":
    unittest.main()
