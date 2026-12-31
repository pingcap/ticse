from __future__ import annotations

import os
import re
import subprocess
import sys
import unittest
from pathlib import Path

if __package__:
    from .dashboard_common import (
        expressions_match,
        find_graph_panel,
        find_row,
        load_dashboard,
        quota_expressions,
        row_expressions,
        target_expressions,
        thread_cpu_selectors,
    )
else:
    sys.path.insert(0, str(Path(__file__).parent.parent))
    from tests.dashboard_common import (
        expressions_match,
        find_graph_panel,
        find_row,
        load_dashboard,
        quota_expressions,
        row_expressions,
        target_expressions,
        thread_cpu_selectors,
    )

ROOT = Path(__file__).parent.parent
REPO_ROOT = ROOT.parent.parent
GENERATOR = REPO_ROOT / "scripts" / "gen-tikv-details-dashboard"
DETAILS_SOURCE = ROOT / "tikv_details.dashboard.py"
DETAILS_JSON = ROOT / "tikv_details.json"
SERVERLESS_DETAILS_JSON = ROOT / "tikv_details_serverless.json"
SERVERLESS_WORKER_JSON = ROOT / "tikv_worker_serverless.json"


def setUpModule() -> None:
    if os.environ.get("TIKV_DASHBOARD_FIXTURES_READY") == "1":
        return

    for output in (SERVERLESS_DETAILS_JSON, SERVERLESS_WORKER_JSON):
        output.unlink(missing_ok=True)
    _ = subprocess.run(
        [str(GENERATOR)],
        check=True,
        cwd=REPO_ROOT,
    )


class DashboardContractsTest(unittest.TestCase):
    def test_scheduler_flow_selects_the_accounting_owner_per_store(self):
        for path in (DETAILS_JSON, SERVERLESS_DETAILS_JSON):
            with self.subTest(dashboard=path):
                row = find_row(load_dashboard(path), "Flow Control")
                panel = find_graph_panel(row, "Scheduler flow")
                self.assertEqual(panel["yaxes"][0]["format"], "binBps")
                self.assertEqual(panel["nullPointMode"], "null")
                self.assertEqual(
                    [t["legendFormat"] for t in panel["targets"]],
                    [
                        "{{instance}} / Legacy/Observe charged",
                        "{{instance}} / Enforce granted",
                    ],
                )
                legacy, enforce = target_expressions(panel)
                self.assertIn("tikv_scheduler_write_flow", legacy)
                self.assertIn("unless on(instance)", legacy)
                self.assertIn("sum(rate(", enforce)
                self.assertIn("tikv_tenant_store_limiter_bytes_total", enforce)
                self.assertIn('event="granted"', enforce)
                self.assertNotIn("keyspace=", enforce)
                self.assertIn("and on(instance)", enforce)
                for expr in (legacy, enforce):
                    self.assertIn('field="managed"', expr)
                    self.assertIn("== 1", expr)
                    self.assertIn('instance=~"${worker_instance:regex}"', expr)

    def test_store_admission_keyspace_capacity_is_per_store(self):
        for path in (DETAILS_JSON, SERVERLESS_DETAILS_JSON):
            with self.subTest(dashboard=path):
                row = find_row(load_dashboard(path), "Tenant-aware Store Limiter")
                panel = find_graph_panel(row, "Store Admission Keyspace Capacity")
                (expr,) = target_expressions(panel)
                self.assertIn('field=~"tracked_keyspaces|keyspace_capacity"', expr)
                self.assertIn("by (instance, field)", expr)
                self.assertNotIn("tenant_store_keyspace", expr)

    def test_tenant_store_wait_and_granted_acquisition_p99_are_side_by_side(self):
        for path in (DETAILS_JSON, SERVERLESS_DETAILS_JSON):
            with self.subTest(dashboard=path):
                row = find_row(load_dashboard(path), "Tenant-aware Store Limiter")
                wait = find_graph_panel(row, "Keyspace Store Wait P99")
                acquire = find_graph_panel(row, "Keyspace Granted Acquisition P99")
                left, right = wait["gridPos"], acquire["gridPos"]
                self.assertEqual(left["y"], right["y"])
                self.assertEqual(left["x"] + left["w"], right["x"])
                for panel, family, grouping in (
                    (wait, "wait_seconds", "instance, keyspace, path, le"),
                    (acquire, "acquire_seconds", "instance, keyspace, le"),
                ):
                    (expr,) = target_expressions(panel)
                    self.assertIn("histogram_quantile(0.99,", expr)
                    self.assertIn(f"tikv_tenant_store_limiter_{family}_bucket", expr)
                    self.assertIn(f"by ({grouping})", expr)
                    self.assertIn('keyspace=~"${tenant_store_keyspace:regex}"', expr)
                    self.assertIn('instance=~"${instance:regex}"', expr)
                self.assertIn('outcome="granted"', target_expressions(acquire)[0])
                self.assertIn("{{path}}", wait["targets"][0]["legendFormat"])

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
        for path in (DETAILS_JSON, SERVERLESS_DETAILS_JSON):
            dashboard = load_dashboard(path)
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
                    if path == DETAILS_JSON:
                        self.assertIn('k8s_cluster="$k8s_cluster"', expression)
                        self.assertIn('tidb_cluster="$tidb_cluster"', expression)
                    else:
                        self.assertNotIn("$tidb_cluster", expression)
                        self.assertNotIn("$k8s_cluster", expression)

    def test_raft_io_fairness_ratios_sizes_and_keyspace_discovery(self):
        for path in (DETAILS_JSON, SERVERLESS_DETAILS_JSON):
            dashboard = load_dashboard(path)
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

    def test_scheduler_metrics_keep_pool_tenant_instance_boundaries(self):
        for path in (DETAILS_JSON, SERVERLESS_DETAILS_JSON):
            row = find_row(load_dashboard(path), "Scheduler Keyspace Metrics")
            expressions = row_expressions(row)
            self.assertTrue(expressions)
            for expression in expressions:
                self.assertIn('name="sched-yatp-pool"', expression)
                self.assertIn("instance", expression)
                self.assertNotIn("unified-read", expression)
                if "fair_queue_group_count" not in expression:
                    self.assertIn("keyspace_id", expression)
            wait_panel = find_graph_panel(row, "Scheduler Dispatch Queue Wait")
            for expression in target_expressions(wait_panel):
                self.assertNotIn("phase=", expression)
                self.assertIn("task_dispatch_wait_duration_seconds", expression)
                self.assertIn("fair_queue_task_slice_wait_duration_seconds", expression)
                self.assertIn(" or ", expression)
            wall_panel = find_graph_panel(row, "Scheduler Task Active Wall Duration")
            for expression in target_expressions(wall_panel):
                self.assertIn("task_active_wall_duration_seconds", expression)
                self.assertNotIn("task_slice_wall_duration_seconds", expression)
                self.assertNotIn(" or ", expression)

    def test_all_legacy_queue_wait_consumers_prefer_dispatch_metrics(self):
        def expressions(panel):
            yield from target_expressions(panel)
            for child in panel.get("panels", []):
                yield from expressions(child)

        for path in (
            DETAILS_JSON,
            SERVERLESS_DETAILS_JSON,
            ROOT / "shared_resource_diagnosis.json",
        ):
            queries = list(expressions(load_dashboard(path)))
            legacy_queries = [
                q for q in queries if "fair_queue_task_slice_wait_duration_seconds" in q
            ]
            self.assertTrue(legacy_queries, path)
            for query in legacy_queries:
                self.assertIn("task_dispatch_wait_duration_seconds", query)
                self.assertIn(" or ", query)
                self.assertLess(
                    query.index("task_dispatch_wait_duration_seconds"),
                    query.index("fair_queue_task_slice_wait_duration_seconds"),
                )
            self.assertFalse(
                any(
                    "task_schedule_wait_duration_seconds" in q
                    or "task_slice_wall_duration_seconds" in q
                    for q in queries
                )
            )

    def test_wait_fallback_selects_original_series_before_aggregation(self):
        # Aggregating each metric before `or` would discard old-store samples
        # when any new store exists in the same keyspace.
        for path in (DETAILS_JSON, SERVERLESS_DETAILS_JSON):
            for row_title, panel_title in (
                ("Scheduler Keyspace Metrics", "Scheduler Dispatch Queue Wait"),
                ("Unified Read Pool", "Keyspace Dispatch Queue Wait Duration"),
            ):
                row = find_row(load_dashboard(path), row_title)
                queries = target_expressions(find_graph_panel(row, panel_title))
                for query in queries:
                    # Each aggregation contains one new/old rate pair; no
                    # aggregation or grouping is allowed between those rates.
                    pairs = re.findall(
                        r"task_dispatch_wait_duration_seconds_(bucket|sum|count)(.*?)"
                        r"fair_queue_task_slice_wait_duration_seconds_\1",
                        query,
                        re.S,
                    )
                    self.assertTrue(pairs, query)
                    for _, between in pairs:
                        self.assertIn(" or ", between)
                        self.assertNotIn(" by ", between)
                        self.assertNotIn("sum(", between)
                        self.assertIn("instance", between)
                        self.assertIn("keyspace_id", between)

    def test_thread_cpu_pair_selectors_use_sanitized_thread_names(self):
        selectors = thread_cpu_selectors(DETAILS_SOURCE)
        self.assertTrue(selectors)
        self.assertFalse([selector for selector in selectors if "-" in selector])

    def test_serverless_ia_and_cluster_resources_select_tikv_container(self):
        dashboard = load_dashboard(SERVERLESS_DETAILS_JSON)
        ia_expressions = row_expressions(find_row(dashboard, "IA"))
        self.assertTrue(expressions_match(ia_expressions, ('container="tikv"',)))

        cluster_row = find_row(dashboard, "Cluster")
        for panel_title in ("CPU", "Memory", "Uptime"):
            with self.subTest(panel=panel_title):
                expressions = target_expressions(
                    find_graph_panel(cluster_row, panel_title)
                )
                self.assertTrue(
                    expressions_match(expressions, ('container="tikv"',), ("job=",))
                )

    def test_serverless_worker_dashboard_owns_worker_rows_and_configuration(self):
        details = load_dashboard(SERVERLESS_DETAILS_JSON)
        worker = load_dashboard(SERVERLESS_WORKER_JSON)
        worker_rows = (
            "Cloud Worker Service",
            "Cloud Worker - Native BR",
            "Cloud Worker - Schema Manager",
            "IA",
            "Thread CPU",
        )
        exclusive_worker_rows = {
            "Cloud Worker Service",
            "Cloud Worker - Native BR",
            "Cloud Worker - Schema Manager",
        }

        self.assertEqual(worker["__inputs"], details["__inputs"])
        self.assertCountEqual(
            [panel["title"] for panel in worker["panels"]], worker_rows
        )
        self.assertTrue(
            exclusive_worker_rows.isdisjoint(
                panel["title"] for panel in details["panels"]
            )
        )

    def test_serverless_worker_dashboard_shows_worker_thread_cpu(self):
        dashboard = load_dashboard(SERVERLESS_WORKER_JSON)
        expressions = row_expressions(find_row(dashboard, "Thread CPU"))

        self.assertEqual(len(expressions), 2)
        for metric in (
            "tikv_worker_thread_cpu_seconds_total",
            "tikv_worker_thread_cpu_detail_seconds_total",
        ):
            with self.subTest(metric=metric):
                self.assertTrue(any(metric in expression for expression in expressions))
        for expression in expressions:
            with self.subTest(expression=expression):
                self.assertIn('instance=~"${worker_instance:regex}"', expression)
                self.assertIn('container=~"tikv-worker|cop-worker"', expression)

    def test_serverless_worker_dashboard_uses_only_worker_instance_variable(self):
        dashboard = load_dashboard(SERVERLESS_WORKER_JSON)
        variable_names = {
            variable["name"] for variable in dashboard["templating"]["list"]
        }
        expressions = [
            expression
            for row in dashboard["panels"]
            for expression in row_expressions(row)
        ]

        self.assertNotIn("instance", variable_names)
        self.assertIn("worker_instance", variable_names)
        self.assertTrue(expressions)
        for expression in expressions:
            with self.subTest(expression=expression):
                self.assertTrue(
                    "${worker_instance:regex}" in expression
                    or "$worker_instance" in expression
                )
                self.assertNotIn("${instance:regex}", expression)

    def test_serverless_native_br_targets_select_worker_instances(self):
        dashboard = load_dashboard(SERVERLESS_WORKER_JSON)
        expressions = row_expressions(find_row(dashboard, "Cloud Worker - Native BR"))

        self.assertTrue(expressions)
        for expression in expressions:
            with self.subTest(expression=expression):
                self.assertIn('instance=~"${worker_instance:regex}"', expression)

    def test_serverless_remote_compaction_selects_worker_instances(self):
        dashboard = load_dashboard(SERVERLESS_DETAILS_JSON)
        compaction_row = find_row(dashboard, "Kv Engine - Compaction")
        expressions = target_expressions(
            find_graph_panel(
                compaction_row,
                "Remote Compaction Exceed Memory Limit Rate",
            )
        )

        self.assertEqual(len(expressions), 1)
        self.assertIn('instance=~"${worker_instance:regex}"', expressions[0])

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
        for path in (DETAILS_JSON, SERVERLESS_DETAILS_JSON):
            row = find_row(load_dashboard(path), "Kv Engine - Compaction")
            self.assertEqual(
                [panel["title"] for panel in row["panels"][-3:]],
                [title for title, *_ in expected],
            )
            for title, metric, aggregation, grouping, unit, legend in expected:
                with self.subTest(dashboard=path, panel=title):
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
                    if path == DETAILS_JSON:
                        self.assertIn('k8s_cluster="$k8s_cluster"', expr)
                        self.assertIn('tidb_cluster="$tidb_cluster"', expr)
                    else:
                        self.assertNotIn("$k8s_cluster", expr)
                        self.assertNotIn("$tidb_cluster", expr)

    def test_cold_region_row_is_serverless_only_and_has_expected_metrics(self):
        details = load_dashboard(DETAILS_JSON)
        serverless_details = load_dashboard(SERVERLESS_DETAILS_JSON)

        self.assertNotIn("Cold Region", [panel["title"] for panel in details["panels"]])
        expressions = row_expressions(find_row(serverless_details, "Cold Region"))
        expected_metrics = (
            "rfstore_cold_regions_count",
            "rfstore_cold_region_state_transitions_total",
            "rfstore_cold_leader_probe_pending_count",
            "rfstore_cold_campaign_events_total",
        )

        self.assertEqual(len(expressions), 4)
        for metric in expected_metrics:
            with self.subTest(metric=metric):
                self.assertTrue(any(metric in expression for expression in expressions))

    def test_serverless_worker_prefetch_panel_uses_cop_worker_selectors(self):
        dashboard = load_dashboard(SERVERLESS_WORKER_JSON)
        ia_row = find_row(dashboard, "IA")
        worker_service_row = find_row(dashboard, "Cloud Worker Service")

        ia_expressions = row_expressions(ia_row)
        self.assertTrue(
            expressions_match(ia_expressions, ('container=~"tikv-worker|cop-worker"',))
        )
        self.assertNotIn(
            "Cop Worker IA Prefetch Cache Hit",
            [panel.get("title", "") for panel in ia_row["panels"]],
        )

        expressions = target_expressions(
            find_graph_panel(worker_service_row, "Cop Worker IA Prefetch Cache Hit")
        )
        self.assertTrue(
            expressions_match(
                expressions,
                ('container="cop-worker"', 'instance=~"$worker_instance"'),
            )
        )

    def test_coprocessor_capacity_is_per_worker(self):
        panels = {
            "Coprocessor Global Permits": [
                "tikv_worker_limiter_global_permits_limit",
                "tikv_worker_limiter_global_available_permits",
            ],
            "Coprocessor Exhausted Keyspaces": [
                "tikv_worker_limiter_exhausted_keyspaces",
            ],
            "Coprocessor Capacity Rejections": [
                "tikv_worker_coprocessor_capacity_rejections_total",
            ],
        }
        for path, selector in (
            (DETAILS_JSON, 'job=~"coprocessor-worker"'),
            (SERVERLESS_WORKER_JSON, 'container="cop-worker"'),
        ):
            row = find_row(load_dashboard(path), "Cloud Worker Service")
            for title, metrics in panels.items():
                with self.subTest(dashboard=path.name, panel=title):
                    panel = find_graph_panel(row, title)
                    expressions = target_expressions(panel)
                    self.assertEqual(len(expressions), len(metrics))
                    self.assertEqual(panel["nullPointMode"], "null")
                    for expr, metric in zip(expressions, metrics):
                        self.assertIn(metric, expr)
                        self.assertIn(selector, expr)
                        self.assertIn('instance=~"$worker_instance"', expr)
                        self.assertNotIn("${instance:regex}", expr)
                        self.assertIn("by (instance)", expr)
                        if metric.endswith("_total"):
                            self.assertIn("sum(rate(", expr)
                            self.assertNotIn('type="coprocessor"', expr)
                        else:
                            self.assertIn('type="coprocessor"', expr)
                            self.assertIn("max(", expr)
                            self.assertNotIn("rate(", expr)

    def test_fast_retries_group_by_event_on_tikv(self):
        for path in (DETAILS_JSON, SERVERLESS_DETAILS_JSON):
            with self.subTest(dashboard=path.name):
                row = find_row(load_dashboard(path), "Coprocessor Detail")
                panel = find_graph_panel(row, "Remote Copr Fast Retries")
                (expr,) = target_expressions(panel)
                self.assertIn("tikv_coprocessor_permit_retry_total", expr)
                self.assertIn("sum(rate(", expr)
                self.assertIn("by (event, $additional_groupby)", expr)
                self.assertIn('instance=~"${instance:regex}"', expr)
                self.assertNotIn("worker_instance", expr)
                self.assertEqual(panel["nullPointMode"], "null")

    def test_worker_sync_ia_reads_show_cumulative_totals_per_instance(self):
        for path, process_selector in (
            (DETAILS_JSON, 'job=~"coprocessor-worker"'),
            (SERVERLESS_WORKER_JSON, 'container="cop-worker"'),
        ):
            with self.subTest(dashboard=path.name):
                row = find_row(load_dashboard(path), "Cloud Worker Service")
                panel = find_graph_panel(row, "Worker Synchronous IA Reads")
                expressions = target_expressions(panel)
                self.assertTrue(
                    expressions_match(
                        expressions,
                        (
                            "kv_engine_ia_cop_worker_sync_read_total",
                            'instance=~"$worker_instance"',
                            process_selector,
                            "by (instance)",
                        ),
                        ("rate(", "increase(", "keyspace_id", 'name="cop-worker"'),
                    )
                )

    def test_serverless_worker_resource_panels_use_container_limits(self):
        dashboard = load_dashboard(SERVERLESS_WORKER_JSON)
        worker_service_row = find_row(dashboard, "Cloud Worker Service")
        worker_cases = (("Copr", "cop-worker"), ("TiKV", "tikv-worker"))
        resource_cases = (
            ("CPU", ("container_spec_cpu_quota", "container_spec_cpu_period", " / ")),
            ("Memory", ("container_spec_memory_limit_bytes", " > 0")),
        )

        all_expressions: list[str] = []
        quota_legends = {"quota-{{instance}}", "max-quota", "min-quota"}
        for worker, container in worker_cases:
            for resource, quota_fragments in resource_cases:
                panel_title = f"{worker} Worker {resource}"
                panel = find_graph_panel(worker_service_row, panel_title)
                expressions = target_expressions(panel)
                all_expressions.extend(expressions)
                with self.subTest(panel=panel_title):
                    self.assertTrue(
                        expressions_match(
                            expressions, (f'container="{container}"',), ("job=",)
                        )
                    )
                    quotas = quota_expressions(panel, quota_legends)
                    self.assertEqual(len(quotas), 3)
                    self.assertTrue(expressions_match(quotas, quota_fragments))

        for metric in (
            "tikv_server_cpu_cores_quota",
            "tikv_server_memory_quota_bytes",
        ):
            with self.subTest(deprecated_metric=metric):
                self.assertFalse(
                    [
                        expression
                        for expression in all_expressions
                        if metric in expression
                    ]
                )

    def test_worker_quota_targets_use_process_selectors(self):
        dashboard = load_dashboard(DETAILS_JSON)
        worker_service_row = find_row(dashboard, "Cloud Worker Service")
        quota_legends = {"quota-{{instance}}", "max-quota", "min-quota"}
        process_cases = (
            (("Copr Worker CPU", "Copr Worker Memory"), "coprocessor-worker"),
            (("TiKV Worker CPU", "TiKV Worker Memory"), "tikv-worker"),
        )

        for panel_titles, job in process_cases:
            with self.subTest(job=job):
                quotas = [
                    expression
                    for panel_title in panel_titles
                    for expression in quota_expressions(
                        find_graph_panel(worker_service_row, panel_title), quota_legends
                    )
                ]
                self.assertEqual(len(quotas), 6)
                self.assertTrue(
                    expressions_match(quotas, (f'job=~"{job}"',), ("container=",))
                )


if __name__ == "__main__":
    _ = unittest.main()
