#!/usr/bin/env python3
"""Generate the tenant resource diagnosis dashboard.

This dashboard is intentionally separate from TiKV Details: it correlates
tenant-facing TiDB/RU signals with the physical TiKV read-pool and fair queue.
"""

import argparse
import json

DS = "${DS_TEST-CLUSTER}"
TIKV = (
    'k8s_cluster="$k8s_cluster",tidb_cluster="$tidb_cluster",instance=~"$tikv_instance"'
)
USER = 'scope="user",tidb_cluster=~"$tenant"'
PD = 'keyspace_name=~"$tenant",tidb_cluster=~"[0-9]+"'


def target(expr, legend="", ref="A", instant=False):
    return {"expr": expr, "legendFormat": legend, "refId": ref, "instant": instant}


def graph(pid, title, x, y, targets, unit="short", description="", h=9):
    return {
        "id": pid,
        "title": title,
        "type": "timeseries",
        "datasource": DS,
        "description": description,
        "gridPos": {"x": x, "y": y, "w": 12, "h": h},
        "targets": targets,
        "fieldConfig": {"defaults": {"unit": unit}, "overrides": []},
        "options": {
            "legend": {"displayMode": "list", "placement": "right"},
            "tooltip": {"mode": "multi"},
        },
    }


def stat(pid, title, x, y, expr, unit="short"):
    return {
        "id": pid,
        "title": title,
        "type": "stat",
        "datasource": DS,
        "gridPos": {"x": x, "y": y, "w": 6, "h": 5},
        "targets": [target(expr)],
        "fieldConfig": {"defaults": {"unit": unit}, "overrides": []},
        "options": {
            "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False}
        },
    }


def row(pid, title, y):
    return {
        "id": pid,
        "type": "row",
        "title": title,
        "collapsed": False,
        "gridPos": {"x": 0, "y": y, "w": 24, "h": 1},
        "panels": [],
    }


def dashboard():
    p = [
        row(100, "TiDB · Tenants", 0),
        stat(
            1,
            "Tenants",
            0,
            1,
            f"count(count by (tidb_cluster) (tidb_server_query_total{{{USER}}}))",
        ),
        stat(
            2,
            "QPS",
            6,
            1,
            f'sum(rate(tidb_server_query_total{{{USER},result="OK"}}[$__rate_interval]))',
            "ops",
        ),
        stat(
            3,
            "P99 latency",
            12,
            1,
            f"histogram_quantile(0.99, sum by (le) (rate(tidb_server_handle_query_duration_seconds_bucket{{{USER}}}[$__rate_interval])) )",
            "s",
        ),
        stat(
            4,
            "Error QPS",
            18,
            1,
            f'sum(rate(tidb_server_query_total{{{USER},result="Error"}}[$__rate_interval]))',
            "ops",
        ),
        graph(
            5,
            "QPS by tenant",
            0,
            6,
            [
                target(
                    f"sum by (tidb_cluster,result) (rate(tidb_server_query_total{{{USER}}}[$__rate_interval]))",
                    "{{tidb_cluster}} / {{result}}",
                )
            ],
            "ops",
            "Tenant SQL protocol throughput. Keep error series near zero.",
        ),
        graph(
            6,
            "Latency by tenant",
            12,
            6,
            [
                target(
                    f"histogram_quantile(0.99, sum by (tidb_cluster,le) (rate(tidb_server_handle_query_duration_seconds_bucket{{{USER}}}[$__rate_interval])))",
                    "{{tidb_cluster}} / p99",
                )
            ],
            "s",
            "Tenant-facing TiDB query latency.",
        ),
        row(101, "RU · Resource Control", 15),
        stat(
            7,
            "RU / s",
            0,
            16,
            f'sum(rate(resource_manager_resource_unit_read_request_unit_sum{{{PD},type="tp"}}[$__rate_interval])) + sum(rate(resource_manager_resource_unit_write_request_unit_sum{{{PD},type="tp"}}[$__rate_interval]))',
            "ops",
        ),
        graph(
            8,
            "RU by group",
            0,
            21,
            [
                target(
                    f'sum by (keyspace_name,resource_group) (rate(resource_manager_resource_unit_read_request_unit_sum{{{PD},type="tp"}}[$__rate_interval]) + rate(resource_manager_resource_unit_write_request_unit_sum{{{PD},type="tp"}}[$__rate_interval]))',
                    "{{keyspace_name}} / {{resource_group}}",
                )
            ],
            "ops",
            "PD resource-manager demand for selected tenants.",
        ),
        graph(
            9,
            "RU / query",
            12,
            21,
            [
                target(
                    f'(sum by (keyspace_name,resource_group) (rate(resource_manager_resource_unit_read_request_unit_sum{{{PD},type="tp"}}[$__rate_interval]) + rate(resource_manager_resource_unit_write_request_unit_sum{{{PD},type="tp"}}[$__rate_interval]))) / on (keyspace_name,resource_group) group_left sum by (keyspace_name,resource_group) (rate(tidb_session_resource_group_query_total{{{USER}}}[$__rate_interval]))',
                    "{{keyspace_name}} / {{resource_group}}",
                )
            ],
            "short",
            "A rising value at stable QPS is a useful resource-control signal.",
        ),
        row(102, "TiKV · Read Pool", 30),
        graph(
            10,
            "Running tasks",
            0,
            31,
            [
                target(
                    f"sum by (instance) (tikv_unified_read_pool_running_tasks{{{TIKV}}})",
                    "{{instance}}",
                )
            ],
            "short",
            "Physical unified read-pool concurrency for the selected TiKV instances.",
        ),
        graph(
            11,
            "TiKV CPU",
            12,
            31,
            [
                target(
                    f"sum by (instance) (rate(process_cpu_seconds_total{{{TIKV}}}[$__rate_interval])) / on (instance) group_left sum by (instance) (tikv_server_cpu_cores_quota{{{TIKV}}})",
                    "{{instance}}",
                )
            ],
            "percentunit",
            "Whole-process CPU / configured CPU quota; use it to locate hot stores.",
        ),
        graph(
            12,
            "Global read-pool CPU",
            0,
            40,
            [
                target(
                    f"avg by (instance) (tikv_cpu_usage_monitor_global_ratio{{{TIKV}}})",
                    "{{instance}}",
                )
            ],
            "percentunit",
            "CPU-throttle monitor ratio. Compare with Keyspace read-pool CPU; no data normally means cpu-throttle telemetry is disabled or not scraped.",
        ),
        graph(
            13,
            "Keyspace read-pool CPU",
            12,
            40,
            [
                target(
                    f'avg by (instance,keyspace_id) (tikv_cpu_usage_monitor_keyspace_ratio{{{TIKV},keyspace_id=~"$keyspace_id"}})',
                    "{{instance}} / KS{{keyspace_id}}",
                )
            ],
            "percentunit",
            "Not total TiKV CPU: only keyspace-tagged Unified Read Pool / coprocessor CPU is counted. Writes, Raft, and background work are excluded.",
        ),
        row(103, "Fair Queue · Keyspaces", 49),
        graph(
            14,
            "CPU / wall · Top 10",
            0,
            50,
            [
                target(
                    f"topk(10, sum by (keyspace_id) (rate(tikv_yatp_pool_keyspace_task_cpu_seconds_total{{{TIKV}}}[$__rate_interval])))",
                    "CPU KS{{keyspace_id}}",
                ),
                target(
                    f"topk(10, sum by (keyspace_id) (rate(tikv_yatp_pool_keyspace_task_wall_seconds_total{{{TIKV}}}[$__rate_interval])))",
                    "wall KS{{keyspace_id}}",
                    "B",
                ),
            ],
            "short",
            "YATP task poll CPU and wall time. Aggregated across selected instances and limited to Top 10.",
        ),
        graph(
            15,
            "Slice wait P99 · Top 10",
            12,
            50,
            [
                target(
                    f"topk(10, histogram_quantile(0.99, sum by (keyspace_id,le) (rate(tikv_yatp_pool_keyspace_fair_queue_task_slice_wait_duration_seconds_bucket{{{TIKV}}}[$__rate_interval]))))",
                    "KS{{keyspace_id}}",
                )
            ],
            "s",
            "Time from pushing a task slice to popping it from the fair queue.",
        ),
        graph(
            16,
            "Queue depth P99 · Top 10",
            0,
            59,
            [
                target(
                    f"topk(10, histogram_quantile(0.99, sum by (keyspace_id,le) (rate(tikv_yatp_pool_keyspace_fair_queue_length_bucket{{{TIKV}}}[$__rate_interval]))))",
                    "KS{{keyspace_id}}",
                )
            ],
            "short",
            "Queue depth observed when each task slice enters the fair queue.",
        ),
        graph(
            17,
            "Active groups by TiKV",
            12,
            59,
            [
                target(
                    f"max by (instance) (tikv_yatp_pool_keyspace_fair_queue_group_count{{{TIKV}}})",
                    "{{instance}}",
                )
            ],
            "short",
            "Active fairness keyspace groups per TiKV. A cardinality guardrail, not a CPU metric.",
        ),
    ]
    return {
        "uid": "tenant-resource-diagnosis",
        "title": "Tenant Resource Diagnosis",
        "schemaVersion": 41,
        "version": 1,
        "refresh": "30s",
        "time": {"from": "now-1h", "to": "now"},
        "tags": ["tenant", "resource-control", "read-pool", "fairness"],
        "inputs": [
            {
                "name": "DS_TEST-CLUSTER",
                "label": "test-cluster",
                "type": "datasource",
                "pluginId": "prometheus",
                "pluginName": "Prometheus",
            }
        ],
        "templating": {
            "list": [
                {
                    "name": "k8s_cluster",
                    "label": "K8s cluster",
                    "type": "query",
                    "datasource": DS,
                    "query": {
                        "qry": "label_values(tikv_unified_read_pool_running_tasks, k8s_cluster)"
                    },
                    "includeAll": False,
                },
                {
                    "name": "tidb_cluster",
                    "label": "Physical TiKV cluster",
                    "type": "query",
                    "datasource": DS,
                    "query": {
                        "qry": 'label_values(tikv_unified_read_pool_running_tasks{k8s_cluster="$k8s_cluster"}, tidb_cluster)'
                    },
                    "includeAll": False,
                },
                {
                    "name": "tenant",
                    "label": "Logical tenant",
                    "type": "query",
                    "datasource": DS,
                    "query": {
                        "qry": 'label_values(tidb_server_query_total{scope="user"}, tidb_cluster)'
                    },
                    "multi": True,
                    "includeAll": True,
                    "allValue": "[0-9]+",
                },
                {
                    "name": "tikv_instance",
                    "label": "TiKV instance",
                    "type": "query",
                    "datasource": DS,
                    "query": {
                        "qry": 'label_values(tikv_unified_read_pool_running_tasks{k8s_cluster="$k8s_cluster",tidb_cluster="$tidb_cluster"}, instance)'
                    },
                    "multi": True,
                    "includeAll": True,
                    "allValue": ".*",
                },
                {
                    "name": "keyspace_id",
                    "label": "Keyspace ID",
                    "type": "query",
                    "datasource": DS,
                    "query": {
                        "qry": 'label_values(tikv_yatp_pool_keyspace_task_cpu_seconds_total{k8s_cluster="$k8s_cluster",tidb_cluster="$tidb_cluster"}, keyspace_id)'
                    },
                    "multi": True,
                    "includeAll": True,
                    "allValue": ".*",
                },
            ]
        },
        "panels": p,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("-o", "--output", required=True)
    args = parser.parse_args()
    with open(args.output, "w") as f:
        json.dump(dashboard(), f, indent=2)
        f.write("\n")
