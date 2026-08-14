#!/usr/bin/env python3
"""Generate the Shared Resource One Page Grafana dashboard.

This source is the only hand-maintained dashboard definition.  Regenerate the
adjacent JSON after editing it:

    python3 tenant_resource_diagnosis.py -o tenant_resource_diagnosis.json
"""

from __future__ import annotations

import argparse
import json

DS = "${DS_TEST-CLUSTER}"
DATASOURCE = DS
RATE = "$__rate_interval"
TIKV = 'k8s_cluster="$k8s_cluster",job="tidb-tikv",tidb_cluster="$tidb_cluster",instance=~"$tikv_instance"'
USER = 'k8s_cluster="$k8s_cluster",scope="user",tidb_cluster=~"$cluster_id"'
USER_KEYSPACE = (
    'k8s_cluster="$k8s_cluster",scope="user",keyspace_name=~"$cluster_id"'
)
USER_PHYSICAL = (
    'k8s_cluster="$k8s_cluster",scope="user",tidb_cluster="$tidb_cluster"'
)
PD = 'k8s_cluster="$k8s_cluster",job="tidb-pd",tidb_cluster="$tidb_cluster",keyspace_name=~"$cluster_id"'
FAIR = TIKV + ',name=~"unified-read.*",keyspace_id=~"$keyspace_id"'


def target(
    expr: str, legend: str = "", instant: bool = False, ref_id: str = "A"
) -> dict:
    # Convert local selectors to the portable physical-cluster selectors.
    expr = expr.replace('job="tidb-tikv",tidb_cluster=~"[0-9]+"', TIKV)
    return {"expr": expr, "legendFormat": legend, "refId": ref_id, "instant": instant}


def _selector(base: str, extra: str) -> str:
    return base + ("," + extra if extra else "")


def _normalized(expr: str, source_label: str) -> str:
    return (
        'label_replace('
        + expr
        + ', "logical_cluster_id", "$1", "'
        + source_label
        + '", "(.+)")'
    )


def logical_cluster_aggregate(
    metric: str,
    *,
    extra: str = "",
    group_by: tuple[str, ...] = (),
    aggregate: str = "sum",
    rate: bool = False,
) -> str:
    """Aggregate a TiDB metric by one portable logical-cluster label.

    Essential V2 metrics that support tenant attribution expose keyspace_name,
    while Premium exposes tidb_cluster (tidb_cluster_id after Clinic rewriting).
    Some Essential V2 TiDB process metrics only expose the physical shared-pool
    ID, so a final physical branch keeps those panels observable without
    pretending the value is tenant-attributed.
    """

    labels = ("logical_cluster_id",) + group_by
    grouping = ", ".join(labels)

    def branch(selector: str, source_label: str) -> str:
        vector = metric + "{" + _selector(selector, extra) + "}"
        if rate:
            vector = "rate(" + vector + "[" + RATE + "])"
        return (
            aggregate
            + " by ("
            + grouping
            + ") ("
            + _normalized(vector, source_label)
            + ")"
        )

    return (
        "("
        + branch(USER_KEYSPACE, "keyspace_name")
        + " or "
        + branch(USER, "tidb_cluster")
        + " or "
        + branch(USER_PHYSICAL, "tidb_cluster")
        + ")"
    )


def pd_rate_by_logical_cluster(metric: str, extra: str = "") -> str:
    vector = "rate(" + metric + "{" + _selector(PD, extra) + "}[" + RATE + "])"
    return "sum by (logical_cluster_id) (" + _normalized(vector, "keyspace_name") + ")"


def panel(
    panel_id: int,
    title: str,
    panel_type: str,
    x: int,
    y: int,
    w: int,
    h: int,
    targets: list[dict],
    *,
    unit: str = "short",
    description: str = "",
    thresholds: list[dict] | None = None,
    legend_placement: str = "right",
    overrides: list[dict] | None = None,
    bars: bool = False,
) -> dict:
    defaults: dict = {"unit": unit, "color": {"mode": "palette-classic"}}
    if thresholds:
        defaults["thresholds"] = {"mode": "absolute", "steps": thresholds}
    if bars:
        defaults["custom"] = {
            "drawStyle": "bars",
            "barAlignment": 0,
            "fillOpacity": 80,
            "lineWidth": 0,
            "showPoints": "never",
            "stacking": {"mode": "normal", "group": "A"},
        }
    result = {
        "id": panel_id,
        "title": title,
        "description": description,
        "type": panel_type,
        "datasource": DATASOURCE,
        "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "targets": targets,
        "fieldConfig": {"defaults": defaults, "overrides": overrides or []},
        # Tables consume most of a 9-row chart when Top-N is selected.  Keep
        # the canvas dominant; exact values remain available in the tooltip.
        "options": {
            "legend": {"displayMode": "list", "placement": legend_placement},
            "tooltip": {"mode": "multi"},
        },
    }
    if panel_type == "stat":
        result["options"] = {
            "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
            "orientation": "horizontal",
            "colorMode": "value",
            "graphMode": "none",
        }
    return result


def stat(
    panel_id: int,
    title: str,
    x: int,
    y: int,
    expr: str,
    unit: str = "short",
    w: int = 6,
) -> dict:
    return panel(panel_id, title, "stat", x, y, w, 5, [target(expr)], unit=unit)


def section(panel_id: int, title: str, y: int) -> dict:
    return {
        "id": panel_id,
        "type": "row",
        "title": title,
        "collapsed": False,
        "gridPos": {"x": 0, "y": y, "w": 24, "h": 1},
        "panels": [],
    }


def text_panel(panel_id: int, title: str, y: int, markdown: str, h: int = 4) -> dict:
    """A dashboard-native explanation when a diagnostic signal is not emitted yet."""
    return {
        "id": panel_id,
        "type": "text",
        "title": title,
        "gridPos": {"x": 0, "y": y, "w": 24, "h": h},
        "options": {"mode": "markdown", "content": markdown},
    }


def heatmap_panel(
    panel_id: int, title: str, x: int, y: int, expr: str, description: str
) -> dict:
    """Prometheus native-histogram bucket view used by the #5534 wait-count panel."""
    heatmap_target = target(expr, "{{le}}")
    heatmap_target["format"] = "heatmap"
    return {
        "id": panel_id,
        "title": title,
        "description": description,
        "type": "heatmap",
        "datasource": DATASOURCE,
        "gridPos": {"x": x, "y": y, "w": 12, "h": 9},
        "targets": [heatmap_target],
        "dataFormat": "tsbuckets",
        "fieldConfig": {"defaults": {"unit": "short"}, "overrides": []},
        "options": {},
        "cards": {"cardPadding": None, "cardRound": None},
        "color": {
            "cardColor": "#b4ff00",
            "colorScale": "sqrt",
            "colorScheme": "interpolateSpectral",
            "exponent": 0.5,
            "mode": "spectrum",
        },
        "hideZeroBuckets": True,
        "highlightCards": True,
        "legend": {"show": False},
        "tooltip": {"show": True, "showHistogram": True},
        "xAxis": {"mode": "time", "show": True, "values": []},
        "yAxis": {"decimals": 0, "format": "short", "logBase": 1, "show": True},
        "yBucketBound": "upper",
    }


def dashboard() -> dict:
    latency_thresholds = [
        {"color": "green", "value": None},
        {"color": "yellow", "value": 0.1},
        {"color": "red", "value": 0.5},
    ]
    panels = [
        section(100, "TiDB By ClusterID", 0),
        stat(
            1,
            "Clusters",
            0,
            1,
            "count("
            + logical_cluster_aggregate(
                "tidb_server_query_total", aggregate="count"
            )
            + ")",
            w=4,
        ),
        stat(
            2,
            "QPS",
            4,
            1,
            "sum("
            + logical_cluster_aggregate(
                "tidb_server_query_total", extra='result="OK"', rate=True
            )
            + ")",
            "ops",
            4,
        ),
        stat(
            3,
            "P99 latency",
            8,
            1,
            "histogram_quantile(0.99, sum by (le) ("
            + logical_cluster_aggregate(
                "tidb_server_handle_query_duration_seconds_bucket",
                group_by=("le",),
                rate=True,
            )
            + "))",
            "s",
            4,
        ),
        stat(
            4,
            "Error QPS",
            12,
            1,
            "sum("
            + logical_cluster_aggregate(
                "tidb_server_query_total", extra='result="Error"', rate=True
            )
            + ")",
            "ops",
            4,
        ),
        stat(
            13,
            "RU / s",
            16,
            1,
            "sum(rate(resource_manager_resource_unit_read_request_unit_sum{"
            + PD
            + ',type="tp"}['
            + RATE
            + "])) + sum(rate(resource_manager_resource_unit_write_request_unit_sum{"
            + PD
            + ',type="tp"}['
            + RATE
            + "]))",
            "ops",
            4,
        ),
        stat(
            36,
            "Connections",
            20,
            1,
            "sum("
            + logical_cluster_aggregate("tidb_server_connections")
            + ")",
            "short",
            4,
        ),
        panel(
            5,
            "QPS by cluster",
            "timeseries",
            0,
            15,
            12,
            9,
            [
                target(
                    "topk(10, "
                    + logical_cluster_aggregate(
                        "tidb_server_query_total", extra='result="OK"', rate=True
                    )
                    + ")",
                    "{{logical_cluster_id}}",
                )
            ],
            unit="ops",
            description="Successful SQL throughput by logical cluster. All-cluster views are capped at Top 10; select a cluster for exact drill-down.",
        ),
        panel(
            6,
            "Latency by cluster",
            "timeseries",
            12,
            15,
            12,
            9,
            [
                target(
                    "topk(10, histogram_quantile(0.99, "
                    + logical_cluster_aggregate(
                        "tidb_server_handle_query_duration_seconds_bucket",
                        group_by=("le",),
                        rate=True,
                    )
                    + "))",
                    "P99 · {{logical_cluster_id}}",
                ),
                target(
                    "topk(10, histogram_quantile(0.90, "
                    + logical_cluster_aggregate(
                        "tidb_server_handle_query_duration_seconds_bucket",
                        group_by=("le",),
                        rate=True,
                    )
                    + "))",
                    "P90 · {{logical_cluster_id}}",
                    ref_id="B",
                ),
            ],
            unit="s",
            description="Operational thresholds: green below 100 ms, yellow below 500 ms, red at or above 500 ms. Tune to the cluster SLA when one is defined.",
            thresholds=latency_thresholds,
        ),
        panel(
            37,
            "Error QPS by cluster",
            "timeseries",
            0,
            24,
            12,
            9,
            [
                target(
                    "topk(10, "
                    + logical_cluster_aggregate(
                        "tidb_server_query_total", extra='result="Error"', rate=True
                    )
                    + ")",
                    "{{logical_cluster_id}}",
                )
            ],
            unit="ops",
            description="Failed SQL throughput by logical cluster, capped at Top 10 for the all-cluster view.",
            bars=True,
        ),
        panel(
            38,
            "Slow queries by cluster",
            "timeseries",
            12,
            24,
            12,
            9,
            [
                target(
                    "topk(10, "
                    + logical_cluster_aggregate(
                        "tidb_server_slow_query_process_duration_seconds_count",
                        rate=True,
                    )
                    + ")",
                    "{{logical_cluster_id}}",
                )
            ],
            unit="ops",
            description="New slow queries per second by logical cluster, capped at Top 10 for the all-cluster view.",
            bars=True,
        ),
        panel(
            39,
            "Affected rows by cluster",
            "timeseries",
            0,
            33,
            12,
            9,
            [
                target(
                    "topk(10, "
                    + logical_cluster_aggregate(
                        "tidb_executor_affected_rows", rate=True
                    )
                    + ")",
                    "{{logical_cluster_id}}",
                )
            ],
            unit="rows/s",
            description="Rows changed by each logical cluster across SQL types, capped at Top 10.",
        ),
        panel(
            40,
            "Idle in transaction P99",
            "timeseries",
            12,
            33,
            12,
            9,
            [
                target(
                    "topk(10, histogram_quantile(0.99, "
                    + logical_cluster_aggregate(
                        "tidb_server_conn_idle_duration_seconds_bucket",
                        extra='in_txn="1"',
                        group_by=("le",),
                        rate=True,
                    )
                    + "))",
                    "{{logical_cluster_id}}",
                )
            ],
            unit="s",
            description="P99 connection idle duration while a transaction remains open, by logical cluster.",
            thresholds=latency_thresholds,
        ),
        panel(
            7,
            "RU read / write by cluster",
            "timeseries",
            0,
            42,
            8,
            9,
            [
                target(
                    "topk(10, sum by (keyspace_name) (rate(resource_manager_resource_unit_read_request_unit_sum{"
                    + PD
                    + ',type="tp"}['
                    + RATE
                    + "])))",
                    "read · {{keyspace_name}}",
                ),
                target(
                    "topk(10, sum by (keyspace_name) (rate(resource_manager_resource_unit_write_request_unit_sum{"
                    + PD
                    + ',type="tp"}['
                    + RATE
                    + "])))",
                    "write · {{keyspace_name}}",
                    ref_id="B",
                ),
            ],
            unit="ops",
            description="Read and write RU consumption rate by logical cluster in the shared PD resource manager.",
        ),
        panel(
            9,
            "RU / query by cluster",
            "timeseries",
            8,
            42,
            8,
            9,
            [
                target(
                    "topk(10, ("
                    + pd_rate_by_logical_cluster(
                        "resource_manager_resource_unit_read_request_unit_sum",
                        'type="tp"',
                    )
                    + " + "
                    + pd_rate_by_logical_cluster(
                        "resource_manager_resource_unit_write_request_unit_sum",
                        'type="tp"',
                    )
                    + ") / on (logical_cluster_id) "
                    + logical_cluster_aggregate(
                        "tidb_session_resource_group_query_total", rate=True
                    )
                    + ")",
                    "{{logical_cluster_id}}",
                )
            ],
            unit="short",
            description="RU efficiency by logical cluster. A rise while QPS is stable points to a more expensive query mix.",
        ),
        panel(
            46,
            "Cop response throughput by cluster",
            "timeseries",
            16,
            42,
            8,
            9,
            [
                target(
                    "topk(10, "
                    + logical_cluster_aggregate(
                        "tidb_ruv2_tikv_coprocessor_response_bytes", rate=True
                    )
                    + ")",
                    "{{logical_cluster_id}}",
                )
            ],
            unit="Bps",
            description="Logical coprocessor response bytes returned from TiKV to TiDB by cluster. This is request-level logical throughput, not physical disk IO.",
        ),
        panel(
            41,
            "TiDB Server CPU utilization by cluster",
            "timeseries",
            0,
            6,
            12,
            9,
            [
                target(
                    "topk(10, "
                    + logical_cluster_aggregate(
                        "process_cpu_seconds_total",
                        extra='job="tidb-server"',
                        rate=True,
                    )
                    + " / on (logical_cluster_id) "
                    + logical_cluster_aggregate(
                        "tidb_server_maxprocs", extra='job="tidb-server"'
                    )
                    + ")",
                    "{{logical_cluster_id}}",
                )
            ],
            unit="percentunit",
            description="TiDB process CPU divided by its GOMAXPROCS quota for each logical cluster. 1.0 is displayed as 100%.",
            thresholds=[
                {"color": "green", "value": None},
                {"color": "yellow", "value": 0.7},
                {"color": "red", "value": 0.9},
            ],
        ),
        panel(
            42,
            "TiDB Server status by cluster",
            "timeseries",
            12,
            6,
            12,
            9,
            [
                target(
                    "topk(10, "
                    + logical_cluster_aggregate(
                        "up", extra='job="tidb-server"'
                    )
                    + ")",
                    "up · {{logical_cluster_id}}",
                ),
                target(
                    "topk(10, "
                    + logical_cluster_aggregate(
                        "up", extra='job="tidb-server"', aggregate="count"
                    )
                    + " - on (logical_cluster_id) "
                    + logical_cluster_aggregate(
                        "up", extra='job="tidb-server"'
                    )
                    + ")",
                    "down · {{logical_cluster_id}}",
                    ref_id="B",
                ),
            ],
            unit="short",
            description="Healthy and unavailable TiDB Server scrape targets by logical cluster. Any down series above zero requires investigation.",
            overrides=[
                {
                    "matcher": {"id": "byRegexp", "options": "/^up ·/"},
                    "properties": [
                        {
                            "id": "color",
                            "value": {"mode": "fixed", "fixedColor": "green"},
                        }
                    ],
                },
                {
                    "matcher": {"id": "byRegexp", "options": "/^down ·/"},
                    "properties": [
                        {"id": "color", "value": {"mode": "fixed", "fixedColor": "red"}}
                    ],
                },
            ],
        ),
        section(102, "TiKV Overview", 51),
        panel(
            18,
            "TiKV CPU",
            "timeseries",
            0,
            52,
            12,
            9,
            [
                target(
                    'sum by (instance) (rate(process_cpu_seconds_total{job="tidb-tikv",tidb_cluster=~"[0-9]+"}['
                    + RATE
                    + '])) / on (instance) group_left sum by (instance) (tikv_server_cpu_cores_quota{job="tidb-tikv",tidb_cluster=~"[0-9]+"})',
                    "{{instance}}",
                )
            ],
            unit="percentunit",
            description="Whole-process CPU utilisation against TiKV's configured CPU-core quota, by instance.",
            thresholds=[
                {"color": "green", "value": None},
                {"color": "yellow", "value": 0.7},
                {"color": "red", "value": 0.9},
            ],
        ),
        panel(
            43,
            "TiKV gRPC latency P99",
            "timeseries",
            12,
            52,
            12,
            9,
            [
                target(
                    'topk(12, histogram_quantile(0.99, sum by (type, le) (rate(tikv_grpc_msg_duration_seconds_bucket{job="tidb-tikv",tidb_cluster=~"[0-9]+",type!="kv_gc"}['
                    + RATE
                    + "]))))",
                    "{{type}}",
                )
            ],
            unit="s",
            description="P99 execution latency of TiKV gRPC message types, matching TiKV Details gRPC message duration.",
            thresholds=latency_thresholds,
        ),
        panel(
            44,
            "IO throughput breakdown",
            "timeseries",
            0,
            61,
            12,
            9,
            [
                target(
                    'topk(10, sum by (op, type) (rate(tikv_io_bytes{job="tidb-tikv",tidb_cluster=~"[0-9]+"}['
                    + RATE
                    + "])) > 0)",
                    "{{op}} · {{type}}",
                )
            ],
            unit="Bps",
            description="TiKV engine IO throughput split by operation and workload source. Top 10 active contributors only.",
        ),
        panel(
            45,
            "Storage & IO wait P99",
            "timeseries",
            12,
            61,
            12,
            9,
            [
                target(
                    'histogram_quantile(0.99, sum by (type, le) (rate(tikv_storage_engine_async_request_duration_seconds_bucket{job="tidb-tikv",tidb_cluster=~"[0-9]+",type=~"snapshot_read_index_propose_wait|snapshot_read_index_confirm|write"}['
                    + RATE
                    + "])))",
                    "storage · {{type}}",
                ),
                target(
                    'histogram_quantile(0.99, sum by (le) (rate(tikv_raftstore_store_write_task_wait_duration_secs_bucket{job="tidb-tikv",tidb_cluster=~"[0-9]+"}['
                    + RATE
                    + "])))",
                    "write task wait",
                    ref_id="B",
                ),
                target(
                    'histogram_quantile(0.99, sum by (le) (rate(tikv_raftstore_store_min_write_pause_duration_seconds_bucket{job="tidb-tikv",tidb_cluster=~"[0-9]+"}['
                    + RATE
                    + "])))",
                    "minimum write pause",
                    ref_id="C",
                ),
            ],
            unit="s",
            description="P99 storage request and write-path waiting latency. Use it with IO throughput to identify storage saturation and write backpressure.",
            thresholds=latency_thresholds,
        ),
        panel(
            12,
            "Thread pool wait P99",
            "timeseries",
            0,
            70,
            12,
            9,
            [
                target(
                    '(histogram_quantile(0.99, sum by (name, le) (rate(tikv_yatp_pool_schedule_wait_duration_bucket{job="tidb-tikv",tidb_cluster=~"[0-9]+"}['
                    + RATE
                    + "]))) or vector(0))",
                    "{{name}}",
                )
            ],
            unit="s",
            description="Storage-side queueing by TiKV YATP pool. Use this to identify CPU/thread-pool saturation in the shared physical pool.",
            thresholds=latency_thresholds,
        ),
        panel(
            14,
            "Rate-limit wait P99",
            "timeseries",
            12,
            70,
            12,
            9,
            [
                target(
                    '(histogram_quantile(0.99, sum by (type, le) (rate(tikv_rate_limiter_request_wait_duration_seconds_bucket{job="tidb-tikv",tidb_cluster=~"[0-9]+"}['
                    + RATE
                    + "]))) or vector(0))",
                    "{{type}}",
                )
            ],
            unit="s",
            description="Wait introduced by TiKV rate limiting, grouped by priority class. This is a shared-pool throttling signal.",
            thresholds=latency_thresholds,
        ),
        section(103, "TiKV · Unified Read Pool & Fairness", 79),
        panel(
            17,
            "Running tasks",
            "timeseries",
            0,
            85,
            24,
            9,
            [
                target(
                    'sum by (instance) (tikv_unified_read_pool_running_tasks{job="tidb-tikv",tidb_cluster=~"[0-9]+"})',
                    "{{instance}}",
                )
            ],
            unit="short",
            description="Instantaneous tasks executing in each TiKV unified read pool. This identifies which physical store is busy; it cannot yet attribute CPU to a logical cluster or SQL pattern.",
        ),
        panel(
            19,
            "Coprocessor queue P99",
            "timeseries",
            0,
            94,
            12,
            9,
            [
                target(
                    'topk(12, histogram_quantile(0.99, sum by (req, le) (rate(tikv_coprocessor_request_wait_seconds_bucket{job="tidb-tikv",tidb_cluster=~"[0-9]+"}['
                    + RATE
                    + "]))) )",
                    "{{req}}",
                )
            ],
            unit="s",
            description="Request-class queueing in TiKV. This is the current best signal for anomalous internal work (for example analyse/checksum-style classes), but the req label does not establish logical-cluster ownership.",
            thresholds=latency_thresholds,
        ),
        panel(
            20,
            "Coprocessor exec P99",
            "timeseries",
            12,
            94,
            12,
            9,
            [
                target(
                    'topk(12, histogram_quantile(0.99, sum by (req, le) (rate(tikv_coprocessor_request_duration_seconds_bucket{job="tidb-tikv",tidb_cluster=~"[0-9]+"}['
                    + RATE
                    + "]))) )",
                    "{{req}}",
                )
            ],
            unit="s",
            description="Execution latency by bounded TiKV request class. Pair it with the queue-wait panel to distinguish CPU/pool contention from expensive execution.",
            thresholds=latency_thresholds,
        ),
        stat(
            26,
            "Read CPU cores",
            0,
            80,
            "sum(rate(tikv_yatp_pool_keyspace_task_cpu_seconds_total{"
            + FAIR
            + "}["
            + RATE
            + "]))",
            "cores",
        ),
        stat(
            27,
            "Active keyspaces",
            6,
            80,
            "count(sum by (keyspace_id) (rate(tikv_yatp_pool_keyspace_task_cpu_seconds_total{"
            + FAIR
            + "}["
            + RATE
            + "])) > 0)",
        ),
        stat(
            28,
            "Slice wait P99",
            12,
            80,
            "histogram_quantile(0.99, sum by (le) (rate(tikv_yatp_pool_keyspace_fair_queue_task_slice_wait_duration_seconds_bucket{"
            + FAIR
            + "}["
            + RATE
            + "])))",
            "s",
        ),
        stat(
            29,
            "Max groups / TiKV",
            18,
            80,
            'max(max by (instance) (tikv_yatp_pool_keyspace_fair_queue_group_count{job="tidb-tikv",tidb_cluster=~"[0-9]+",name=~"unified-read.*"}))',
        ),
        panel(
            30,
            "CPU / wall · Top 10",
            "timeseries",
            0,
            103,
            12,
            9,
            [
                target(
                    "topk(10, sum by (keyspace_id) (rate(tikv_yatp_pool_keyspace_task_cpu_seconds_total{"
                    + FAIR
                    + "}["
                    + RATE
                    + "])))",
                    "CPU · KSID-{{keyspace_id}}",
                ),
                target(
                    "topk(10, sum by (keyspace_id) (rate(tikv_yatp_pool_keyspace_task_wall_seconds_total{"
                    + FAIR
                    + "}["
                    + RATE
                    + "])))",
                    "wall · KSID-{{keyspace_id}}",
                    ref_id="B",
                ),
            ],
            unit="short",
            description="#5534 CPU and wall time rate for selected unified-read keyspaces. All-keyspace views are capped at Top 10 to control series cardinality.",
            legend_placement="bottom",
        ),
        panel(
            31,
            "Slice wait · P99 / avg",
            "timeseries",
            12,
            103,
            12,
            9,
            [
                target(
                    "topk(10, histogram_quantile(0.99, sum by (keyspace_id, le) (rate(tikv_yatp_pool_keyspace_fair_queue_task_slice_wait_duration_seconds_bucket{"
                    + FAIR
                    + "}["
                    + RATE
                    + "]))))",
                    "P99 · KSID-{{keyspace_id}}",
                ),
                target(
                    "topk(10, sum by (keyspace_id) (rate(tikv_yatp_pool_keyspace_fair_queue_task_slice_wait_duration_seconds_sum{"
                    + FAIR
                    + "}["
                    + RATE
                    + "])) / sum by (keyspace_id) (rate(tikv_yatp_pool_keyspace_fair_queue_task_slice_wait_duration_seconds_count{"
                    + FAIR
                    + "}["
                    + RATE
                    + "])))",
                    "avg · KSID-{{keyspace_id}}",
                    ref_id="B",
                ),
            ],
            unit="s",
            description="#5534 P99 and average time from enqueueing a task slice until the fair queue pops it.",
            thresholds=latency_thresholds,
        ),
        panel(
            32,
            "Queue depth · P99 / avg",
            "timeseries",
            0,
            112,
            12,
            9,
            [
                target(
                    "topk(10, histogram_quantile(0.99, sum by (keyspace_id, le) (rate(tikv_yatp_pool_keyspace_fair_queue_length_bucket{"
                    + FAIR
                    + "}["
                    + RATE
                    + "]))))",
                    "P99 · KSID-{{keyspace_id}}",
                ),
                target(
                    "topk(10, sum by (keyspace_id) (rate(tikv_yatp_pool_keyspace_fair_queue_length_sum{"
                    + FAIR
                    + "}["
                    + RATE
                    + "])) / sum by (keyspace_id) (rate(tikv_yatp_pool_keyspace_fair_queue_length_count{"
                    + FAIR
                    + "}["
                    + RATE
                    + "])))",
                    "avg · KSID-{{keyspace_id}}",
                    ref_id="B",
                ),
            ],
            unit="short",
            description="#5534 P99 and average queue depth observed when a task slice enters the fair queue.",
        ),
        heatmap_panel(
            34,
            "Task slice waits · distribution",
            12,
            112,
            "sum(increase(tikv_yatp_pool_keyspace_fair_queue_task_slice_waits_bucket{"
            + FAIR
            + "}["
            + RATE
            + "])) by (le)",
            "#5534 distribution of other successful task-slice pops seen while selected keyspace slices wait. Multiple selected keyspaces are aggregated.",
        ),
        panel(
            35,
            "CPU / wall per slice",
            "timeseries",
            0,
            121,
            12,
            9,
            [
                target(
                    "(sum by (keyspace_id) (rate(tikv_yatp_pool_keyspace_task_cpu_seconds_total{"
                    + FAIR
                    + "}["
                    + RATE
                    + "])) / sum by (keyspace_id) (rate(tikv_yatp_pool_keyspace_fair_queue_task_slice_wait_duration_seconds_count{"
                    + FAIR
                    + "}["
                    + RATE
                    + "]))) * 1000",
                    "CPU · KSID-{{keyspace_id}}",
                ),
                target(
                    "(sum by (keyspace_id) (rate(tikv_yatp_pool_keyspace_task_wall_seconds_total{"
                    + FAIR
                    + "}["
                    + RATE
                    + "])) / sum by (keyspace_id) (rate(tikv_yatp_pool_keyspace_fair_queue_task_slice_wait_duration_seconds_count{"
                    + FAIR
                    + "}["
                    + RATE
                    + "]))) * 1000",
                    "wall · KSID-{{keyspace_id}}",
                    ref_id="B",
                ),
            ],
            unit="ms",
            description="#5534 average CPU and wall time consumed by each popped unified-read task slice.",
            legend_placement="bottom",
        ),
        panel(
            33,
            "Active groups by TiKV",
            "timeseries",
            12,
            121,
            12,
            9,
            [
                target(
                    'max by (instance) (tikv_yatp_pool_keyspace_fair_queue_group_count{job="tidb-tikv",tidb_cluster=~"[0-9]+",name=~"unified-read.*"})',
                    "{{instance}}",
                )
            ],
            unit="short",
            description="#5534 active keyspace groups in each TiKV unified-read fair queue. This is a scheduling-scale guardrail, not CPU usage.",
        ),
    ]
    return {
        "uid": "tenant-resource-diagnosis",
        "title": "Shared Resource One Page",
        "tags": ["cluster", "shared-resource", "resource-control", "tidb", "tikv"],
        "inputs": [
            {
                "name": "DS_TEST-CLUSTER",
                "label": "Prometheus",
                "type": "datasource",
                "pluginId": "prometheus",
                "pluginName": "Prometheus",
            }
        ],
        "timezone": "browser",
        "schemaVersion": 41,
        "version": 1,
        "refresh": "1m",
        "time": {"from": "now-1h", "to": "now"},
        "templating": {
            "list": [
                {
                    "name": "k8s_cluster",
                    "label": "K8s cluster",
                    "type": "query",
                    "datasource": DATASOURCE,
                    "definition": "label_values(tikv_unified_read_pool_running_tasks, k8s_cluster)",
                    "query": {
                        "query": "label_values(tikv_unified_read_pool_running_tasks, k8s_cluster)",
                        "refId": "StandardVariableQuery",
                    },
                    "includeAll": False,
                },
                {
                    "name": "tidb_cluster",
                    "label": "Physical TiKV cluster",
                    "type": "query",
                    "datasource": DATASOURCE,
                    "definition": 'label_values(tikv_unified_read_pool_running_tasks{k8s_cluster="$k8s_cluster"}, tidb_cluster)',
                    "query": {
                        "query": 'label_values(tikv_unified_read_pool_running_tasks{k8s_cluster="$k8s_cluster"}, tidb_cluster)',
                        "refId": "StandardVariableQuery",
                    },
                    "includeAll": False,
                },
                {
                    "name": "cluster_id",
                    "label": "Logical Cluster",
                    "type": "query",
                    "datasource": DATASOURCE,
                    "definition": 'query_result((sum by (keyspace_name) (increase(resource_manager_resource_unit_read_request_unit_sum{k8s_cluster="$k8s_cluster",job="tidb-pd",tidb_cluster="$tidb_cluster",keyspace_name=~"[0-9]+"}[$__range])) > 0) or (sum by (keyspace_name) (increase(resource_manager_resource_unit_write_request_unit_sum{k8s_cluster="$k8s_cluster",job="tidb-pd",tidb_cluster="$tidb_cluster",keyspace_name=~"[0-9]+"}[$__range])) > 0))',
                    "query": {
                        "query": 'query_result((sum by (keyspace_name) (increase(resource_manager_resource_unit_read_request_unit_sum{k8s_cluster="$k8s_cluster",job="tidb-pd",tidb_cluster="$tidb_cluster",keyspace_name=~"[0-9]+"}[$__range])) > 0) or (sum by (keyspace_name) (increase(resource_manager_resource_unit_write_request_unit_sum{k8s_cluster="$k8s_cluster",job="tidb-pd",tidb_cluster="$tidb_cluster",keyspace_name=~"[0-9]+"}[$__range])) > 0))',
                        "refId": "StandardVariableQuery",
                    },
                    "regex": '/keyspace_name="([^"]+)"/',
                    "refresh": 2,
                    "includeAll": True,
                    "allValue": None,
                    "multi": True,
                    "current": {"text": "All", "value": ["$__all"]},
                },
                {
                    "name": "keyspace_id",
                    "label": "Keyspace ID",
                    "type": "query",
                    "datasource": DATASOURCE,
                    "definition": 'label_values({__name__=~"tikv_cpu_token_wait_duration_seconds_count|tikv_yatp_pool_keyspace_task_cpu_seconds_total",k8s_cluster="$k8s_cluster",job="tidb-tikv",tidb_cluster="$tidb_cluster",name=~"unified-read.*"}, keyspace_id)',
                    "query": {
                        "query": 'label_values({__name__=~"tikv_cpu_token_wait_duration_seconds_count|tikv_yatp_pool_keyspace_task_cpu_seconds_total",k8s_cluster="$k8s_cluster",job="tidb-tikv",tidb_cluster="$tidb_cluster",name=~"unified-read.*"}, keyspace_id)',
                        "refId": "StandardVariableQuery",
                    },
                    "includeAll": True,
                    "allValue": ".*",
                    "multi": True,
                    "current": {"text": "All", "value": ["$__all"]},
                    "sort": 1,
                },
                {
                    "name": "tikv_instance",
                    "label": "TiKV instance",
                    "type": "query",
                    "datasource": DATASOURCE,
                    "definition": 'label_values(up{k8s_cluster="$k8s_cluster",job="tidb-tikv",tidb_cluster="$tidb_cluster"}, instance)',
                    "query": {
                        "query": 'label_values(up{k8s_cluster="$k8s_cluster",job="tidb-tikv",tidb_cluster="$tidb_cluster"}, instance)',
                        "refId": "StandardVariableQuery",
                    },
                    "includeAll": True,
                    "allValue": ".*",
                    "multi": True,
                    "current": {"text": "All", "value": ["$__all"]},
                    "sort": 1,
                },
            ]
        },
        "panels": panels,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("-o", "--output", required=True)
    args = parser.parse_args()
    with open(args.output, "w") as output:
        json.dump(dashboard(), output, indent=2)
        output.write("\n")
