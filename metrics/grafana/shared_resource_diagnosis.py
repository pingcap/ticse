#!/usr/bin/env python3
"""Generate the Clinic Shared Resource One Page Grafana dashboard.

This source is the only hand-maintained dashboard definition.  Regenerate the
adjacent JSON after editing it:

    python3 shared_resource_diagnosis.py -o shared_resource_diagnosis.json
"""

from __future__ import annotations

import argparse
import json
from dataclasses import dataclass
from itertools import count

from common import Layout
from common import graph_panel as common_graph_panel
from common import stat_panel as common_stat_panel
from common import target as common_target
from common import timeseries_panel
from grafanalib._gen import DashboardEncoder
from grafanalib.core import GridPos, Legend, Panel, Table, Target, Tooltip, YAxes, YAxis

DS = "${DS_TEST-CLUSTER}"
DATASOURCE = DS
RATE = "$__rate_interval"
POOL = 'k8s_cluster="$k8s_cluster",tidb_cluster="$tidb_cluster"'
TIKV = POOL + ',instance=~"$tikv_instance"'
TIKV_ALL = ".*"
KEYSPACE_ALL = ".*"
LOGICAL = 'sharedpool_id="$tidb_cluster",tidb_cluster_id=~"$cluster_id"'
TIDB_PROCESS = 'sharedpool_id="$tidb_cluster",component=~"worker-tidb|tidb",tidb_cluster_id=~"$cluster_id"'
PD = 'k8s_cluster="$k8s_cluster",tidb_cluster="$tidb_cluster",keyspace_name=~"$cluster_id"'
READ_POOL = TIKV + ',name=~"unified-read.*"'
SCHEDULER_POOL = TIKV + ',name="sched-yatp-pool"'
KEYSPACE_SELECTION = ',keyspace_id=~"$keyspace_id"'
FAIR = READ_POOL + KEYSPACE_SELECTION
SCHEDULER_FAIR = SCHEDULER_POOL + KEYSPACE_SELECTION
EXCLUDE_RESERVED_KEYSPACES = ',keyspace_id!~"16777214|16777215|4294967295"'
TENANT_READ_POOL = READ_POOL + ',keyspace_id=~"[0-9]+"' + EXCLUDE_RESERVED_KEYSPACES
TENANT_READ_POOL_SELECTED = TENANT_READ_POOL + KEYSPACE_SELECTION
TENANT_AND_TAIL_READ_POOL_SELECTED = (
    READ_POOL
    + ',keyspace_id=~"[0-9]+|tail"'
    + EXCLUDE_RESERVED_KEYSPACES
    + KEYSPACE_SELECTION
)
TENANT_AND_TAIL_SCHEDULER_POOL_SELECTED = (
    SCHEDULER_POOL
    + ',keyspace_id=~"[0-9]+|tail"'
    + EXCLUDE_RESERVED_KEYSPACES
    + KEYSPACE_SELECTION
)
KEYSPACE_LAST_ACTIVE_TS = "tikv_yatp_pool_keyspace_last_active_ts"
KEYSPACE_ID_QUERY = (
    'label_values({__name__=~"tikv_cpu_token_wait_duration_seconds_count|'
    "tikv_yatp_pool_keyspace_task_slice_cpu_duration_seconds_count|"
    f'{KEYSPACE_LAST_ACTIVE_TS}",{POOL},keyspace_id!="tail"}}, keyspace_id)'
)
READ_CPU = "tikv_yatp_pool_keyspace_task_slice_cpu_duration_seconds"
READ_WALL = "tikv_yatp_pool_keyspace_task_wall_seconds_total"
RPC_CPU = "tikv_rpc_worker_poll_cpu_duration_seconds"
STREAM_TASKS = "tikv_grpc_batch_commands_stream_tasks"
QUANTILES = ("0.5", "0.8", "0.95", "0.99", "0.999", "0.9999", "0.99999", "1")


def dispatch_wait_buckets(selector: str = FAIR) -> str:
    """Prefer dispatch timing per series before aggregating mixed TiKV versions."""
    prefix = "tikv_yatp_pool_keyspace_"
    selector = "{" + selector + "}[" + RATE + "]"
    return (
        f"(rate({prefix}task_dispatch_wait_duration_seconds_bucket{selector})"
        f" or rate({prefix}fair_queue_task_slice_wait_duration_seconds_bucket{selector}))"
    )


def target(
    expr: str, legend: str = "", instant: bool = False, ref_id: str = "A"
) -> Target:
    # Convert local placeholders to the Clinic physical-cluster selector.
    expr = expr.replace('job="tidb-tikv",tidb_cluster=~"[0-9]+"', TIKV)
    result = common_target(expr=expr, legend_format=legend, data_source=DATASOURCE)
    result.instant = instant
    result.refId = ref_id
    return result


def panel_json(panel) -> dict:
    """Serialize a grafanalib panel while keeping this dashboard as plain JSON."""
    result = json.loads(json.dumps(panel, cls=DashboardEncoder))
    defaults = result.get("fieldConfig", {}).get("defaults", {})
    thresholds = getattr(panel, "_shared_thresholds", None)
    if thresholds:
        defaults["thresholds"] = {"mode": "absolute", "steps": thresholds}
    if getattr(panel, "_shared_bars", False):
        defaults["custom"]["showPoints"] = "never"
        defaults["custom"]["stacking"] = {"mode": "normal", "group": "A"}
    if "fieldConfig" in result and hasattr(panel, "_shared_overrides"):
        result["fieldConfig"]["overrides"] = panel._shared_overrides
    return result


def set_layout_width(panel: Panel, width: int) -> Panel:
    panel._shared_layout_width = width
    return panel


def panel(
    title: str,
    width: int,
    targets: list[Target],
    *,
    unit: str = "short",
    description: str = "",
    thresholds: list[dict] | None = None,
    legend_placement: str = "right",
    overrides: list[dict] | None = None,
    bars: bool = False,
) -> Panel:
    result = timeseries_panel(
        title=title,
        targets=targets,
        description=description,
        unit=unit,
        draw_style="bars" if bars else "line",
        line_width=0 if bars else 1,
        fill_opacity=80 if bars else 0,
        gradient_mode="none",
        legend_calcs=[],
        legend_display_mode="list",
        legend_placement=legend_placement,
        data_source=DATASOURCE,
    )
    result._shared_thresholds = thresholds
    result._shared_overrides = overrides or []
    result._shared_bars = bars
    return set_layout_width(result, width)


def graph(
    title: str,
    width: int,
    targets: list[Target],
    *,
    unit: str = "short",
    description: str,
    axis_label: str | None = None,
    right_axis: YAxis | None = None,
    stacked: bool = False,
    legend_values: bool = True,
    tooltip_sort: int = 0,
    overrides: list[dict] | None = None,
    alias_colors: dict[str, str] | None = None,
) -> Panel:
    result = common_graph_panel(
        title=title,
        targets=targets,
        description=description,
        yaxes=YAxes(
            left=YAxis(format=unit, label=axis_label, min=0),
            right=right_axis or YAxis(format="short", show=False),
        ),
        legend=Legend(
            current=legend_values,
            max=legend_values,
            values=legend_values,
            alignAsTable=legend_values,
            rightSide=True,
        ),
        tooltip=Tooltip(shared=True, sort=tooltip_sort, valueType="individual"),
        fill=4 if stacked else 0,
        stack=stacked,
        series_overrides=overrides or [],
        null_point_mode="null",
        data_source=DATASOURCE,
    )
    result.aliasColors = alias_colors or {}
    return set_layout_width(result, width)


def stat(
    title: str,
    expr: str,
    unit: str = "short",
    width: int = 6,
) -> Panel:
    result = common_stat_panel(
        title=title,
        targets=[target(expr)],
        description="",
        format=unit,
        graph_mode="none",
        data_source=DATASOURCE,
    )
    result.orientation = "horizontal"
    return set_layout_width(result, width)


@dataclass(frozen=True)
class Section:
    title: str


def render_panels(items: list[Section | Panel]) -> list[dict]:
    """Lay out dashboard rows from panel order and relative width hints."""
    layouts: list[Layout] = []
    current: Layout | None = None
    row: list[Panel] = []
    row_width = 0

    def flush_row() -> None:
        nonlocal row, row_width
        if not row:
            return
        assert current is not None
        assert row_width == Layout.ROW_WIDTH, f"incomplete dashboard row: {row_width}"
        assert len({panel._shared_layout_width for panel in row}) == 1
        current.row(row)
        row = []
        row_width = 0

    for item in items:
        if isinstance(item, Section):
            flush_row()
            current = Layout(title=item.title, collapsed=False)
            layouts.append(current)
            continue

        assert current is not None, "a section must precede its panels"
        width = item._shared_layout_width
        if row_width + width > Layout.ROW_WIDTH:
            flush_row()
        row.append(item)
        row_width += width
        if row_width == Layout.ROW_WIDTH:
            flush_row()
    flush_row()

    result: list[dict] = []
    next_y = 0
    reserved_ids = {
        item.id for item in items if isinstance(item, Panel) and item.id is not None
    }
    panel_ids = (panel_id for panel_id in count(1) if panel_id not in reserved_ids)
    for layout in layouts:
        row_panel = layout.row_panel
        children = list(row_panel.panels)
        row_panel.panels = []
        row_panel.id = next(panel_ids)
        row_panel.gridPos = GridPos(x=0, y=next_y, w=Layout.ROW_WIDTH, h=1)
        result.append(panel_json(row_panel))
        for child in children:
            if child.id is None:
                child.id = next(panel_ids)
            child.gridPos = GridPos(
                x=child.gridPos.x,
                y=child.gridPos.y + next_y + 1,
                w=child.gridPos.w,
                h=child.gridPos.h,
            )
            result.append(panel_json(child))
        next_y += layout.current_row_y_pos + 1
    return result


def rate(metric: str, selector: str) -> str:
    return f"rate({metric}{{{selector}}}[{RATE}])"


def sum_rate(metric: str, selector: str, group_by: str) -> str:
    return f"sum by ({group_by}) ({rate(metric, selector)})"


def quantile(buckets: str) -> str:
    return f"histogram_quantile($optional_quantile, {buckets})"


def keyspace_mapping() -> str:
    """Return one selected KSID per name, with values normalized to one."""
    labels = "keyspace_id, keyspace_name"
    matchers = 'keyspace_id=~"[0-9]+",keyspace_name=~".+"'

    def samples(selection: str = "") -> str:
        # Tenant activity carries the shared pool and logical cluster IDs.
        # Dedicated series can lack the shared pool label.
        shared = f'{KEYSPACE_LAST_ACTIVE_TS}{{sharedpool_id="$tidb_cluster",{matchers}{selection}}}'
        dedicated = f'{KEYSPACE_LAST_ACTIVE_TS}{{{POOL},sharedpool_id="",{matchers}{selection}}}'
        return f"({shared} or {dedicated})"

    # Deduplicate pools and stores. If a name has two IDs, choose the ID with
    # the most recent activity before applying the KSID selection.
    latest = f"topk by (keyspace_name) (1, max by ({labels}) ({samples()}))"
    selected = samples(KEYSPACE_SELECTION)
    return f"group by ({labels}) ({latest} and on ({labels}) {selected})"


def is_all_selected(selection: str, all_value: str) -> str:
    """Return a series only if the interpolated selection equals the All value."""
    return (
        f'label_replace(vector(1), "selection", "{selection}", "__name__", ".*")'
        f' and on (selection) label_replace(vector(1), "selection", "{all_value}", "__name__", ".*")'
    )


def filter_tikv_stores(rates: str) -> str:
    """Keep TiDB samples sent to the selected TiKV instances."""
    # PD addresses start with the TiKV Pod name and can include a DNS suffix and port.
    stores = (
        f'group by (store) (pd_scheduler_store_status{{{POOL},type="region_count",'
        'store!="",address=~"($tikv_instance)([.:].*)?"})'
    )
    # All must include stores with RPC samples even when PD has no mapping for them.
    all_instances = is_all_selected("$tikv_instance", TIKV_ALL)
    return (
        f"(({rates}) and on() ({all_instances}))"
        f" or on() (({rates}) and on (store) {stores})"
    )


def tenant_rate(
    metric: str,
    matchers: str = "",
    dimensions: str = "",
    *,
    filter_by_tikv: bool = False,
) -> str:
    """Aggregate TiDB samples by KSID and keep unmapped names in the All view."""
    source_dimensions = dimensions + (", store" if filter_by_tikv else "")
    shared = sum_rate(
        metric, LOGICAL + matchers, "tidb_cluster_id, keyspace_name" + source_dimensions
    )
    dedicated = rate(
        metric,
        'sharedpool_id="",keyspace_name!="",kubernetes_namespace=~".+"' + matchers,
    )
    namespaces = (
        "group by (k8s_cluster, kubernetes_namespace) "
        f'(tikv_engine_size_bytes{{{POOL},kubernetes_namespace=~".+"}})'
    )
    # TiDB reports the actual SYSTEM keyspace name. Use the logical cluster ID
    # only for series that lack a keyspace name.
    shared_names = f'label_join({shared}, "keyspace_lookup", ";", "keyspace_name", "tidb_cluster_id")'
    rates = (
        f'label_replace({shared_names}, "keyspace_name", "$1", "keyspace_lookup", ";(.+)")'
        f" or on() sum by (keyspace_name{source_dimensions}) "
        f"({dedicated} and on (k8s_cluster, kubernetes_namespace) {namespaces})"
    )
    if filter_by_tikv:
        rates = filter_tikv_stores(rates)
    mapping = keyspace_mapping()
    mapped = (
        f"sum by (keyspace_id{dimensions}) (({rates}) "
        f"* on (keyspace_name) group_left (keyspace_id) ({mapping}))"
    )
    all_keyspaces = is_all_selected("$keyspace_id", KEYSPACE_ALL)
    unmapped = (
        f"sum by (keyspace_name{dimensions}) "
        f"((({rates}) unless on (keyspace_name) ({mapping})) and on() ({all_keyspaces}))"
    )
    unmapped_display = (
        f'label_replace({unmapped}, "keyspace_display", "$1 · unmapped", '
        '"keyspace_name", "(.+)")'
    )
    return (
        f'{mapped} or label_replace({unmapped_display}, "keyspace_display", "SYSTEM", '
        '"keyspace_name", "SYSTEM")'
    )


def label_tail(expr: str) -> str:
    return f'label_replace({expr}, "keyspace_display", "Tail", "keyspace_id", "tail")'


def keyspace_target(
    expr: str,
    legend: str = "{{keyspace_display}}",
    ref_id: str = "A",
    *,
    hide: bool = False,
) -> Target:
    display = (
        f'label_replace(label_replace({expr}, "keyspace_display", "KSID-$1", "keyspace_id", "([0-9]+)"), '
        '"keyspace_display", "SYSTEM", "keyspace_id", "16777214")'
    )
    result = target(label_tail(display), legend, ref_id=ref_id)
    result.hide = hide
    return result


def keyspace_quantile_panel(
    title: str,
    metric: str,
    description: str,
    *,
    unit: str = "s",
    by_type: bool = False,
    selector: str = FAIR,
) -> Panel:
    dimensions = "keyspace_id, type, le" if by_type else "keyspace_id, le"
    legend = "{{keyspace_display}} · {{type}}" if by_type else "{{keyspace_display}}"
    return graph(
        f"{title} ($optional_quantile)",
        12,
        [
            keyspace_target(
                quantile(sum_rate(metric + "_bucket", selector, dimensions)), legend
            )
        ],
        unit=unit,
        description=description,
    )


def tikv_cpu_breakdown() -> Panel:
    quota = f"tikv_server_cpu_cores_quota{{{TIKV}}}"
    cpu = {
        "Total CPU": sum_rate("process_cpu_seconds_total", TIKV, "instance")
        + f" and on (instance) {quota}",
        "Read pool CPU": sum_rate(
            "tikv_thread_cpu_seconds_total",
            TIKV + ',name=~"unified[-_]read[-_]pool.*"',
            "instance",
        ),
        "Scheduler pool CPU": sum_rate(
            "tikv_thread_cpu_seconds_total",
            TIKV + ',name=~"sched_tokio_pool.*|sched_yatp_pool.*|sched_background.*"',
            "instance",
        ),
        "gRPC pool CPU": sum_rate(
            "tikv_thread_cpu_seconds_total", TIKV + ',name=~"grpc.*"', "instance"
        ),
        "Global CPU ratio": f"avg by (instance) (tikv_cpu_usage_monitor_global_ratio{{{TIKV}}})",
    }
    by_instance = " or ".join(
        f'label_replace({expr}, "metric", "{name}", "instance", ".+")'
        for name, expr in cpu.items()
    )
    return graph(
        "TiKV CPU",
        12,
        [
            target(by_instance, "{{instance}} · {{metric}}"),
            target(f"max({quota})", "max-quota", ref_id="B"),
            target(f"min({quota})", "min-quota", ref_id="C"),
        ],
        unit="none",
        axis_label="CPU (cores)",
        right_axis=YAxis(format="percentunit", label="Global read CPU ratio", min=0),
        alias_colors={"max-quota": "#EF843C", "min-quota": "#E24D42"},
        description="Process, read pool, scheduler and gRPC CPU by TiKV instance, with the maximum and minimum CPU quotas. The right axis shows monitored read CPU relative to the global read CPU budget.",
        overrides=[
            {
                "alias": "/ · Global CPU ratio$/",
                "yaxis": 2,
                "dashes": True,
                "linewidth": 1,
                "dashLength": 5,
                "spaceLength": 3,
            }
        ],
    )


def keyspaces_table() -> Panel:
    mapping = target(keyspace_mapping(), instant=True)
    mapping.format = "table"
    return set_layout_width(
        Table(
            # Use a new ID so inserting the table preserves existing panel links.
            id=48,
            title="Keyspaces",
            dataSource=DATASOURCE,
            targets=[mapping],
            transformations=[
                {
                    "id": "organize",
                    "options": {
                        "excludeByName": {"Time": True, "Value": True},
                        "indexByName": {"keyspace_id": 0, "keyspace_name": 1},
                        "renameByName": {
                            "keyspace_id": "Keyspace ID",
                            "keyspace_name": "Keyspace Name",
                        },
                    },
                }
            ],
        ),
        12,
    )


def read_pool_usage_panels() -> list[Panel]:
    def off_cpu_by_keyspace(selector: str) -> str:
        return (
            sum_rate(READ_WALL, selector, "instance, keyspace_id")
            + " - "
            + sum_rate(READ_CPU + "_sum", selector, "instance, keyspace_id")
        )

    thread_cpu = rate(
        "tikv_thread_cpu_seconds_total", TIKV + ',name=~"unified[-_]read[-_]pool.*"'
    )
    cpu = sum_rate(READ_CPU + "_sum", TENANT_READ_POOL_SELECTED, "instance")
    rpc = sum_rate(RPC_CPU + "_sum", TENANT_READ_POOL_SELECTED, "instance")
    off_cpu = off_cpu_by_keyspace(TENANT_READ_POOL_SELECTED)
    tenant_and_tail_off_cpu = off_cpu_by_keyspace(TENANT_AND_TAIL_READ_POOL_SELECTED)
    all_tenant_cpu = sum_rate(READ_CPU + "_sum", TENANT_READ_POOL, "instance")
    all_read_cpu = sum_rate(READ_CPU + "_sum", READ_POOL, "instance")
    # Use zero for missing selected RPC series only on stores where RPC CPU is
    # reported or the BatchCommands streams are known to run on gRPC completion queues.
    rpc_coverage = (
        f"(group by (instance) ({rate(RPC_CPU + '_sum', READ_POOL)}) "
        f'or on (instance) (group by (instance) ({STREAM_TASKS}{{{TIKV},pool="grpc_cq"}}) '
        f'unless on (instance) (max by (instance) (max_over_time({STREAM_TASKS}{{{TIKV},pool="rpc_worker"}}[{RATE}])) > 0)))'
    )
    rpc_by_type = sum_rate(RPC_CPU + "_sum", TENANT_READ_POOL_SELECTED, "type")
    zero_rpc = (
        f"(sum(0 * {cpu}) unless on() ({cpu} unless on (instance) {rpc_coverage})) "
        '* on() group_right() (label_replace(vector(1), "type", "stream_recv", "__name__", ".*") '
        'or label_replace(vector(1), "type", "stream_send", "__name__", ".*"))'
    )
    level = rate("tikv_multilevel_level_elapsed", READ_POOL + ',level="total"')
    reference_line = {
        "stack": False,
        "fill": 0,
        "linewidth": 2,
        "zindex": 1,
    }
    return [
        graph(
            "YATP read pool time by tenant",
            12,
            [
                keyspace_target(
                    sum_rate(
                        READ_CPU + "_sum",
                        TENANT_AND_TAIL_READ_POOL_SELECTED,
                        "keyspace_id",
                    ),
                    "{{keyspace_display}} · CPU",
                ),
                keyspace_target(
                    f"sum by (keyspace_id) ({tenant_and_tail_off_cpu})",
                    "{{keyspace_display}} · Off-CPU",
                    ref_id="B",
                ),
            ],
            stacked=True,
            tooltip_sort=2,
            axis_label="Time (s/s)",
            description="CPU and off-CPU time per second by keyspace ID. Tail aggregates shared lanes when all keyspace IDs are selected. Off-CPU is poll wall time minus poll CPU time.",
        ),
        graph(
            "YATP read pool time by workload",
            12,
            [
                target(
                    f"sum({cpu} - ({rpc} or on (instance) ((0 * {cpu}) and on (instance) {rpc_coverage})))",
                    "Keyspace · Read task CPU",
                ),
                target(
                    f"{rpc_by_type} or on (type) ({zero_rpc})",
                    "Keyspace · RPC worker CPU · {{type}}",
                    ref_id="B",
                ),
                target(f"sum({off_cpu})", "Keyspace · Off-CPU", ref_id="C"),
                target(
                    f"sum(sum by (instance) ({thread_cpu}) - ({all_tenant_cpu} or (0 * {all_read_cpu})))",
                    "Unattributed · CPU",
                    ref_id="D",
                ),
                target(f"sum({level}) / 1000000", "YATP use level · total", ref_id="E"),
                target(f"sum({thread_cpu})", "Read pool CPU · total", ref_id="F"),
            ],
            stacked=True,
            tooltip_sort=2,
            axis_label="Time (s/s)",
            description="Read-task CPU excludes RPC-worker CPU. Keyspace off-CPU is poll wall time minus poll CPU. Unattributed CPU and both reference lines cover the entire selected read pool.",
            overrides=[
                {
                    "alias": "YATP use level · total",
                    **reference_line,
                    "dashes": True,
                    "dashLength": 5,
                    "spaceLength": 3,
                },
                {"alias": "Read pool CPU · total", **reference_line},
            ],
        ),
    ]


def scheduler_pool_panels() -> list[Panel]:
    scheduler_cpu = sum_rate(READ_CPU + "_sum", SCHEDULER_FAIR, "keyspace_id")
    scheduler_wall = sum_rate(READ_WALL, SCHEDULER_FAIR, "keyspace_id")
    scheduler_polls = sum_rate(READ_CPU + "_count", SCHEDULER_FAIR, "keyspace_id")
    return [
        graph(
            "Write Scheduler Pool Time by Tenant",
            12,
            [
                keyspace_target(
                    sum_rate(
                        READ_CPU + "_sum",
                        TENANT_AND_TAIL_SCHEDULER_POOL_SELECTED,
                        "keyspace_id",
                    ),
                    "{{keyspace_display}} · CPU",
                ),
                keyspace_target(
                    "sum by (keyspace_id) ("
                    + sum_rate(
                        READ_WALL,
                        TENANT_AND_TAIL_SCHEDULER_POOL_SELECTED,
                        "keyspace_id",
                    )
                    + " - "
                    + sum_rate(
                        READ_CPU + "_sum",
                        TENANT_AND_TAIL_SCHEDULER_POOL_SELECTED,
                        "keyspace_id",
                    )
                    + ")",
                    "{{keyspace_display}} · Off-CPU",
                    ref_id="B",
                ),
            ],
            stacked=True,
            tooltip_sort=2,
            axis_label="Time (s/s)",
            description="Write scheduler task CPU and off-CPU time per second by tenant. Tail aggregates shared lanes when all keyspace IDs are selected.",
        ),
        keyspace_quantile_panel(
            "Write Scheduler Pool Fair Queue Length",
            "tikv_yatp_pool_keyspace_fair_queue_length",
            "Queued task slices observed when a slice enters the write scheduler fair queue.",
            unit="short",
            selector=SCHEDULER_FAIR,
        ),
        keyspace_quantile_panel(
            "Write Scheduler Pool Fair Queue Task Slice Waits",
            "tikv_yatp_pool_keyspace_fair_queue_task_slice_waits",
            "Number of other task slices popped while a task slice waits in the write scheduler fair queue.",
            unit="short",
            selector=SCHEDULER_FAIR,
        ),
        graph(
            "Write Scheduler Pool Task Slice CPU Time ($optional_quantile)",
            12,
            [
                keyspace_target(
                    quantile(
                        sum_rate(
                            READ_CPU + "_bucket", SCHEDULER_FAIR, "keyspace_id, le"
                        )
                    )
                )
            ],
            unit="s",
            description="CPU time spent polling a write scheduler task.",
        ),
        keyspace_quantile_panel(
            "Write Scheduler Pool Task Slice Schedule Interval",
            "tikv_yatp_pool_keyspace_fair_queue_task_slice_schedule_interval_seconds",
            "Time from the later of the keyspace’s previous pop and the current enqueue to the current pop in the write scheduler pool.",
            selector=SCHEDULER_FAIR,
        ),
        graph(
            "Write Scheduler Pool Task Slice Dispatch Wait Time ($optional_quantile)",
            12,
            [
                keyspace_target(
                    quantile(
                        f"sum by (keyspace_id, le) ({dispatch_wait_buckets(SCHEDULER_FAIR)})"
                    )
                )
            ],
            unit="s",
            description="Enqueue-to-worker-dispatch time for the write scheduler pool, including the first dispatch and excluding suspended time. Older TiKV versions fall back to fair-queue enqueue-to-pop timing.",
        ),
        graph(
            "Write Scheduler Pool Avg Slice Poll Time",
            12,
            [
                keyspace_target(
                    f"{scheduler_cpu} / ({scheduler_polls} > 0)",
                    "CPU · {{keyspace_display}}",
                ),
                keyspace_target(
                    f"clamp_min({scheduler_wall} - {scheduler_cpu}, 0) / ({scheduler_polls} > 0)",
                    "Off-CPU · {{keyspace_display}}",
                    ref_id="B",
                ),
            ],
            unit="s",
            description="Average CPU and off-CPU time per write scheduler poll by keyspace. Off-CPU is poll wall time minus poll CPU time.",
        ),
        graph(
            "Write Scheduler Pool Active Fair Keyspace Groups",
            12,
            [
                target(
                    f"max by (instance) (tikv_yatp_pool_keyspace_fair_queue_group_count{{{SCHEDULER_POOL}}})",
                    "{{instance}}",
                )
            ],
            legend_values=False,
            description="Current number of active keyspace groups in each TiKV write scheduler pool’s fair queue.",
        ),
    ]


def resource_control_panels() -> list[Panel]:
    sql_latency = "tidb_server_handle_query_duration_seconds_bucket"
    rpc_latency = "tidb_tikvclient_request_seconds_bucket"
    read_rpc_types = "BatchGet|Cop|Get"
    cpu = sum_rate(READ_CPU + "_sum", FAIR, "keyspace_id")
    wall = sum_rate(READ_WALL, FAIR, "keyspace_id")
    polls = sum_rate(READ_CPU + "_count", FAIR, "keyspace_id")
    # Both CPU histograms have the same bucket boundaries. Subtract RPC polls
    # within each pool, store and keyspace before combining buckets.
    breakdown = "instance, name, keyspace_id, le"
    cpu_buckets = sum_rate(READ_CPU + "_bucket", FAIR, breakdown)
    rpc_buckets = sum_rate(RPC_CPU + "_bucket", FAIR, breakdown)
    read_buckets = (
        f"sum by (keyspace_id, le) (clamp_min({cpu_buckets} "
        f"- on ({breakdown}) ({rpc_buckets} or on ({breakdown}) (0 * {cpu_buckets})), 0))"
    )
    codec_attempts = sum_rate("tikv_rpc_worker_heavy_codec_total", FAIR, "keyspace_id")
    codec_backlog = sum_rate(
        "tikv_rpc_worker_heavy_codec_backlog_at_entry_total", FAIR, "keyspace_id"
    )
    codec_skips = sum_rate(
        "tikv_rpc_worker_heavy_codec_offload_skipped_total",
        TIKV + ',keyspace_id=~"$keyspace_id|^$"',
        "keyspace_id, type, reason",
    )
    codec_skips = (
        f'label_replace(label_replace({codec_skips}, "keyspace_display", "KSID-$1", "keyspace_id", "([0-9]+)"), '
        '"keyspace_display", "Unknown keyspace", "keyspace_id", "^$")'
    )
    return [
        keyspaces_table(),
        tikv_cpu_breakdown(),
        graph(
            "QPS by tenant",
            12,
            [
                keyspace_target(
                    tenant_rate("tidb_server_query_total", ',result="OK"'),
                )
            ],
            unit="ops",
            tooltip_sort=2,
            description="Successful SQL queries per second by tenant.",
        ),
        graph(
            "Latency by tenant ($optional_quantile)",
            12,
            [
                keyspace_target(
                    quantile(tenant_rate(sql_latency, dimensions=", le")),
                )
            ],
            unit="s",
            tooltip_sort=2,
            description="SQL query latency at the selected quantile by tenant.",
        ),
        graph(
            "SQL Read and Write Latency by tenant ($optional_quantile)",
            12,
            [
                keyspace_target(
                    quantile(tenant_rate(sql_latency, ',sql_type="Select"', ", le")),
                    "{{keyspace_display}} · Read",
                ),
                keyspace_target(
                    quantile(
                        tenant_rate(
                            sql_latency,
                            ',sql_type=~"Update|Insert|Delete|Commit"',
                            ", le",
                        )
                    ),
                    "{{keyspace_display}} · Write",
                    ref_id="B",
                ),
            ],
            unit="s",
            tooltip_sort=2,
            description="Read covers Select. Write combines Update, Insert, Delete and Commit samples before calculating the quantile.",
        ),
        graph(
            "TiKV RPC Latency by tenant ($optional_quantile)",
            12,
            [
                keyspace_target(
                    quantile(
                        tenant_rate(
                            rpc_latency,
                            f',type=~"{read_rpc_types}"',
                            ", type, le",
                            filter_by_tikv=True,
                        )
                    ),
                    "{{keyspace_display}} · {{type}}",
                ),
                keyspace_target(
                    quantile(
                        tenant_rate(
                            "tidb_tikvclient_rpc_net_latency_seconds_bucket",
                            ',scope="false"',
                            ", le",
                            filter_by_tikv=True,
                        )
                    ),
                    "{{keyspace_display}} · Network latency",
                    ref_id="B",
                    hide=True,
                ),
                keyspace_target(
                    quantile(
                        tenant_rate(
                            rpc_latency,
                            f',type!~"{read_rpc_types}",type!=""',
                            ", type, le",
                            filter_by_tikv=True,
                        )
                    ),
                    "{{keyspace_display}} · {{type}}",
                    ref_id="C",
                    hide=True,
                ),
            ],
            unit="s",
            tooltip_sort=2,
            description="RPC round-trip latency observed by TiDB for the selected TiKV instances, by tenant and request type. BatchGet, Cop and Get are shown by default. Other RPC types and network latency can be enabled in the panel queries. Network latency subtracts TiKV RPC wall time from the duration of non-internal requests that report server timing.",
            overrides=[
                {
                    "alias": "/ · Network latency$/",
                    "dashes": True,
                    "linewidth": 2,
                    "dashLength": 5,
                    "spaceLength": 3,
                }
            ],
        ),
        *read_pool_usage_panels(),
        keyspace_quantile_panel(
            "YATP read pool Fair Queue Length",
            "tikv_yatp_pool_keyspace_fair_queue_length",
            "Queued task slices observed when a slice enters the fair queue.",
            unit="short",
        ),
        keyspace_quantile_panel(
            "YATP read pool Fair Queue Task Slice Waits",
            "tikv_yatp_pool_keyspace_fair_queue_task_slice_waits",
            "Number of other task slices popped while a task slice waits in the fair queue.",
            unit="short",
        ),
        graph(
            "YATP read pool Task Slice CPU Time excluding RPC Workers ($optional_quantile)",
            12,
            [keyspace_target(quantile(read_buckets))],
            unit="s",
            description="CPU time spent polling a read task. RPC worker poll samples are subtracted from the CPU histogram before calculating the quantile.",
        ),
        keyspace_quantile_panel(
            "YATP read pool Task Slice Schedule Interval",
            "tikv_yatp_pool_keyspace_fair_queue_task_slice_schedule_interval_seconds",
            "Time from the later of the keyspace’s previous pop and the current enqueue to the current pop.",
        ),
        keyspace_quantile_panel(
            "YATP read pool RPC Worker Slice Poll CPU Time",
            RPC_CPU,
            "CPU time spent in one RPC worker poll, by keyspace and task type.",
            by_type=True,
        ),
        graph(
            "YATP read pool Task Slice Dispatch Wait Time ($optional_quantile)",
            12,
            [
                keyspace_target(
                    quantile(f"sum by (keyspace_id, le) ({dispatch_wait_buckets()})")
                )
            ],
            unit="s",
            description="Enqueue-to-worker-dispatch time, including the first dispatch and excluding suspended time. For older TiKV versions, the panel uses fair-queue enqueue-to-pop timing.",
        ),
        graph(
            "YATP read pool Avg Slice Poll Time",
            12,
            [
                keyspace_target(f"{cpu} / ({polls} > 0)", "CPU · {{keyspace_display}}"),
                keyspace_target(
                    f"clamp_min({wall} - {cpu}, 0) / ({polls} > 0)",
                    "Off-CPU · {{keyspace_display}}",
                    ref_id="B",
                ),
            ],
            unit="s",
            description="Average CPU and off-CPU time per poll by keyspace. Off-CPU is poll wall time minus poll CPU time.",
        ),
        graph(
            "YATP read pool Heavy Codec Attempt Rate",
            12,
            [keyspace_target(codec_attempts)],
            unit="ops",
            axis_label="Attempts/s",
            description="Rate of heavy codec attempts entering offload admission, including later cancellations, submission failures, and inline fallbacks.",
        ),
        graph(
            "YATP read pool Heavy Codec Average Backlog at Entry",
            12,
            [keyspace_target(f"{codec_backlog} / ({codec_attempts} > 0)")],
            axis_label="Tasks",
            description="Mean number of tasks waiting for or holding a keyspace backlog permit when an offload attempt begins, excluding the entering attempt.",
        ),
        keyspace_quantile_panel(
            "YATP read pool Heavy Codec Permit Wait Time",
            "tikv_rpc_worker_heavy_codec_permit_wait_duration_seconds",
            "Combined wait for keyspace backlog and global execution permits, excluding immediate acquisitions and worker queueing.",
        ),
        keyspace_quantile_panel(
            "YATP read pool Heavy Codec Message Size",
            "tikv_rpc_worker_heavy_codec_bytes",
            "Actual bytes processed by the heavy codec path, by keyspace and codec type. Decode measures request input and encode measures serialized response size.",
            unit="bytes",
            by_type=True,
        ),
        graph(
            "YATP read pool Heavy Codec Offload Skipped Rate",
            12,
            [
                target(
                    label_tail(codec_skips),
                    "{{keyspace_display}} · {{type}} · {{reason}}",
                )
            ],
            unit="ops",
            axis_label="Fallbacks/s",
            description="Rate of eligible heavy codecs routed to inline execution, by codec type and reason. Unknown keyspace series remain visible for every selection.",
        ),
        graph(
            "BatchCommands Active Streams by Pool and Type",
            12,
            [
                target(
                    f"sum by (instance, pool, type) ({STREAM_TASKS}{{{TIKV}}})",
                    "{{instance}} · {{pool}} · {{type}}",
                )
            ],
            axis_label="Active stream tasks",
            description="Active BatchCommands stream tasks on selected TiKV instances. Each connection can contribute one receive task and one send task.",
        ),
        graph(
            "YATP read pool Active Fair Keyspace Groups",
            12,
            [
                target(
                    f"max by (instance) (tikv_yatp_pool_keyspace_fair_queue_group_count{{{READ_POOL}}})",
                    "{{instance}}",
                )
            ],
            legend_values=False,
            description="Current number of active keyspace groups in each TiKV read pool’s fair queue.",
        ),
        *scheduler_pool_panels(),
    ]


def dashboard() -> dict:
    tidb_cluster_query = (
        'label_values(tikv_engine_size_bytes{k8s_cluster="$k8s_cluster"}, tidb_cluster)'
    )
    latency_thresholds = [
        {"color": "green", "value": None},
        {"color": "yellow", "value": 0.1},
        {"color": "red", "value": 0.5},
    ]
    panels = [
        Section("TiDB By ClusterID"),
        stat(
            "Clusters",
            "count(count by (tidb_cluster_id) (tidb_server_query_total{"
            + LOGICAL
            + "}))",
            width=4,
        ),
        stat(
            "QPS",
            "sum(rate(tidb_server_query_total{"
            + LOGICAL
            + ',result="OK"}['
            + RATE
            + "]))",
            "ops",
            4,
        ),
        stat(
            "P99 latency",
            "histogram_quantile(0.99, sum(rate(tidb_server_handle_query_duration_seconds_bucket{"
            + LOGICAL
            + "}["
            + RATE
            + "])) by (le))",
            "s",
            4,
        ),
        stat(
            "Error QPS",
            "sum(rate(tidb_server_query_total{"
            + LOGICAL
            + ',result="Error"}['
            + RATE
            + "]))",
            "ops",
            4,
        ),
        stat(
            "RU / s",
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
            "Connections",
            "sum(tidb_server_connections{" + LOGICAL + "})",
            "short",
            4,
        ),
        panel(
            "TiDB Server CPU utilization by cluster",
            12,
            [
                target(
                    "topk(10, sum by (tidb_cluster_id) (rate(process_cpu_seconds_total{"
                    + TIDB_PROCESS
                    + "}["
                    + RATE
                    + "])) / sum by (tidb_cluster_id) (tidb_server_maxprocs{"
                    + LOGICAL
                    + "}))",
                    "cluster-{{tidb_cluster_id}}",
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
            "TiDB Server status by cluster",
            12,
            [
                target(
                    "topk(10, sum by (tidb_cluster_id) (up{" + TIDB_PROCESS + "}))",
                    "up · cluster-{{tidb_cluster_id}}",
                ),
                target(
                    "topk(10, count by (tidb_cluster_id) (up{"
                    + TIDB_PROCESS
                    + "}) - sum by (tidb_cluster_id) (up{"
                    + TIDB_PROCESS
                    + "}))",
                    "down · cluster-{{tidb_cluster_id}}",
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
        panel(
            "QPS by cluster",
            12,
            [
                target(
                    "topk(10, sum by (tidb_cluster_id) (rate(tidb_server_query_total{"
                    + LOGICAL
                    + ',result="OK"}['
                    + RATE
                    + "])))",
                    "cluster-{{tidb_cluster_id}}",
                )
            ],
            unit="ops",
            description="Successful SQL throughput by logical cluster. All-cluster views are capped at Top 10; select a cluster for exact drill-down.",
        ),
        panel(
            "Latency by cluster",
            12,
            [
                target(
                    "topk(10, histogram_quantile(0.99, sum(rate(tidb_server_handle_query_duration_seconds_bucket{"
                    + LOGICAL
                    + "}["
                    + RATE
                    + "])) by (tidb_cluster_id, le)))",
                    "P99 · cluster-{{tidb_cluster_id}}",
                ),
                target(
                    "topk(10, histogram_quantile(0.90, sum(rate(tidb_server_handle_query_duration_seconds_bucket{"
                    + LOGICAL
                    + "}["
                    + RATE
                    + "])) by (tidb_cluster_id, le)))",
                    "P90 · cluster-{{tidb_cluster_id}}",
                    ref_id="B",
                ),
            ],
            unit="s",
            description="Operational thresholds: green below 100 ms, yellow below 500 ms, red at or above 500 ms. Tune to the cluster SLA when one is defined.",
            thresholds=latency_thresholds,
        ),
        panel(
            "Error QPS by cluster",
            12,
            [
                target(
                    "topk(10, sum by (tidb_cluster_id) (rate(tidb_server_query_total{"
                    + LOGICAL
                    + ',result="Error"}['
                    + RATE
                    + "])))",
                    "cluster-{{tidb_cluster_id}}",
                )
            ],
            unit="ops",
            description="Failed SQL throughput by logical cluster, capped at Top 10 for the all-cluster view.",
            bars=True,
        ),
        panel(
            "Slow queries by cluster",
            12,
            [
                target(
                    "topk(10, sum by (tidb_cluster_id) (rate(tidb_server_slow_query_process_duration_seconds_count{"
                    + LOGICAL
                    + "}["
                    + RATE
                    + "])))",
                    "cluster-{{tidb_cluster_id}}",
                )
            ],
            unit="ops",
            description="New slow queries per second by logical cluster, capped at Top 10 for the all-cluster view.",
            bars=True,
        ),
        panel(
            "Affected rows by cluster",
            12,
            [
                target(
                    "topk(10, sum by (tidb_cluster_id) (rate(tidb_executor_affected_rows{"
                    + LOGICAL
                    + "}["
                    + RATE
                    + "])))",
                    "cluster-{{tidb_cluster_id}}",
                )
            ],
            unit="rows/s",
            description="Rows changed by each logical cluster across SQL types, capped at Top 10.",
        ),
        panel(
            "Idle in transaction P99",
            12,
            [
                target(
                    "topk(10, histogram_quantile(0.99, sum by (tidb_cluster_id, le) (rate(tidb_server_conn_idle_duration_seconds_bucket{"
                    + LOGICAL
                    + ',in_txn="1"}['
                    + RATE
                    + "]))))",
                    "cluster-{{tidb_cluster_id}}",
                )
            ],
            unit="s",
            description="P99 connection idle duration while a transaction remains open, by logical cluster.",
            thresholds=latency_thresholds,
        ),
        panel(
            "RU read / write by cluster",
            8,
            [
                target(
                    "topk(10, sum by (keyspace_name) (rate(resource_manager_resource_unit_read_request_unit_sum{"
                    + PD
                    + ',type="tp"}['
                    + RATE
                    + "])))",
                    "read · keyspace-{{keyspace_name}}",
                ),
                target(
                    "topk(10, sum by (keyspace_name) (rate(resource_manager_resource_unit_write_request_unit_sum{"
                    + PD
                    + ',type="tp"}['
                    + RATE
                    + "])))",
                    "write · keyspace-{{keyspace_name}}",
                    ref_id="B",
                ),
            ],
            unit="ops",
            description="Read and write RU consumption rate by logical cluster in the shared PD resource manager.",
        ),
        panel(
            "RU / query by cluster",
            8,
            [
                target(
                    "topk(10, (sum by (keyspace_name) (rate(resource_manager_resource_unit_read_request_unit_sum{"
                    + PD
                    + ',type="tp"}['
                    + RATE
                    + "]) + rate(resource_manager_resource_unit_write_request_unit_sum{"
                    + PD
                    + ',type="tp"}['
                    + RATE
                    + "]))) / on (keyspace_name) sum by (keyspace_name) (rate(tidb_session_resource_group_query_total{"
                    + LOGICAL
                    + "}["
                    + RATE
                    + "])))",
                    "keyspace-{{keyspace_name}}",
                )
            ],
            unit="short",
            description="RU efficiency by logical cluster. A rise while QPS is stable points to a more expensive query mix.",
        ),
        panel(
            "Cop response throughput by cluster",
            8,
            [
                target(
                    "topk(10, sum by (tidb_cluster_id) (rate(tidb_ruv2_tikv_coprocessor_response_bytes{"
                    + LOGICAL
                    + "}["
                    + RATE
                    + "])))",
                    "cluster-{{tidb_cluster_id}}",
                )
            ],
            unit="Bps",
            description="Logical coprocessor response bytes returned from TiKV to TiDB by cluster. This is request-level logical throughput, not physical disk IO.",
        ),
        Section("TiKV Overview"),
        panel(
            "TiKV CPU",
            12,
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
            "TiKV gRPC latency P99",
            12,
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
            "IO throughput breakdown",
            12,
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
            "Storage & IO wait P99",
            12,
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
            "Thread pool wait P99",
            12,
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
            "Rate-limit wait P99",
            12,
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
        Section("Resource Control & Fairness"),
        *resource_control_panels(),
    ]
    return {
        "uid": "shared-resource-diagnosis",
        "title": "[SharedScope]Shared Resource One Page",
        "tags": ["cluster", "shared-resource", "resource-control", "tidb", "tikv"],
        "timezone": "browser",
        "schemaVersion": 41,
        "version": 1,
        "graphTooltip": 1,
        "refresh": "1m",
        "time": {"from": "now-1h", "to": "now"},
        "templating": {
            "list": [
                {
                    "name": "k8s_cluster",
                    "label": "K8s cluster",
                    "type": "query",
                    "hide": 2,
                    "datasource": DATASOURCE,
                    "definition": "label_values(tikv_engine_size_bytes, k8s_cluster)",
                    "query": {
                        "query": "label_values(tikv_engine_size_bytes, k8s_cluster)",
                        "refId": "StandardVariableQuery",
                    },
                    "includeAll": False,
                    "current": {"selected": True, "text": "", "value": ""},
                    "refresh": 2,
                },
                {
                    "name": "tidb_cluster",
                    "label": "tidb_cluster",
                    "type": "query",
                    "hide": 2,
                    "datasource": DATASOURCE,
                    "definition": tidb_cluster_query,
                    "query": {
                        "query": tidb_cluster_query,
                        "refId": "StandardVariableQuery",
                    },
                    "includeAll": False,
                    "refresh": 2,
                },
                {
                    "name": "cluster_id",
                    "label": "Logical Cluster",
                    "type": "query",
                    "datasource": DATASOURCE,
                    "definition": 'label_values(tidb_server_query_total{sharedpool_id="$tidb_cluster"}, tidb_cluster_id)',
                    "query": {
                        "query": 'label_values(tidb_server_query_total{sharedpool_id="$tidb_cluster"}, tidb_cluster_id)',
                        "refId": "StandardVariableQuery",
                    },
                    "includeAll": True,
                    "allValue": ".+",
                    "multi": True,
                    "current": {"text": "All", "value": ["$__all"]},
                },
                {
                    "name": "keyspace_id",
                    "label": "Keyspace ID",
                    "type": "query",
                    "datasource": DATASOURCE,
                    "definition": KEYSPACE_ID_QUERY,
                    "query": {
                        "query": KEYSPACE_ID_QUERY,
                        "refId": "StandardVariableQuery",
                    },
                    "includeAll": True,
                    "allValue": KEYSPACE_ALL,
                    "multi": True,
                    "current": {"text": "All", "value": ["$__all"]},
                    "sort": 1,
                },
                {
                    "name": "tikv_instance",
                    "label": "TiKV instance",
                    "type": "query",
                    "datasource": DATASOURCE,
                    "definition": 'label_values(tikv_engine_size_bytes{k8s_cluster="$k8s_cluster",tidb_cluster="$tidb_cluster"}, instance)',
                    "query": {
                        "query": 'label_values(tikv_engine_size_bytes{k8s_cluster="$k8s_cluster",tidb_cluster="$tidb_cluster"}, instance)',
                        "refId": "StandardVariableQuery",
                    },
                    "includeAll": True,
                    "allValue": TIKV_ALL,
                    "multi": True,
                    "current": {"text": "All", "value": ["$__all"]},
                    "sort": 1,
                },
                {
                    "name": "optional_quantile",
                    "label": "Quantile",
                    "type": "custom",
                    "hide": 0,
                    "includeAll": False,
                    "multi": False,
                    "query": ",".join(QUANTILES),
                    "current": {"selected": True, "text": "0.99", "value": "0.99"},
                    "options": [
                        {"selected": value == "0.99", "text": value, "value": value}
                        for value in QUANTILES
                    ],
                },
                {
                    "name": "shared_resource_scope",
                    "label": "Shared resource scope",
                    "type": "constant",
                    "hide": 2,
                    "query": "resource_pool",
                    "current": {
                        "selected": True,
                        "text": "resource_pool",
                        "value": "resource_pool",
                    },
                    "options": [
                        {
                            "selected": True,
                            "text": "resource_pool",
                            "value": "resource_pool",
                        }
                    ],
                    "skipUrlSync": False,
                },
            ]
        },
        "panels": render_panels(panels),
        "__inputs": [
            {
                "name": "DS_TEST-CLUSTER",
                "label": "Prometheus",
                "type": "datasource",
                "pluginId": "prometheus",
                "pluginName": "Prometheus",
            }
        ],
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("-o", "--output", required=True)
    args = parser.parse_args()
    with open(args.output, "w") as output:
        json.dump(dashboard(), output, indent=2, ensure_ascii=False)
        output.write("\n")
