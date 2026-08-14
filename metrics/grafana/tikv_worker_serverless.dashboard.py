import os
import runpy
import sys

import attr

sys.path.append(os.path.dirname(__file__))

from common import (
    DATASOURCE_INPUT,
    SERVERLESS_PROMQL_POLICY,
    use_promql_policy,
)
from grafanalib.core import GRAPH_TOOLTIP_MODE_SHARED_CROSSHAIR, Dashboard

dashboard_path = os.path.join(os.path.dirname(__file__), "tikv_details.dashboard.py")
serverless_dashboard_path = os.path.join(
    os.path.dirname(__file__), "tikv_details_serverless.dashboard.py"
)
details = runpy.run_path(dashboard_path)
serverless_details = runpy.run_path(serverless_dashboard_path)
with use_promql_policy(SERVERLESS_PROMQL_POLICY):
    panels = [
        details["CloudWorkerService"](
            copr_process_selector='container="cop-worker"',
            tikv_process_selector='container="tikv-worker"',
            cop_worker_prefetch_selectors=[
                'instance=~"$worker_instance"',
                'container="cop-worker"',
            ],
        ),
        details["CloudWorkerNativeBR"](),
        details["CloudWorkerSchemaManager"](),
    ]

worker_ia_policy = attr.evolve(
    SERVERLESS_PROMQL_POLICY,
    default_label_selectors=(
        *SERVERLESS_PROMQL_POLICY.default_label_selectors,
        'container=~"tikv-worker|cop-worker"',
    ),
)
with use_promql_policy(worker_ia_policy):
    panels.insert(0, details["IA"]())

dashboard = Dashboard(
    title="Starter-Essential-TiKV-Worker-for-Clinic",
    uid="tikv-worker-serverless",
    timezone="browser",
    refresh="1m",
    inputs=[
        attr.evolve(DATASOURCE_INPUT, label="o11y-global-data"),
        serverless_details["VARIABLES_DATASOURCE_INPUT"],
    ],
    editable=True,
    templating=serverless_details["ServerlessTemplates"](),
    panels=panels,
    schemaVersion=14,
    graphTooltip=GRAPH_TOOLTIP_MODE_SHARED_CROSSHAIR,
).auto_panel_ids()
