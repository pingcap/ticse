# Copyright 2026 PingCAP, Inc.
"""Topology and resource accounting shared by the renderer and controller."""

from decimal import Decimal, ROUND_CEILING
import re


SHAPES = {"legacy": (3, 2), "2:2:1": (4, 1), "2:2:2": (6, 0),
          "3:3:1": (6, 1), "3:3:3": (9, 0)}
COMPONENTS = ("pd", "tikv", "tidb", "ticdc", "tiflash", "tiproxy")
# A small, fixed functional-test envelope, not a measured capacity limit.
FUNCTIONAL_FULL_PEER_LIMIT = 256
WORKLOAD_PROFILES = {
    "light": {"client": {"cpu": "250m", "memory": "512Mi"},
              "tidb": {"cpu": "1", "memory": "2Gi"}},
    "benchmark": {"client": {"cpu": "2", "memory": "2Gi"},
                  "tidb": {"cpu": "4", "memory": "8Gi"}},
}


def workload_profile_resources(profile):
    """Return a fresh copy of the frozen SQL/driver resource profile."""
    if not isinstance(profile, str) or profile not in WORKLOAD_PROFILES:
        raise ValueError("unsupported workload resource profile")
    return {role: dict(value) for role, value in WORKLOAD_PROFILES[profile].items()}


def validate_workload_pods(bindings, pods, profile):
    """Bind SQL/driver resource observations to the discovered Pod identities."""
    expected = workload_profile_resources(profile)
    if not isinstance(bindings, dict) or set(bindings) != set(expected):
        raise ValueError("workload Pod resource observations are incomplete")
    for role, container in (("client", "benchtoolset"), ("tidb", "tidb")):
        binding = bindings[role]
        if not isinstance(binding, dict):
            raise ValueError("invalid workload Pod binding")
        pod = pods.get(binding.get("pod"))
        if (not isinstance(pod, dict) or not binding.get("uid") or binding["uid"] != pod.get("uid")
                or binding.get("container") != container or container not in pod.get("images", {})):
            raise ValueError("workload Pod identity differs from discovery")
        validate_store_pod_resources(binding.get("resources"), expected[role])


def shape(value):
    """Return expected Store counts, including the historical functional shape."""
    if value not in SHAPES:
        raise ValueError("unsupported witness topology")
    full, witness = SHAPES[value]
    return {"name": value, "full": full, "witness": witness,
            "group_size": None if value == "legacy" else int(value[0])}


def quantity(value, resource):
    """Parse only the CPU and binary-byte quantities emitted by this harness."""
    value = str(value)
    if resource == "cpu":
        if not re.fullmatch(r"[0-9]+(?:[.][0-9]+)?m?", value):
            raise ValueError("unsupported CPU quantity")
        return Decimal(value[:-1]) / 1000 if value.endswith("m") else Decimal(value)
    match = re.fullmatch(r"([0-9]+)(Ki|Mi|Gi|Ti)?", value)
    if not match:
        raise ValueError("unsupported byte quantity")
    return int(match[1]) * {None: 1, "Ki": 1024, "Mi": 1024**2, "Gi": 1024**3, "Ti": 1024**4}[match[2]]


def validate_store_resources(profile):
    """Require an exact positive Full/W request profile with W no larger than Full."""
    if (not isinstance(profile, dict) or set(profile) != {"full", "witness"}
            or any(not isinstance(profile[role], dict)
                   or set(profile[role]) != {"cpu", "memory"}
                   for role in ("full", "witness"))):
        raise ValueError("Store resources must specify Full and W CPU/memory")
    for role in ("full", "witness"):
        for resource in ("cpu", "memory"):
            if not isinstance(profile[role][resource], str):
                raise ValueError("Store resource quantities must be strings")
            if quantity(profile[role][resource], resource) <= 0:
                raise ValueError("Store resource quantities must be positive")
    for resource in ("cpu", "memory"):
        if quantity(profile["witness"][resource], resource) > quantity(profile["full"][resource], resource):
            raise ValueError("W resource request cannot exceed Full")
    return profile


def validate_store_pod_resources(actual, expected):
    """Verify a Store container's CPU/memory requests and limits against its frozen role."""
    if not isinstance(actual, dict) or not isinstance(expected, dict):
        raise ValueError("Store Pod resources are missing")
    observed = {}
    for scope in ("requests", "limits"):
        values = actual.get(scope)
        if not isinstance(values, dict):
            raise ValueError("Store Pod resources omit " + scope)
        observed[scope] = {}
        for resource in ("cpu", "memory"):
            value = values.get(resource)
            if not isinstance(value, str) or quantity(value, resource) != quantity(expected[resource], resource):
                raise ValueError("Store Pod " + scope + " differ from the frozen " + resource + " profile")
            observed[scope][resource] = value
    return observed


def resources(manifest):
    """Estimate this profile with TPS per-container CPU rounding and overhead.

    Actual requests include the SDK budget; absent monitors remain zero in Pods.
    TCMS nevertheless adds one synthetic 0.5 CPU / 1 GiB monitor per cluster.
    This is a source-derived preflight estimate, not allocation or an IOPS quote.
    """
    actual = {"cpu": Decimal("0.5"), "memory": 500 * 1024**2, "fastDisk": 0}
    scheduler = dict(actual)
    clusters = []

    def add(spec, replicas):
        request = spec.get("requests")
        if not isinstance(request, dict) or "cpu" not in request or "memory" not in request:
            raise ValueError("explicit CPU/memory requests are required")
        cpu = quantity(request["cpu"], "cpu")
        memory = quantity(request["memory"], "memory")
        disks = int(spec.get("storageClassName") == "fast-disks")
        disks += sum(v.get("storageClassName", spec.get("storageClassName")) == "fast-disks"
                     for v in spec.get("storageVolumes", []))
        actual["cpu"] += cpu * replicas
        actual["memory"] += memory * replicas
        actual["fastDisk"] += disks * replicas
        scheduler["cpu"] += cpu.to_integral_value(rounding=ROUND_CEILING) * replicas
        scheduler["memory"] += memory * replicas
        scheduler["fastDisk"] += disks * replicas

    for item in manifest["items"]:
        spec = item["spec"]
        if item["type"] == "TIDB_CLUSTER":
            clusters.append(item["name"])
            monitor = spec["monitor"]
            if monitor.get("replicas") != 0 or monitor.get("persistent") is not False:
                raise ValueError("only explicitly disabled monitors are supported")
            for name in ("prometheus", "grafana", "initializer", "reloader"):
                if any(quantity(monitor[name]["requests"][key], key) for key in ("cpu", "memory")):
                    raise ValueError("disabled monitor resources must be zero")
            for name in COMPONENTS:
                if name in spec:
                    replicas = spec[name]["replicas"]
                    if isinstance(replicas, bool) or not isinstance(replicas, int) or replicas < 0:
                        raise ValueError("invalid replica count")
                    if spec[name].get("maxReplicas") != replicas:
                        raise ValueError("reservation and live replica counts must match")
                    add(spec[name], replicas)
            scheduler["cpu"] += Decimal("0.5")
            scheduler["memory"] += 1024**3
        elif item["type"] == "WORKLOAD_NODE":
            container = spec["container"]
            add({**container["resources"], "storageClassName": container.get("storageClassName")}, 1)
        else:
            raise ValueError("unsupported resource type in bounded profile")
    for result in (actual, scheduler):
        result["cpu"] = float(result["cpu"])
    return {"actual": actual, "scheduler": scheduler, "clusters": clusters}


def fault_mode(identity):
    """Reject fault injection during high-density steady-state measurements."""
    mode = identity.get("density_mode", "low")
    if mode == "functional-low":
        limit = identity.get("functional_full_peer_limit")
        if (type(limit) is not int or limit != FUNCTIONAL_FULL_PEER_LIMIT
                or any(identity.get(key) is not None for key in (
                    "full_region_limit", "slo_policy_sha256", "full_region_calibration_sha256",
                    "full_region_calibration_policy_sha256",
                    "full_region_calibration_runtime_tikv_image"))):
            raise RuntimeError("functional-low identity has an invalid fixed density contract")
    elif mode != "low":
        raise RuntimeError("high-density profiles permit steady-state measurement only")
