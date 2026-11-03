#!/usr/bin/env python3
# Copyright 2026 PingCAP, Inc.
"""Render a private, isolated RMS manifest; never allocate remote resources."""

from __future__ import annotations

import argparse
import copy
import hashlib
import json
import math
import os
from pathlib import Path
import re

from slo_policy import load_calibration, load_policy
from witness_profile import (
    FUNCTIONAL_FULL_PEER_LIMIT, SHAPES, WORKLOAD_PROFILES, resources, shape,
    validate_store_resources, workload_profile_resources,
)


POOL = "ksyun-benchbot"
POOL_ID = 240005
RMS = "ksyun-ii"
FULL_TIKV_CPU = "4"
FULL_TIKV_MEMORY = "16Gi"
WITNESS_TIKV_CPU = "4"
WITNESS_TIKV_MEMORY = "16Gi"
HARNESS_SOURCE_FILES = (
    "calibrate.py",
    "compare.py",
    "fault_runtime.py",
    "native_probe.py",
    "kv-probe/main.go",
    "kv-probe/go.mod",
    "kv-probe/go.sum",
    "render.py",
    "run.py",
    "slo_policy.py",
    "test-init.sh",
    "witness_profile.py",
)


def harness_sha256() -> str:
    """Bind calibration and execution to the exact local harness semantics."""
    digest = hashlib.sha256()
    root = Path(__file__).resolve().parent
    for name in HARNESS_SOURCE_FILES:
        digest.update(name.encode())
        digest.update(b"\0")
        digest.update((root / name).read_bytes())
        digest.update(b"\0")
    return digest.hexdigest()


def image(value: str) -> tuple[str, str]:
    """Split a pinned image for the operator's baseImage + ':' + version.

    Keep tag@digest and plain digest references byte-for-byte intact when the
    operator joins them. All accepted registries are approved domestic paths.
    """
    if not value.startswith(("hub.pingcap.net/", "hub-zot.pingcap.net/", "registry-mirror.pingcap.net/")):
        raise ValueError("use an approved domestic registry, not an overseas registry")
    if "@" in value:
        reference, digest = value.rsplit("@", 1)
        if not re.fullmatch(r"sha256:[0-9a-f]{64}", digest):
            raise ValueError("invalid image digest")
        if not reference or reference.endswith(("/", ":")):
            raise ValueError("invalid image repository reference")
        repository, separator, tag = reference.rpartition(":")
        if separator and "/" not in tag:
            # TCMS rejects a tag in baseImage. Keep the complete digest in
            # version so the operator still rejoins the exact pinned image.
            return repository, tag + "@" + digest
        return reference + "@sha256", digest.removeprefix("sha256:")
    repository, separator, version = value.rpartition(":")
    if not separator or "/" in version:
        raise ValueError("image must have an immutable SHA tag or digest")
    if not re.fullmatch(
            r"(?:[0-9a-f]{40}(?:-amd64)?|pd-logonly-[0-9a-f]{40}-amd64(?:-r[1-9][0-9]*)?)",
            version):
        raise ValueError("image must have a full source SHA tag or sha256 digest")
    return repository, version


def limits(cpu: str, memory: str, storage: str | None = None) -> dict:
    resource = {"cpu": cpu, "memory": memory}
    if storage:
        resource["storage"] = storage
    return {"requests": resource, "limits": dict(resource)}


def toml_config(config: dict) -> str:
    """Encode the supported component config subset as literal TOML.

    RMS decodes JSON objects into ``map[string]interface{}``, which turns every
    JSON number into ``float64`` before its generic config writer produces TOML.
    Passing literal TOML keeps integer-only fields such as ``api-version`` and
    ``max-backups`` as integers all the way to PD and TiKV.
    """
    bare_key = re.compile(r"[A-Za-z0-9_-]+")
    lines = []

    def key(value: str) -> str:
        if not bare_key.fullmatch(value):
            raise ValueError(f"unsupported TOML config key: {value!r}")
        return value

    def scalar(value) -> str:
        if isinstance(value, bool):
            return "true" if value else "false"
        if isinstance(value, int):
            return str(value)
        if isinstance(value, float) and math.isfinite(value):
            return repr(value)
        if isinstance(value, str):
            return json.dumps(value)
        if isinstance(value, list) and all(isinstance(item, str) for item in value):
            return "[" + ", ".join(json.dumps(item) for item in value) + "]"
        raise ValueError(f"unsupported TOML config value: {value!r}")

    def table(path: tuple[str, ...], value: dict) -> None:
        scalars = [(name, item) for name, item in value.items() if not isinstance(item, dict)]
        children = [(name, item) for name, item in value.items() if isinstance(item, dict)]
        if path:
            lines.append("[" + ".".join(key(part) for part in path) + "]")
        for name, item in scalars:
            lines.append(f"{key(name)} = {scalar(item)}")
        if path or scalars:
            lines.append("")
        for name, item in children:
            table(path + (name,), item)

    if not isinstance(config, dict):
        raise ValueError("component config must be a mapping")
    table((), config)
    return "\n".join(lines).rstrip() + "\n"


def parse_node_selector(values) -> dict:
    """Parse a deliberately small, repeatable KEY=VALUE selector surface."""
    def label_name(value):
        return bool(re.fullmatch(r"[A-Za-z0-9](?:[A-Za-z0-9._-]{0,61}[A-Za-z0-9])?", value))

    def label_key(value):
        parts = value.split("/")
        if len(parts) > 2 or not label_name(parts[-1]):
            return False
        if len(parts) == 1:
            return True
        prefix = parts[0]
        return (len(prefix) <= 253 and all(
            re.fullmatch(r"[a-z0-9](?:[-a-z0-9]{0,61}[a-z0-9])?", part)
            for part in prefix.split(".")))

    result = {}
    for assignment in values or []:
        if not isinstance(assignment, str) or assignment.count("=") != 1:
            raise ValueError("node selectors must be KEY=VALUE")
        key, value = assignment.split("=", 1)
        if not label_key(key) or not label_name(value):
            raise ValueError("node selector key or value is outside the supported label subset")
        if key in result:
            raise ValueError("node selector keys must be unique")
        result[key] = value
    return dict(sorted(result.items()))


def node(name: str, img: str, cpu: str, memory: str, command: list[str], **extra) -> dict:
    container = {"name": name, "image": img, "imagePullPolicy": "IfNotPresent",
                 "command": command, "resources": limits(cpu, memory), **extra}
    return {"name": name, "type": "WORKLOAD_NODE", "spec": {"container": container}}


def render(args) -> tuple[dict, dict]:
    harness_source_sha256 = harness_sha256()
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,30}", args.run_id):
        raise ValueError("run-id must be a short DNS label, unique to this run")
    for name in ("tikv_sha", "pd_sha"):
        if not re.fullmatch(r"[0-9a-f]{40}", getattr(args, name)):
            raise ValueError(f"{name} must be a full source commit SHA")
    profile = shape(getattr(args, "shape", "legacy"))
    workload_profile = getattr(args, "workload_profile", "light")
    workload_resources = workload_profile_resources(workload_profile)
    store_resources = validate_store_resources({
        "full": {"cpu": getattr(args, "full_tikv_cpu", FULL_TIKV_CPU),
                 "memory": getattr(args, "full_tikv_memory", FULL_TIKV_MEMORY)},
        "witness": {"cpu": getattr(args, "witness_tikv_cpu", WITNESS_TIKV_CPU),
                    "memory": getattr(args, "witness_tikv_memory", WITNESS_TIKV_MEMORY)},
    })
    full_node_selector = parse_node_selector(getattr(args, "full_node_selector", None))
    witness_node_selector = parse_node_selector(getattr(args, "witness_node_selector", None))
    if profile["group_size"] is None and (full_node_selector or witness_node_selector):
        raise ValueError("node selectors are supported only by grouped comparison shapes")
    if not profile["witness"] and witness_node_selector:
        raise ValueError("an all-Full shape cannot declare a witness node selector")
    if profile["witness"] and bool(full_node_selector) != bool(witness_node_selector):
        raise ValueError("heterogeneous witness shapes require both Full and W node selectors")
    density_mode = getattr(args, "density_mode", "low")
    if density_mode not in ("low", "high", "functional-low"):
        raise ValueError("density-mode must be low, high or functional-low")
    policy_path = getattr(args, "slo_policy", None)
    calibration_path = getattr(args, "full_region_calibration", None)
    requested_limit = getattr(args, "full_region_limit", None)
    if density_mode == "functional-low":
        if profile["group_size"] is None:
            raise ValueError("functional-low requires a grouped topology")
        if requested_limit is not None or calibration_path is not None or policy_path is not None:
            raise ValueError("functional-low uses a fixed density bound, without capacity calibration")
    if density_mode == "high":
        if requested_limit is not None or calibration_path is not None:
            raise ValueError("high-density calibration cannot predeclare a full-region-limit")
        if policy_path is None:
            raise ValueError("high-density runs require a frozen --slo-policy")
        _, slo_policy_sha256 = load_policy(policy_path)
    else:
        if policy_path is not None:
            raise ValueError("an SLO policy is only valid for high-density runs")
        slo_policy_sha256 = None
    tikv_repo, tikv_tag = image(args.tikv_image)
    pd_repo, pd_tag = image(args.pd_image)
    tidb_repo, tidb_tag = image(args.tidb_image)
    for value in (args.worker_image, args.client_image, args.minio_image):
        image(value)
    monitor_images = json.loads(args.monitor_images.read_text())
    monitor_components = {"prometheus", "grafana", "initializer", "reloader"}
    if set(monitor_images) != monitor_components:
        raise ValueError("monitor-images must pin prometheus/grafana/initializer/reloader")
    full_region_limit = None
    calibration_sha256 = None
    calibration_policy_sha256 = None
    calibration_runtime_tikv_image = None
    if profile["group_size"] is None:
        if requested_limit is not None or calibration_path is not None:
            raise ValueError("legacy shape cannot consume grouped Full Region calibration")
    elif density_mode == "low":
        if requested_limit is not None:
            raise ValueError("do not hand-set --full-region-limit; use --full-region-calibration")
        if calibration_path is None:
            raise ValueError("grouped low-density runs require --full-region-calibration")
        calibration, calibration_sha256 = load_calibration(calibration_path)
        images = {key: getattr(args, key + "_image") for key in
                  ("tikv", "pd", "tidb", "worker", "client", "minio")}
        expected_source = {"shape": profile["name"], "tikv_sha": args.tikv_sha,
                           "pd_sha": args.pd_sha, "images": images,
                           "monitor_images": monitor_images, "pool": POOL, "pool_id": POOL_ID,
                           "harness_sha256": harness_source_sha256,
                           "workload_profile": workload_profile,
                           "store_resources": store_resources,
                           "node_selection": {"full": full_node_selector,
                                              "witness": witness_node_selector}}
        source = calibration["source_identity"]
        if any(source.get(key) != value for key, value in expected_source.items()):
            raise ValueError("Full Region calibration source differs from this low-density run")
        full_region_limit = calibration["calibrated_full_region_limit"]
        calibration_policy_sha256 = calibration["policy_sha256"]
        calibration_runtime_tikv_image = calibration["runtime_tikv_image"]
    monitor = {"replicas": 0, "persistent": False}
    for name, value in monitor_images.items():
        repository, version = image(value)
        # TCMS resource estimation still prices default monitor containers
        # even when replicas=0. Keep their absent workloads at zero resources.
        monitor[name] = {"baseImage": repository, "version": version, **limits("0", "0")}
    # RMS creates a TidbMonitor for every TIDB_CLUSTER unconditionally. The
    # operator preserves explicit replicas=0 (it defaults only a nil pointer),
    # so neither tc nor logs may silently add a monitoring workload to 7 CPU.
    credentials = {key: os.environ.get(key) for key in
                   ("WITNESS_S3_KEY_ID", "WITNESS_S3_SECRET_KEY")}
    if not all(credentials.values()):
        raise ValueError("set WITNESS_S3_KEY_ID and WITNESS_S3_SECRET_KEY in the environment")
    bucket = "witness-" + args.run_id
    # Only this run's MinIO bucket/prefix is eligible for destructive GC tests.
    dfs = {"backend": "s3", "prefix": args.run_id, "s3-endpoint": "http://minio-peer:9000",
           "s3-bucket": bucket, "s3-region": "us-east-1", "immutable-gc": True,
           "s3-key-id": credentials["WITNESS_S3_KEY_ID"],
           "s3-secret-key": credentials["WITNESS_S3_SECRET_KEY"],
           "remote-compactor-addr": "http://tikv-worker-peer:19000/compact"}
    # A one-second threshold is useful for low-density fault recovery, but at
    # high peer density normal heartbeat jitter continuously marks healthy
    # peers down and prevents a stable resource-measurement census.
    max_peer_down_duration = "1s" if density_mode == "low" else "10s"
    common = {"storage": {"api-version": 2, "enable-ttl": True}, "dfs": dfs,
              "kvengine": {"remote-worker-addr": "http://tikv-worker-peer:19000/coprocessor"},
              "log": {"format": "json", "file": {"filename": "/var/lib/tikv/log/tikv.log"}},
              "raftstore": {"hibernate-regions": False, "raft-log-gc-tick-interval": "100ms",
                            "raft-log-gc-size-limit": "64KiB",
                            "max-peer-down-duration": max_peer_down_duration}}
    full = copy.deepcopy(common)
    full["raftstore"]["store-capability"] = "full"
    full["server"] = {"labels": {"store-class": "full"}}
    log = copy.deepcopy(common)
    log["raftstore"]["store-capability"] = "log-only"
    log["server"] = {"labels": {"store-class": "log"}}
    log["log"]["file"].update({"max-size": 100, "max-backups": 3})
    # Full replicas have independent data and Raft-log PVCs. Log Stores can use
    # a small local-path data volume because capability rejects materializing
    # user data, but their concentrated Raft logs retain an independent fast
    # volume and must not inherit the data-volume size.
    full_raft_volume = [{"name": "raft", "storageClassName": "local-path",
                         "storageSize": "5Gi", "mountPath": "/var/lib/raft"}]
    witness_raft_volume = [{"name": "raft", "storageClassName": "fast-disks",
                            "storageSize": "20Gi", "mountPath": "/var/lib/raft"}]
    for config in (full, log):
        config["raftstore"]["raftdb-path"] = "/var/lib/raft/data"
    def component(repo, tag, replicas, cpu, memory, **extra):
        return {"baseImage": repo, "version": tag, "replicas": replicas,
                "maxReplicas": replicas, **limits(cpu, memory), **extra}
    full_component = component(tikv_repo, tikv_tag, 3, store_resources["full"]["cpu"],
                               store_resources["full"]["memory"], config=full,
                               storageClassName="fast-disks", storageVolumes=full_raft_volume)
    full_component["requests"]["storage"] = "20Gi"
    full_component["limits"]["storage"] = "20Gi"
    full_component["affinity"] = {"podAntiAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": [{
        "labelSelector": {"matchLabels": {"app.kubernetes.io/instance": "tc",
                                             "app.kubernetes.io/component": "tikv"}},
        "topologyKey": "kubernetes.io/hostname"}]}}
    # The default 4C/16GiB profile is the pool-capacity fallback. Explicit
    # requests can give Full 8C/32GiB while W stays at 4C/16GiB.
    log_component = component(tikv_repo, tikv_tag, 2, store_resources["witness"]["cpu"],
                              store_resources["witness"]["memory"], config=log,
                              storageClassName="local-path", storageVolumes=witness_raft_volume)
    log_component["requests"]["storage"] = "5Gi"
    log_component["limits"]["storage"] = "5Gi"
    # SIGSTOP is used for bounded outage injection; liveness must not replace
    # the process before the test can observe and then resume it.
    for value in (full_component, log_component):
        value["livenessProbe"] = {"initialDelaySeconds": 3600}
    pd = component(pd_repo, pd_tag, 1, "500m", "1Gi", storageClassName="local-path",
                   config={"schedule": {"enable-witness": True, "max-merge-region-size": 0,
                                          "max-store-down-time": "1h",
                                          # The test pool's local PVs share an unquotaed host filesystem.
                                          # TiKV therefore reports zero logical available bytes when host
                                          # usage exceeds the small requested PVC capacity. Disable PD's
                                          # target-space filter only for this payload-capped fixture.
                                          "low-space-ratio": 1.0, "high-space-ratio": 0.99},
                           "replication": {"enable-placement-rules": True},
                           "keyspace": {"pre-alloc": ["witness_e2e"]}},
                   livenessProbe={"initialDelaySeconds": 3600})
    pd["requests"]["storage"] = "5Gi"
    tidb = component(tidb_repo, tidb_tag, 1, workload_resources["tidb"]["cpu"],
                     workload_resources["tidb"]["memory"], config={"keyspace-name": "witness_e2e"})
    items = [{"name": "tc", "type": "TIDB_CLUSTER", "spec": {
        "version": tikv_tag, "enableDynamicConfiguration": True, "monitor": copy.deepcopy(monitor), "pd": pd,
        "tikv": full_component, "tidb": tidb}},
        {"name": "logs", "type": "TIDB_CLUSTER", "spec": {
            "cluster": {"name": "tc"}, "version": tikv_tag,
            "enableDynamicConfiguration": True, "monitor": copy.deepcopy(monitor), "tikv": log_component}}]
    if profile["name"] != "legacy":
        # Each replica group has its own static PD label and shares only tc's PD.
        # All TiKV Pods, including W, must be on distinct physical hosts.
        group_size = profile["group_size"]
        items = items[:1]
        items[0]["spec"]["pd"]["config"]["schedule"]["max-store-down-time"] = "1s" if density_mode == "low" else "1h"
        items[0]["spec"]["tikv"]["replicas"] = group_size
        items[0]["spec"]["tikv"]["maxReplicas"] = group_size
        for group, name, witness in (("A", "tc", False), ("B", "full-b", False),
                                     ("W" if profile["witness"] else "C",
                                      "logs" if profile["witness"] else "full-c", bool(profile["witness"]))):
            value = copy.deepcopy(log_component if witness else full_component)
            value["replicas"] = value["maxReplicas"] = 1 if witness else group_size
            value["config"]["server"]["labels"]["witness-e2e-group"] = group
            value["config"]["log"]["file"].update({"max-size": 100, "max-backups": 3})
            # The deployed operator does not propagate TiKV podLabels to Pods.
            # Match the labels it actually sets across all clusters in this
            # isolated namespace, so every Store occupies a different host.
            value["affinity"] = {"podAntiAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": [{
                "labelSelector": {"matchLabels": {"app.kubernetes.io/name": "tidb-cluster",
                                                   "app.kubernetes.io/component": "tikv"}},
                "topologyKey": "kubernetes.io/hostname"}]}}
            selector = witness_node_selector if witness else full_node_selector
            if selector:
                value["nodeSelector"] = selector
            if group == "A":
                items[0]["spec"]["tikv"] = value
            else:
                items.append({"name": name, "type": "TIDB_CLUSTER", "spec": {
                    "cluster": {"name": "tc"}, "version": tikv_tag,
                    "enableDynamicConfiguration": True, "monitor": copy.deepcopy(monitor), "tikv": value}})
    # A user-keyspace TiDB waits for the reserved SYSTEM keyspace to be
    # bootstrapped. Run the corresponding SYSTEM service against the same PD;
    # it is a SQL/control-plane dependency and adds no TiKV data replica.
    system_tidb = copy.deepcopy(tidb)
    for field in ("requests", "limits"):
        system_tidb[field].update(cpu="1", memory="2Gi")
    system_tidb["config"] = {"keyspace-name": "SYSTEM"}
    items.append({"name": "system", "type": "TIDB_CLUSTER", "spec": {
        "cluster": {"name": "tc"}, "version": tikv_tag,
        "enableDynamicConfiguration": True, "monitor": copy.deepcopy(monitor),
        "tidb": system_tidb}})
    worker_env = {"DFS_BACKEND": "s3", "DFS_PREFIX": args.run_id,
                  "DFS_S3_BUCKET": bucket, "DFS_S3_ENDPOINT": "http://minio-peer:9000",
                  "DFS_S3_KEY_ID": credentials["WITNESS_S3_KEY_ID"],
                  "DFS_S3_SECRET_KEY": credentials["WITNESS_S3_SECRET_KEY"],
                  "DFS_S3_REGION": "us-east-1", "DFS_IMMUTABLE_GC": "true"}
    # cloud_worker also truncates a fractional quota when deriving Tokio worker
    # threads. One core is its minimum viable functional-test request.
    items.append(node("tikv-worker", args.worker_image, "1", "2Gi",
                      ["/tikv-worker", "--pd-endpoints=http://tc-pd:2379", "--register=false"],
                      env=worker_env, ports=[{"name": "http", "port": 19000}]))
    # NextGen TiDB resolves a keyspace through PD's independently registered
    # router service. Without this lightweight control-plane process TiDB sees
    # an empty router registry and exits before opening its SQL port.
    items.append(node("router", args.pd_image, "500m", "1Gi",
                      ["/pd-server", "services", "router", "--name=router-0",
                       "--backend-endpoints=http://tc-pd:2379",
                       "--listen-addr=http://0.0.0.0:3379",
                       "--advertise-listen-addr=http://router-peer:3379"],
                      ports=[{"name": "grpc", "port": 3379}]))
    items.append(node("minio", args.minio_image, "1", "2Gi",
                      ["sh", "-ec", f"mkdir -p /data/{bucket}; exec minio server /data --console-address :9001"],
                      env={"MINIO_ROOT_USER": credentials["WITNESS_S3_KEY_ID"],
                           "MINIO_ROOT_PASSWORD": credentials["WITNESS_S3_SECRET_KEY"]},
                      ports=[{"name": "s3", "port": 9000}, {"name": "console", "port": 9001}],
                      storageClassName="local-path", volumeMount={"mountPath": "/data"}))
    items[-1]["spec"]["container"]["resources"]["requests"]["storage"] = "10Gi"
    items.append(node("benchtoolset", args.client_image, workload_resources["client"]["cpu"],
                      workload_resources["client"]["memory"],
                      ["tail", "-f", "/dev/null"]))
    # The RMS generic-config JSON path loses integer types. Its string path
    # parses TOML directly, so serialize only after all shape-specific config
    # mutations are complete.
    for item in items:
        if item["type"] != "TIDB_CLUSTER":
            continue
        for component_name in ("pd", "tikv", "tidb"):
            component_spec = item["spec"].get(component_name)
            if component_spec and isinstance(component_spec.get("config"), dict):
                component_spec["config"] = toml_config(component_spec["config"])
    manifest = {"generateName": "witness-e2e-" + args.run_id + "-", "resourcePool": POOL,
                "creationWaitTimeout": "60m", "creationRetryCnt": 0, "teardownWaitTimeout": "30m",
                "reclaimPolicy": {"lease": "4h", "locked": False}, "items": items}
    reservation = resources(manifest)
    identity = {"schema_version": 1, "shape": profile["name"], "density_mode": density_mode,
                "functional_full_peer_limit": FUNCTIONAL_FULL_PEER_LIMIT if density_mode == "functional-low" else None,
                "full_region_limit": full_region_limit, "slo_policy_sha256": slo_policy_sha256,
                "full_region_calibration_sha256": calibration_sha256,
                "full_region_calibration_policy_sha256": calibration_policy_sha256,
                "full_region_calibration_runtime_tikv_image": calibration_runtime_tikv_image,
                "resource_envelope": reservation, "cluster_names": reservation["clusters"], "run_id": args.run_id, "pool": POOL, "pool_id": POOL_ID,
                "allocation_wait_seconds": 3600,
                "harness_sha256": harness_source_sha256,
                "workload_profile": workload_profile,
                "store_resources": store_resources,
                "node_selection": {"full": full_node_selector,
                                   "witness": witness_node_selector},
                "priority": manifest.get("priority", 50),
                "rms": RMS, "tikv_sha": args.tikv_sha, "pd_sha": args.pd_sha,
                "images": {k: getattr(args, k + "_image") for k in
                           ("tikv", "pd", "tidb", "worker", "client", "minio")},
                "dfs_bucket": bucket, "dfs_prefix": args.run_id,
                "requests_cpu": reservation["actual"]["cpu"] - 0.5, "sdk_cpu_budget": 0.5,
                "state_url": args.state_url, "tikv_log_path": "/var/lib/tikv/log/tikv.log",
                "monitor_images": monitor_images, "monitor_replicas": 0, "phase": "rendered"}
    return manifest, identity


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--shape", choices=SHAPES, default="legacy")
    parser.add_argument("--density-mode", choices=("low", "high", "functional-low"), default="low",
                        help="functional-low permits bounded fault checks without a capacity/cost claim")
    parser.add_argument("--full-region-limit", type=int,
                        help="deprecated and rejected; grouped low-density runs derive K from calibration evidence")
    parser.add_argument("--full-region-calibration", type=Path,
                        help="required bracketed calibrate.py result for grouped low-density runs")
    parser.add_argument("--slo-policy", type=Path,
                        help="required for high-density runs; exact policy SHA is frozen in run identity")
    parser.add_argument("--full-node-selector", action="append", default=[], metavar="KEY=VALUE",
                        help="repeatable Kubernetes node selector for every Full Store")
    parser.add_argument("--witness-node-selector", action="append", default=[], metavar="KEY=VALUE",
                        help="repeatable Kubernetes node selector for LogOnly Stores")
    parser.add_argument("--full-tikv-cpu", default=FULL_TIKV_CPU)
    parser.add_argument("--full-tikv-memory", default=FULL_TIKV_MEMORY)
    parser.add_argument("--witness-tikv-cpu", default=WITNESS_TIKV_CPU)
    parser.add_argument("--witness-tikv-memory", default=WITNESS_TIKV_MEMORY)
    parser.add_argument("--workload-profile", choices=WORKLOAD_PROFILES, default="light",
                        help="benchmark reserves 2C/2Gi for the driver and 4C/8Gi for user TiDB")
    parser.add_argument("--tikv-sha", required=True)
    parser.add_argument("--pd-sha", required=True)
    for component in ("tikv", "pd", "tidb", "worker", "client", "minio"):
        parser.add_argument("--" + component + "-image", required=True)
    parser.add_argument("--monitor-images", required=True, type=Path, help="JSON map of four pinned monitor images, even though replicas=0")
    parser.add_argument("--state-url", default="/debug/witness-e2e/regions/{region_id}")
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    manifest, identity = render(args)
    args.output.mkdir(mode=0o700, parents=True, exist_ok=False)
    for name, value in (("testbed.json", manifest), ("identity.json", identity)):
        path = args.output / name
        path.write_text(json.dumps(value, indent=2) + "\n")
        path.chmod(0o600)
    print(json.dumps({"run_id": args.run_id, "manifest": str(args.output / "testbed.json"),
                      "requests_cpu": identity["requests_cpu"], "shape": identity["shape"], "density_mode": identity["density_mode"], "phase": "rendered"}))


if __name__ == "__main__":
    main()
