#!/usr/bin/env python3
# Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
# Modifications Copyright 2026 PingCAP, Inc.
"""Run one memory-control case replay in a memory-limited systemd service.

The monitor remains outside the tested cgroup. A small anchor service keeps a
dedicated parent slice alive, preserving hierarchical OOM counters after the
tested service exits. Parent measurements include the anchor; the 512 MiB
default limit applies only to the tested child service.

This runner classifies process termination, not whether the replay faithfully
reproduced the selected case. Inspect child.jsonl separately for that conclusion.
--control-mib enables the prototype budget while retaining the original plan.
"""

import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import signal
import subprocess
import sys
import time
import uuid


CGROUP_ROOT = Path("/sys/fs/cgroup")
MAX_OBSERVED_ALLOCATIONS = 4096
SHOW_PROPERTIES = (
    "Id", "Description", "LoadState", "ActiveState", "SubState", "Result",
    "ExecMainPID", "ExecMainCode", "ExecMainStatus", "ControlGroup",
    "MemoryCurrent", "MemoryPeak", "MemoryMax", "MemorySwapMax", "TasksMax",
)


class RunFailure(Exception):
    pass


def write_json(path, value):
    """Publish a complete JSON artifact, including during error cleanup."""
    temporary = path.with_name(path.name + ".tmp")
    with temporary.open("w", encoding="utf-8") as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    temporary.replace(path)


def sha256_file(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def parse_key_values(text):
    return dict(line.split("=", 1) for line in text.splitlines() if "=" in line)


def parse_counters(text):
    return {key: int(value) for key, value in (line.split() for line in text.splitlines())}


def read_text(path):
    try:
        return path.read_text(encoding="utf-8").strip()
    except FileNotFoundError:
        return None


def cgroup_snapshot(path):
    """A disappeared child is expected after exit; never substitute zeros."""
    snapshot = {"path": str(path), "exists": path.is_dir()}
    for name in ("memory.current", "memory.peak", "memory.max", "memory.swap.max",
                 "memory.oom.group", "pids.current", "pids.max"):
        value = read_text(path / name)
        snapshot[name] = int(value) if value is not None and value.isdecimal() else value
    for name in ("memory.events", "memory.events.local"):
        value = read_text(path / name)
        snapshot[name] = parse_counters(value) if value is not None else None
    value = read_text(path / "cgroup.procs")
    snapshot["pids"] = [int(pid) for pid in value.split()] if value else []
    return snapshot


def event_delta(before, after, event="oom_kill"):
    old = before.get("memory.events")
    new = after.get("memory.events")
    if old is None or new is None or event not in old or event not in new:
        return None
    return new[event] - old[event]


def integer(value):
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def classify(properties, parent_before, parent_after, anchor_before, anchor_after,
             anchor_active, scope_verified):
    """Require kernel evidence and matching target termination for OOM."""
    delta = event_delta(parent_before, parent_after)
    anchor_delta = event_delta(anchor_before, anchor_after)
    killed = (properties.get("Result") == "oom-kill" or
              (integer(properties.get("ExecMainCode")) == 2 and
               integer(properties.get("ExecMainStatus")) == signal.SIGKILL))
    if (scope_verified and anchor_active and anchor_delta == 0 and
            delta is not None and delta > 0 and killed):
        return "confirmed_oom"
    if (scope_verified and anchor_active and anchor_delta == 0 and delta == 0 and
            properties.get("Result") == "success" and
            integer(properties.get("ExecMainCode")) == 1 and
            integer(properties.get("ExecMainStatus")) == 0):
        return "no_oom"
    return "failure"


def validate_plan(raw, scenario="case-5402"):
    cases = {"case-5402": "CSE-5402", "case-5235": "CSE-5235-source-buffer"}
    if scenario not in cases:
        raise RunFailure(f"unsupported scenario: {scenario}")
    plan = json.loads(raw)
    if (not isinstance(plan, dict) or type(plan.get("schema_version")) is not int or
            plan.get("schema_version") != 1):
        raise RunFailure("plan must use schema_version 1")
    if plan.get("case") != cases[scenario] or plan.get("mode") != "baseline":
        raise RunFailure(f"this runner accepts only a {cases[scenario]} baseline plan")
    requests = plan.get("requests")
    if not isinstance(requests, list) or not requests:
        raise RunFailure("plan.requests must be a nonempty list")
    metadata = plan.get("metadata")
    bound = metadata.get("max_live_allocations") if isinstance(metadata, dict) else None
    allocations_per_request = 2 if scenario == "case-5402" else 1
    if (type(bound) is not int or
            not allocations_per_request * len(requests) <= bound <= MAX_OBSERVED_ALLOCATIONS):
        allocation_count = "two allocations" if allocations_per_request == 2 else "one allocation"
        raise RunFailure(
            f"metadata.max_live_allocations must cover {allocation_count} per request "
            "and must not exceed 4096"
        )
    if scenario == "case-5235":
        for request in requests:
            if not isinstance(request, dict):
                raise RunFailure("each request must be an object")
            for field, minimum in (("id", 0), ("at_ms", 0), ("hold_ms", 1), ("bytes", 1)):
                value = request.get(field)
                if type(value) is not int or value < minimum:
                    raise RunFailure(f"request.{field} must be an integer >= {minimum}")
    return plan


def absolute_path(value):
    path = Path(value)
    if not path.is_absolute() or any(char in value for char in ("\n", "\r", "%", "$")):
        raise argparse.ArgumentTypeError("use an absolute path without newline, %, or $")
    return path


def internal_exec(arguments):
    """Wait for verified cgroup limits, then replace this PID with the binary."""
    gate, ready, *command = arguments
    write_json(Path(ready), {"pid": os.getpid(), "cgroup": read_text(Path("/proc/self/cgroup"))})
    deadline = time.monotonic() + 8
    while not Path(gate).is_file():
        if time.monotonic() >= deadline:
            raise RunFailure("parent did not release the startup gate within 8 seconds")
        time.sleep(0.01)
    os.execv(command[0], command)


class Runner:
    def __init__(self, options):
        self.options = options
        self.output = options.output_dir
        self.started = time.monotonic()
        # Avoid '-' in the slice prefix: systemd uses it to infer parent slices.
        self.prefix = "memory5402" + uuid.uuid4().hex
        self.slice = self.prefix + ".slice"
        self.anchor = self.prefix + "anchor.service"
        self.child = self.prefix + "target.service"
        self.description = "Memory-control isolated replay " + self.prefix
        self.owned_services = []
        self.owns_slice = False
        self.scope_verified = False
        self.parent_path = None
        self.anchor_path = None
        self.child_path = None
        self.commands = None
        self.samples = None
        self.sequence = 0

    def command(self, argv, check=True, timeout=5):
        result = subprocess.run(argv, capture_output=True, text=True, timeout=timeout, check=False)
        record = {"elapsed_ms": round((time.monotonic() - self.started) * 1000),
                  "argv": argv, "returncode": result.returncode,
                  "stdout": result.stdout, "stderr": result.stderr}
        if self.commands is not None:
            self.commands.write(json.dumps(record) + "\n")
            self.commands.flush()
        if check and result.returncode:
            raise RunFailure(f"command failed ({result.returncode}): {argv!r}: {result.stderr.strip()}")
        return result

    def show(self, unit):
        result = self.command(
            ["systemctl", "show", unit, "--no-pager", "--property=" + ",".join(SHOW_PROPERTIES)],
            check=False,
        )
        properties = parse_key_values(result.stdout)
        if not properties.get("LoadState"):
            raise RunFailure(f"cannot inspect systemd unit {unit}: {result.stderr.strip()}")
        return properties

    def service(self, unit, argv, properties):
        command = ["systemd-run", "--quiet", "--no-block", "--unit=" + unit,
                   "--slice=" + self.slice, "--description=" + self.description,
                   "--property=Type=exec", "--property=Restart=no",
                   "--property=MemoryAccounting=yes", "--property=TasksAccounting=yes",
                   "--property=KillMode=control-group", "--property=TimeoutStopSec=2s"]
        command += ["--property=" + prop for prop in properties]
        command += ["--"] + argv
        try:
            self.command(command)
            self.owned_services.append(unit)
            self.owns_slice = True
        except Exception:
            # A timed-out StartTransientUnit may still have created the unit.
            properties = self.show(unit)
            if properties.get("Description") == self.description:
                self.owned_services.append(unit)
                self.owns_slice = True
            raise

    def wait_started(self, unit):
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            properties = self.show(unit)
            if properties.get("ActiveState") == "active" and properties.get("ControlGroup"):
                return properties
            # --no-block can return while the start job is still queued.
            if (properties.get("ActiveState") == "failed" or
                    (properties.get("ActiveState") == "inactive" and
                     integer(properties.get("ExecMainCode")) not in (None, 0))):
                raise RunFailure(f"{unit} stopped before startup: {properties}")
            time.sleep(0.05)
        raise RunFailure(f"{unit} did not start within 5 seconds")

    def sample(self, phase):
        self.sequence += 1
        record = {"sequence": self.sequence, "phase": phase, "monotonic_ns": time.monotonic_ns(),
                  "elapsed_ms": round((time.monotonic() - self.started) * 1000),
                  "parent": cgroup_snapshot(self.parent_path),
                  "anchor": cgroup_snapshot(self.anchor_path),
                  "child": cgroup_snapshot(self.child_path) if self.child_path else None}
        self.samples.write(json.dumps(record) + "\n")
        self.samples.flush()
        return record

    def check_scope(self):
        children = {path.name for path in self.parent_path.iterdir() if path.is_dir()}
        if not children.issubset({self.anchor, self.child}):
            raise RunFailure(f"unexpected cgroup appeared in the private slice: {children}")
        if cgroup_snapshot(self.parent_path)["pids"]:
            raise RunFailure("the private parent slice contains direct processes")
        monitor_cgroup = read_text(Path("/proc/self/cgroup")) or ""
        if self.slice in monitor_cgroup:
            raise RunFailure("the monitor unexpectedly belongs to the tested slice")

    def cleanup(self):
        errors = []
        for unit in reversed(self.owned_services):
            try:
                properties = self.show(unit)
                if properties.get("LoadState") == "not-found":
                    continue
                if properties.get("Description") != self.description:
                    errors.append(f"refused to stop unit with a different owner marker: {unit}")
                    continue
                self.command(["systemctl", "stop", unit], timeout=5)
                properties = self.show(unit)
                if properties.get("ActiveState") not in ("inactive", "failed"):
                    errors.append(f"unit remains active after stop: {unit}")
                self.command(["systemctl", "reset-failed", unit], check=False)
            except Exception as error:
                errors.append(f"{unit}: {error}")
        if self.owns_slice:
            try:
                if self.parent_path and self.parent_path.is_dir():
                    self.check_scope()
                properties = self.show(self.slice)
                if properties.get("LoadState") != "not-found":
                    self.command(["systemctl", "stop", self.slice])
                    self.command(["systemctl", "reset-failed", self.slice], check=False)
            except Exception as error:
                errors.append(f"{self.slice}: {error}")
        return errors

    def run(self):
        self.output.mkdir(parents=True, exist_ok=False)
        summary = {"outcome": "failure", "model_reproduction": "not_evaluated_by_runner",
                   "scenario": self.options.scenario,
                   "slice": self.slice, "child_unit": self.child, "anchor_unit": self.anchor,
                   "effective_mode": "controlled" if self.options.control_mib is not None else "baseline",
                   "control_budget_bytes": (self.options.control_mib * 1024 * 1024
                                            if self.options.control_mib is not None else None),
                   "child_memory_limit_bytes": self.options.memory_mib * 1024 * 1024,
                   "parent_measurement_note": "Parent includes the separate anchor service; "
                                              "it is not the child memory limit or child RSS."}
        self.commands = (self.output / "commands.jsonl").open("w", encoding="utf-8")
        self.samples = (self.output / "samples.jsonl").open("w", encoding="utf-8")
        (self.output / "stdout.log").touch()
        (self.output / "stderr.log").touch()
        try:
            if os.geteuid() != 0:
                raise RunFailure("run as root; the runner creates only its own transient units")
            if not (CGROUP_ROOT / "cgroup.controllers").is_file():
                raise RunFailure("cgroup v2 is required")
            for executable in ("systemd-run", "systemctl"):
                if shutil.which(executable) is None:
                    raise RunFailure(f"required executable is missing: {executable}")
            raw = self.options.plan.read_bytes()
            plan = validate_plan(raw, self.options.scenario)
            copied_plan = self.output / "plan.json"
            copied_plan.write_bytes(raw)
            binary = self.options.binary.resolve(strict=True)
            if not binary.is_file() or not os.access(binary, os.X_OK):
                raise RunFailure("binary must be an executable regular file")
            meminfo = read_text(Path("/proc/meminfo")) or ""
            memory = {line.split(":", 1)[0]: line.split(":", 1)[1].strip()
                      for line in meminfo.splitlines() if ":" in line}
            available = int(memory.get("MemAvailable", "0 kB").split()[0]) * 1024
            limit = summary["child_memory_limit_bytes"]
            if available < 2 * limit:
                raise RunFailure("host MemAvailable is below twice the child limit; not starting replay")
            target_argv = [str(binary), "--scenario", self.options.scenario,
                           "--case-plan", str(copied_plan),
                           "--output", str(self.output / "child.jsonl")]
            if self.options.control_mib is not None:
                target_argv += ["--case-control-mib", str(self.options.control_mib)]
            manifest = {"target_argv": target_argv, "runner_argv": sys.argv,
                        "scenario": self.options.scenario,
                        "effective_mode": summary["effective_mode"],
                        "control_budget_bytes": summary["control_budget_bytes"],
                        "binary_sha256": sha256_file(binary), "binary_path": str(binary),
                        "binary_size_bytes": binary.stat().st_size,
                        "original_plan_path": str(self.options.plan),
                        "plan_sha256": hashlib.sha256(raw).hexdigest(),
                        "plan_request_count": len(plan["requests"]),
                        "max_live_allocations": plan["metadata"]["max_live_allocations"],
                        "timeout_seconds": self.options.timeout_seconds,
                        "sample_ms": self.options.sample_ms, "memory_max": limit,
                        "memory_swap_max": 0, "pids_max": 64,
                        "hostname": platform.node(), "platform": platform.platform(),
                        "python": sys.version, "python_executable": sys.executable,
                        "cpu_count": os.cpu_count(), "cpu_affinity": sorted(os.sched_getaffinity(0)),
                        "memory_info": memory, "monitor_pid": os.getpid(),
                        "monitor_cgroup": read_text(Path("/proc/self/cgroup")),
                        "root_cgroup_before": cgroup_snapshot(CGROUP_ROOT),
                        "systemd_version": self.command(["systemctl", "--version"]).stdout}
            write_json(self.output / "manifest.json", manifest)
            units = [self.slice, self.anchor, self.child]
            # Looking up an unknown .slice with `show` can synthesize it. List
            # existing units/files first so that lookup cannot look pre-existing.
            existing = self.command(["systemctl", "list-units", "--all", "--plain",
                                     "--full", "--no-legend", "--no-pager"] + units)
            files = self.command(["systemctl", "list-unit-files", "--no-legend",
                                  "--no-pager"] + units, check=False)
            # systemd 257 returns 1 with empty output when no unit files match.
            if files.returncode and not (files.returncode == 1 and
                                         not files.stdout.strip() and not files.stderr.strip()):
                raise RunFailure(f"cannot check existing unit files: {files.stderr.strip()}")
            if existing.stdout.strip() or files.stdout.strip():
                raise RunFailure("refusing to reuse an existing unit or unit file")

            sleep_binary = shutil.which("sleep")
            if sleep_binary is None:
                raise RunFailure("sleep executable is required for the isolated anchor")
            self.service(self.anchor, [sleep_binary, str(self.options.timeout_seconds + 20)], [
                "TasksMax=4", "MemoryMax=32M", "MemorySwapMax=0",
                "RuntimeMaxSec=" + str(self.options.timeout_seconds + 20) + "s",
                "StandardOutput=null", "StandardError=null",
            ])
            anchor = self.wait_started(self.anchor)
            self.anchor_path = CGROUP_ROOT / anchor["ControlGroup"].lstrip("/")
            self.parent_path = self.anchor_path.parent
            if self.parent_path.name != self.slice or self.anchor_path.name != self.anchor:
                raise RunFailure("systemd did not place the anchor in the private slice")
            self.check_scope()
            ancestor_snapshots = []
            ancestor = self.parent_path.parent
            while ancestor == CGROUP_ROOT or CGROUP_ROOT in ancestor.parents:
                state = cgroup_snapshot(ancestor)
                ancestor_snapshots.append(state)
                cap, used = state["memory.max"], state["memory.current"]
                if isinstance(cap, int) and isinstance(used, int) and cap - used < limit + 128 * 1024 * 1024:
                    raise RunFailure("an ancestor cgroup lacks child limit plus 128 MiB headroom")
                if ancestor == CGROUP_ROOT:
                    break
                ancestor = ancestor.parent
            manifest["target_ancestor_cgroups_before"] = ancestor_snapshots
            write_json(self.output / "manifest.json", manifest)
            before = self.sample("before_target_start")

            gate = self.output / "start.gate"
            ready = self.output / "child-ready.json"
            wrapper = [sys.executable, str(Path(__file__).resolve()), "--internal-exec",
                       str(gate), str(ready)] + target_argv
            self.service(self.child, wrapper, [
                "MemoryMax=" + str(limit), "MemorySwapMax=0", "TasksMax=64", "OOMPolicy=kill",
                "RemainAfterExit=yes", "CollectMode=inactive",
                "RuntimeMaxSec=" + str(self.options.timeout_seconds) + "s",
                "StandardOutput=append:" + str(self.output / "stdout.log"),
                "StandardError=append:" + str(self.output / "stderr.log"),
            ])
            child = self.wait_started(self.child)
            self.child_path = CGROUP_ROOT / child["ControlGroup"].lstrip("/")
            if self.child_path.parent != self.parent_path or self.child_path.name != self.child:
                raise RunFailure("target did not start in its own child cgroup")
            ready_deadline = time.monotonic() + 5
            while not ready.is_file():
                if time.monotonic() >= ready_deadline:
                    raise RunFailure("target wrapper did not publish its startup record")
                time.sleep(0.01)
            ready_data = json.loads(ready.read_text())
            sample = self.sample("startup_gate")
            child_state = sample["child"]
            if (child_state["memory.max"] != limit or child_state["memory.swap.max"] != 0 or
                    child_state["pids.max"] != 64 or child_state["memory.oom.group"] != 1):
                raise RunFailure(f"target limits did not match requested isolation: {child_state}")
            if ready_data["pid"] != integer(child.get("ExecMainPID")):
                raise RunFailure("startup PID does not match the systemd main PID")
            self.check_scope()
            self.scope_verified = True
            summary["target_pid"] = ready_data["pid"]
            summary["parent_before"] = before["parent"]
            summary["anchor_before"] = before["anchor"]
            summary["child_before_exec"] = child_state
            write_json(self.output / "before-exec.json", sample)
            gate.write_text("start\n", encoding="utf-8")

            deadline = time.monotonic() + self.options.timeout_seconds + 3
            next_inspection = 0.0
            while True:
                now = time.monotonic()
                self.sample("running")
                if now >= next_inspection:
                    child = self.show(self.child)
                    if (child.get("ActiveState") in ("failed", "inactive") or
                            child.get("SubState") == "exited"):
                        break
                    next_inspection = now + 0.25
                if now >= deadline:
                    raise RunFailure("service did not terminate within the external deadline")
                time.sleep(self.options.sample_ms / 1000)

            final = self.sample("after_target_exit_before_cleanup")
            anchor = self.show(self.anchor)
            self.check_scope()
            summary.update({"target_properties": child, "anchor_properties": anchor,
                            "parent_after": final["parent"], "anchor_after": final["anchor"],
                            "child_after": final["child"],
                            "parent_oom_kill_delta": event_delta(before["parent"], final["parent"]),
                            "anchor_oom_kill_delta": event_delta(before["anchor"], final["anchor"]),
                            "scope_verified": self.scope_verified,
                            "root_cgroup_after": cgroup_snapshot(CGROUP_ROOT)})
            summary["outcome"] = classify(child, before["parent"], final["parent"],
                                           before["anchor"], final["anchor"],
                                           anchor.get("ActiveState") == "active", self.scope_verified)
            if summary["outcome"] == "failure":
                summary["error"] = "termination was neither a confirmed target OOM nor a clean exit"
        except Exception as error:
            summary["error"] = f"{type(error).__name__}: {error}"
            if self.parent_path and self.anchor_path:
                try:
                    summary["failure_snapshot"] = self.sample("runner_failure_before_cleanup")
                except Exception as sample_error:
                    summary["failure_snapshot_error"] = str(sample_error)
        finally:
            # Preserve terminal counters before stopping the anchor/slice.
            try:
                write_json(self.output / "terminal.json", summary)
            except Exception as error:
                summary["terminal_write_error"] = str(error)
                summary["outcome"] = "failure"
            finally:
                cleanup_errors = self.cleanup()
            summary["cleanup_errors"] = cleanup_errors
            summary["elapsed_ms"] = round((time.monotonic() - self.started) * 1000)
            if cleanup_errors:
                summary["observed_outcome"] = summary["outcome"]
                summary["outcome"] = "failure"
            write_json(self.output / "summary.json", summary)
            self.commands.close()
            self.samples.close()
        print(json.dumps({"outcome": summary["outcome"], "summary": str(self.output / "summary.json")}))
        return 0 if summary["outcome"] in ("confirmed_oom", "no_oom") else 2


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=absolute_path)
    parser.add_argument("--plan", required=True, type=absolute_path)
    parser.add_argument("--output-dir", required=True, type=absolute_path)
    parser.add_argument("--scenario", choices=("case-5402", "case-5235"), default="case-5402")
    parser.add_argument("--timeout-seconds", type=int, default=30)
    parser.add_argument("--memory-mib", type=int, default=512)
    parser.add_argument("--control-mib", type=int,
                        help="enable the prototype budget in MiB without changing the workload plan")
    parser.add_argument("--sample-ms", type=int, default=20)
    options = parser.parse_args()
    if not 1 <= options.timeout_seconds <= 30:
        parser.error("timeout-seconds must be between 1 and 30")
    if not 1 <= options.memory_mib <= 512:
        parser.error("memory-mib must be between 1 and 512")
    if options.control_mib is not None and not 1 <= options.control_mib < options.memory_mib:
        parser.error("control-mib must be positive and below memory-mib to leave process headroom")
    if not 10 <= options.sample_ms <= 1000:
        parser.error("sample-ms must be between 10 and 1000")
    if options.output_dir.exists() or options.output_dir.is_symlink():
        parser.error("output-dir must not exist; previous results are never overwritten")
    options.output_dir = options.output_dir.resolve()
    options.plan = options.plan.resolve(strict=True)
    def interrupted(signum, _frame):
        raise RunFailure(f"runner interrupted by signal {signum}")

    previous_handlers = {number: signal.signal(number, interrupted)
                         for number in (signal.SIGINT, signal.SIGTERM)}
    try:
        return Runner(options).run()
    finally:
        for number, handler in previous_handlers.items():
            signal.signal(number, handler)


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--internal-exec":
        internal_exec(sys.argv[2:])
    else:
        sys.exit(main())
