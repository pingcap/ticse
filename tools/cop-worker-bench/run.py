#!/usr/bin/env python3
# Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
"""Build, run and summarize the opt-in real-worker HTTP experiment."""

import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[2]
TEST = "engine_basic::test_cop_worker_fairness::local_cop_worker_fairness"
PROFILE_FIELDS = {
    "threads", "victim_rows", "offender_rows", "victim_qps", "offender_qps",
    "steady_secs", "burst_secs", "recovery_secs", "drain_secs", "timeout_ms", "on_slice_us",
}


def write_json(path, value):
    Path(path).write_text(json.dumps(value, indent=2, allow_nan=False) + "\n")


def digest(path):
    result = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            result.update(chunk)
    return result.hexdigest()


def git(*args):
    return subprocess.check_output(["git", "-C", str(ROOT), *args])


def source_identity():
    """Include uncommitted source content, without dumping user files."""
    changes = hashlib.sha256(git("diff", "HEAD", "--binary"))
    for name in sorted(git("ls-files", "--others", "--exclude-standard", "-z").split(b"\0")):
        if name:
            path = ROOT / os.fsdecode(name)
            if path.is_file():
                changes.update(name)
                changes.update(digest(path).encode())
    return {"head": git("rev-parse", "HEAD").decode().strip(),
            "changes_sha256": changes.hexdigest()}


def cargo_processes():
    found = []
    for path in Path("/proc").glob("[0-9]*/comm"):
        try:
            if path.read_text().strip() in ("cargo", "rustc", "clippy-driver"):
                found.append(int(path.parent.name))
        except (FileNotFoundError, PermissionError, ProcessLookupError):
            pass
    return found


def build(args):
    if cargo_processes():
        raise ValueError("another Cargo/compiler is active. Keep builds sequential")
    output = args.output.resolve()
    if output.is_relative_to(ROOT):
        raise ValueError("keep build evidence outside the source checkout")
    output.mkdir(parents=True, exist_ok=False)
    before = source_identity()
    command = ["cargo", "test", "--package", "tests", "--test", "cloud_engine",
               "--features", "testexport", "--no-run", "--message-format=json-render-diagnostics"]
    if args.release:
        command.append("--release")
    binary = None
    with (output / "build.jsonl").open("w") as log:
        process = subprocess.Popen(command, cwd=ROOT, stdout=subprocess.PIPE, text=True)
        for line in process.stdout:
            log.write(line)
            try:
                message = json.loads(line)
            except json.JSONDecodeError:
                continue
            if (message.get("reason") == "compiler-artifact"
                    and message.get("target", {}).get("name") == "cloud_engine"
                    and message.get("executable")):
                binary = Path(message["executable"])
        if process.wait() != 0 or binary is None:
            raise ValueError("build failed or did not produce the cloud_engine test binary")
    if before != source_identity():
        raise ValueError("source changed during build. Rebuild after freezing the source")
    # Other worktrees reuse the target directory. Keep this run's executable
    # stable even if their next Cargo invocation replaces that target artifact.
    built_binary = binary
    binary = output / "cloud_engine"
    shutil.copy2(built_binary, binary)
    manifest = {"schema": 1, "source": before, "binary": str(binary),
                "binary_sha256": digest(binary), "command": command,
                "release": args.release,
                "rustc": subprocess.check_output(["rustc", "-Vv"], cwd=ROOT, text=True),
                "build_finished_unix": time.time()}
    write_json(output / "build.json", manifest)
    print(output / "build.json")


def validate_profile(profile):
    if set(profile) - {"warm_ia"} != PROFILE_FIELDS:
        raise ValueError(f"profile fields must be {sorted(PROFILE_FIELDS)}, optionally warm_ia")
    if not isinstance(profile.get("warm_ia", False), bool):
        raise ValueError("warm_ia must be a boolean")
    for key, value in profile.items():
        if key == "warm_ia":
            continue
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
            raise ValueError(f"{key} must be a finite number")
        if value < 0:
            raise ValueError(f"{key} must be nonnegative")
    for key in ("threads", "victim_rows", "offender_rows", "timeout_ms", "on_slice_us"):
        if not isinstance(profile[key], int) or profile[key] == 0:
            raise ValueError(f"{key} must be a positive integer")
    duration = sum(profile[k] for k in ("steady_secs", "burst_secs", "recovery_secs"))
    if not 0 < duration <= 3600 or profile["drain_secs"] > 120:
        raise ValueError("invalid measurement/drain duration")
    if not 1 <= profile["threads"] <= 64 or profile["timeout_ms"] > 120000:
        raise ValueError("invalid thread count or timeout")
    if max(profile["victim_rows"], profile["offender_rows"]) > 10000000:
        raise ValueError("row count exceeds fixture bound")
    if not 100 <= profile["on_slice_us"] <= 100000:
        raise ValueError("invalid ON cooperative slice")
    if profile["victim_qps"] + profile["offender_qps"] <= 0:
        raise ValueError("at least one tenant must offer requests")
    if duration * profile["victim_qps"] + profile["burst_secs"] * profile["offender_qps"] > 100000:
        raise ValueError("profile exceeds the 100000-request harness memory bound")


def host_identity():
    topology = subprocess.check_output(
        ["lscpu", "-J"], text=True) if sys.platform == "linux" else None
    return {"platform": platform.platform(), "cpu_count": os.cpu_count(),
            "affinity": sorted(os.sched_getaffinity(0)), "lscpu": topology}


def proc_sample(pid):
    """Process CPU includes the fixture. Thread names separate worker CPU."""
    result = {"unix_s": time.time(), "threads": []}
    for path in Path(f"/proc/{pid}/task").glob("*/stat"):
        try:
            stat = path.read_text()
            end = stat.rindex(")")
            fields = stat[end + 2:].split()
            result["threads"].append({"tid": int(path.parent.name),
                "name": stat[stat.index("(") + 1:end],
                "cpu_ticks": int(fields[11]) + int(fields[12])})
        except (FileNotFoundError, ProcessLookupError, PermissionError):
            continue
    try:
        result["status"] = [line for line in Path(f"/proc/{pid}/status").read_text().splitlines()
                            if line.startswith(("VmRSS:", "Threads:", "Cpus_allowed_list:"))]
        stat = Path(f"/proc/{pid}/stat").read_text()
        fields = stat[stat.rindex(")") + 2:].split()
        result["process_cpu_ticks"] = int(fields[11]) + int(fields[12])
    except (FileNotFoundError, ProcessLookupError):
        result["exited"] = True
    return result


def run(args):
    profile = json.loads(args.profile.read_text())
    profile.setdefault("warm_ia", False)
    validate_profile(profile)
    if len(set(args.arms)) != len(args.arms):
        raise ValueError("duplicate arms")
    build_manifest = json.loads(args.build.read_text())
    binary = Path(build_manifest["binary"])
    if digest(binary) != build_manifest["binary_sha256"]:
        raise ValueError("binary changed since build. Produce a new build manifest")
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    host = host_identity()
    write_json(output / "manifest.json", {"schema": 1, "build": build_manifest,
        "profile": profile, "host": host, "clock_ticks": os.sysconf("SC_CLK_TCK"),
        "runner_sha256": digest(Path(__file__)),
        "argv": sys.argv, "arms": args.arms, "repeats": args.repeats,
        "scope": "local real HTTP worker. SQL E2E and production severity are outside this measurement"})
    for repeat in range(args.repeats):
        arms = args.arms if repeat % 2 == 0 else list(reversed(args.arms))
        for arm in arms:
            if digest(binary) != build_manifest["binary_sha256"]:
                raise ValueError("binary drift between arms")
            directory = output / f"pair-{repeat + 1}-{arm}"
            directory.mkdir()
            config = directory / "run.json"
            write_json(config, {"arm": arm, "profile": profile, "output": str(directory)})
            environment = os.environ.copy()
            environment.update(COP_WORKER_BENCH_CONFIG=str(config), CI="1",
                               LOG_FILE=str(directory / "worker.log"))
            command = [str(binary), TEST, "--ignored", "--exact", "--nocapture", "--test-threads=1"]
            started = time.time()
            with (directory / "test.log").open("w") as log, (directory / "cpu.jsonl").open("w") as cpu:
                process = subprocess.Popen(command, cwd=ROOT, env=environment, stdout=log,
                                           stderr=subprocess.STDOUT)
                try:
                    while process.poll() is None:
                        cpu.write(json.dumps(proc_sample(process.pid)) + "\n")
                        cpu.flush()
                        time.sleep(1)
                except BaseException:
                    process.terminate()
                    try:
                        process.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait()
                    raise
            write_json(directory / "exit.json", {"code": process.returncode,
                "started_unix": started, "finished_unix": time.time(), "command": command,
                "compiler_pids_after": cargo_processes()})
            if process.returncode or not (directory / "complete").exists():
                raise ValueError(f"arm failed, evidence retained at {directory}")
            summary = summarize_arm(directory)
            write_json(directory / "summary.json", summary)
            print(directory, flush=True)
    summarize(output)


def quantiles(values):
    """Nearest-rank quantiles from raw observations, with explicit sample count."""
    values = sorted(values)
    result = {"n": len(values)}
    for label, q in (("p50", .5), ("p99", .99), ("p999", .999)):
        result[label] = values[math.ceil(q * len(values)) - 1] if values else None
    return result


def windows(profile):
    steady = profile["steady_secs"]
    burst_end = steady + profile["burst_secs"]
    return [("steady", 0, steady), ("burst", steady, burst_end),
            ("recovery", burst_end, burst_end + profile["recovery_secs"])]


def phase_cpu(points, profile, start_unix, ticks_per_second):
    """Use only sample intervals wholly inside a phase and report their coverage."""
    results = {}
    groups = {"worker_server_cores": "worker-server", "cop_worker_named_threads_cores": "cop-worker",
              "hyper_server_cores": "hyper-server"}
    for phase, begin, end in windows(profile):
        coverage = 0.0
        cpu_seconds = {key: 0.0 for key in ["process_cores", *groups]}
        for left, right in zip(points, points[1:]):
            if (left["unix_s"] - start_unix < begin or right["unix_s"] - start_unix > end
                    or "process_cpu_ticks" not in left or "process_cpu_ticks" not in right):
                continue
            elapsed = right["unix_s"] - left["unix_s"]
            if elapsed <= 0 or right["process_cpu_ticks"] < left["process_cpu_ticks"]:
                continue
            coverage += elapsed
            cpu_seconds["process_cores"] += (right["process_cpu_ticks"] - left["process_cpu_ticks"]) / ticks_per_second
            previous = {thread["tid"]: thread for thread in left["threads"]}
            for thread in right["threads"]:
                old = previous.get(thread["tid"])
                if old is None or old["name"] != thread["name"]:
                    continue
                for key, prefix in groups.items():
                    if thread["name"].startswith(prefix):
                        cpu_seconds[key] += max(0, thread["cpu_ticks"] - old["cpu_ticks"]) / ticks_per_second
        results[phase] = {"coverage_s": coverage,
            **{key: value / coverage if coverage else None for key, value in cpu_seconds.items()}}
    return results


def summarize_arm(directory):
    directory = Path(directory)
    fixture = json.loads((directory / "fixture.json").read_text())
    profile = fixture["profile"]
    samples = [json.loads(line) for line in (directory / "samples.jsonl").read_text().splitlines()]
    identities = {(s["tenant"], s["id"]) for s in samples}
    if len(identities) != len(samples):
        raise ValueError("duplicate primary request samples")
    expected = {"victim": math.ceil(profile["victim_qps"] * sum(
        profile[k] for k in ("steady_secs", "burst_secs", "recovery_secs"))),
        "offender": math.ceil(profile["offender_qps"] * profile["burst_secs"])}
    results = {}
    for tenant in ("victim", "offender"):
        requests = [s for s in samples if s["tenant"] == tenant]
        if sorted(s["id"] for s in requests) != list(range(expected[tenant])):
            raise ValueError(f"missing/unexpected primary samples for {tenant}")
        for sample in requests:
            qps = profile[f"{tenant}_qps"]
            due = sample["id"] / qps + (profile["steady_secs"] if tenant == "offender" else 0)
            phase = next(name for name, begin, end in windows(profile) if begin <= due < end)
            if (not math.isclose(sample["due_s"], due, abs_tol=1e-8)
                    or sample["phase"] != phase
                    or sample["keyspace"] != (1 if tenant == "victim" else 2)):
                raise ValueError("request arrival/profile/keyspace drift")
            if not math.isfinite(sample["finish_s"]) or sample["finish_s"] < due:
                raise ValueError("invalid request completion timestamp")
            if sample["outcome"] == "ok" and (sample["dispatch_s"] is None or sample["http_status"] != 200):
                raise ValueError("invalid successful request")
        results[tenant] = {}
        for phase, begin, end in windows(profile):
            cohort = [s for s in requests if begin <= s["due_s"] < end]
            successful = [s for s in cohort if s["outcome"] == "ok"]
            terminal = [s for s in cohort if s["outcome"] != "censored"]
            outcomes = {}
            for sample in cohort:
                category = sample["outcome"].split(":", 1)[0]
                outcomes[category] = outcomes.get(category, 0) + 1
            duration = end - begin
            finished = [s for s in requests if s["outcome"] == "ok" and begin <= s["finish_s"] < end]
            pool = [s["pool"] for s in cohort if s["pool"] is not None]
            results[tenant][phase] = {
                "offered": len(cohort), "offered_qps": len(cohort) / duration if duration else None,
                "completed_in_window": len(finished),
                "completed_qps": len(finished) / duration if duration else None,
                "outcomes": outcomes,
                "http_success_ms": quantiles([1000 * (s["finish_s"] - s["dispatch_s"]) for s in successful]),
                "offered_success_ms": quantiles([1000 * (s["finish_s"] - s["due_s"]) for s in successful]),
                "terminal_ms": quantiles([1000 * (s["finish_s"] - s["due_s"]) for s in terminal]),
                "generator_lag_ms": quantiles([1000 * (s["dispatch_s"] - s["due_s"])
                    for s in cohort if s["dispatch_s"] is not None]),
                "outstanding_at_end": sum(s["due_s"] < end and
                    (s["finish_s"] >= end or s["outcome"] == "censored") for s in requests),
                "censored_age_lower_bound_ms": [1000 * (s["finish_s"] - s["due_s"])
                    for s in cohort if s["outcome"] == "censored"],
                "pool_samples": len(pool),
                "pool_totals": {key: sum(p[key] for p in pool)
                    for key in ("cpu_ns", "wall_ns", "queue_ns", "wake_ns", "polls")},
            }
    cpu = None
    manifest_path = directory.parent / "manifest.json"
    if (directory / "cpu.jsonl").exists() and manifest_path.exists():
        manifest = json.loads(manifest_path.read_text())
        points = [json.loads(line) for line in (directory / "cpu.jsonl").read_text().splitlines()]
        cpu = phase_cpu(points, profile, fixture["measurement_start_unix_s"], manifest["clock_ticks"])
    return {"arm": fixture["arm"], "profile": profile, "tenants": results, "cpu": cpu,
            "warning": "success percentiles exclude errors/censoring. Inspect outcomes and lower bounds",
            "scope": fixture["latency_scope"]}


def timeline(samples, duration):
    result = {"victim": [], "offender": []}
    for tenant in result:
        requests = [s for s in samples if s["tenant"] == tenant]
        count = math.ceil(duration)
        arrivals, terminals, completions = [0] * count, [0] * count, [[] for _ in range(count)]
        for sample in requests:
            arrivals[math.floor(sample["due_s"])] += 1
            if sample["finish_s"] < duration and sample["outcome"] != "censored":
                bucket = math.floor(sample["finish_s"])
                terminals[bucket] += 1
                if sample["outcome"] == "ok":
                    completions[bucket].append(1000 * (sample["finish_s"] - sample["dispatch_s"]))
        outstanding = 0
        for second in range(count):
            end = min(second + 1, duration)
            outstanding += arrivals[second] - terminals[second]
            result[tenant].append({"at_s": end,
                "offered": arrivals[second], "completed": len(completions[second]),
                "http_ms": quantiles(completions[second]), "outstanding": outstanding})
    return result


def compare(off, on):
    if off["profile"] != on["profile"]:
        raise ValueError("OFF/ON workload profile drift")
    result = {}
    for percentile in ("p50", "p99", "p999"):
        arms = {}
        for arm, summary in (("off", off), ("on", on)):
            phases = summary["tenants"]["victim"]
            baseline = phases["steady"]["http_success_ms"][percentile]
            burst = phases["burst"]["http_success_ms"][percentile]
            arms[arm] = None if baseline is None or burst is None else burst - baseline
        result[percentile] = {"off_burst_minus_steady_ms": arms["off"],
            "on_burst_minus_steady_ms": arms["on"],
            "inflation_reduction_ms": None if None in arms.values() else arms["off"] - arms["on"]}
    return result


def summarize(output):
    output = Path(output)
    manifest = json.loads((output / "manifest.json").read_text())
    reports = {}
    for directory in sorted(output.glob("pair-*-*")):
        if not (directory / "complete").exists():
            continue
        fixture = json.loads((directory / "fixture.json").read_text())
        if fixture["profile"] != manifest["profile"]:
            raise ValueError("fixture profile does not match the frozen manifest")
        reports[directory.name] = summarize_arm(directory)
        write_json(directory / "summary.json", reports[directory.name])
        samples = [json.loads(line) for line in (directory / "samples.jsonl").read_text().splitlines()]
        duration = sum(fixture["profile"][k] for k in ("steady_secs", "burst_secs", "recovery_secs"))
        write_json(directory / "timeline.json", timeline(samples, duration))
    pairs = {}
    for index in range(1, manifest["repeats"] + 1):
        off, on = reports.get(f"pair-{index}-off"), reports.get(f"pair-{index}-on")
        if off is not None and on is not None:
            fixtures = [json.loads((output / f"pair-{index}-{arm}" / "fixture.json").read_text())
                        for arm in ("off", "on")]
            for field in ("profile", "worker_count", "worker_threads", "limiter", "cpu_quota", "ia", "global_gate"):
                if fixtures[0][field] != fixtures[1][field]:
                    raise ValueError(f"OFF/ON environment drift: {field}")
            for field in ("ia_config", "dfs_max_read_throughput"):
                if fixtures[0].get(field) != fixtures[1].get(field):
                    raise ValueError(f"OFF/ON environment drift: {field}")
            pairs[str(index)] = compare(off, on)
    write_json(output / "comparison.json", {"arms": reports, "paired_victim_inflation": pairs,
        "conclusion": "Measurement only. Verify OFF degradation, steady health and scheduling evidence before claiming protection."})
    lines = ["# Local cop worker measurements", "",
        "Real HTTP worker COUNT scans. Latency is worker HTTP client latency, not SQL E2E.", "",
        "| Arm | Tenant | Arrival phase | Requests | Successful P50/P99/P99.9 ms | Completed QPS | Outstanding at phase end | Outcomes |",
        "|---|---|---|---:|---|---:|---:|---|"]
    def fmt(value):
        return "-" if value is None else f"{value:.3f}"
    for arm, summary in reports.items():
        for tenant, phases in summary["tenants"].items():
            for phase, stats in phases.items():
                q = stats["http_success_ms"]
                lines.append(f"| {arm} | {tenant} | {phase} | {stats['offered']} | "
                    f"{fmt(q['p50'])}/{fmt(q['p99'])}/{fmt(q['p999'])} (n={q['n']}) | "
                    f"{fmt(stats['completed_qps'])} | {stats['outstanding_at_end']} | {stats['outcomes']} |")
    lines.extend(["", "Percentiles use successful requests grouped by arrival phase. Completed QPS uses completion windows.",
        "Errors, timeouts and censored requests are retained separately. P99.9 with fewer than 1000 samples is descriptive only.",
        "Per-pair burst-minus-own-steady deltas are in comparison.json. A positive delta difference alone is not an acceptance threshold."])
    lines.extend(["", "| Arm | Phase | CPU sample coverage (s) | Whole process cores | worker-server cores | cop-worker named threads cores |",
                  "|---|---|---:|---:|---:|---:|"])
    for arm, summary in reports.items():
        for phase, stats in (summary["cpu"] or {}).items():
            lines.append(f"| {arm} | {phase} | {fmt(stats['coverage_s'])} | {fmt(stats['process_cores'])} | "
                         f"{fmt(stats['worker_server_cores'])} | {fmt(stats['cop_worker_named_threads_cores'])} |")
    lines.extend(["", "CPU averages use only intervals fully inside a phase. Whole process includes TiKV, mock storage and the client.",
                  "Named worker threads distinguish execution/IO runtimes. cop-worker includes its maintenance thread."])
    (output / "report.md").write_text("\n".join(lines) + "\n")


def render(output):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    output = Path(output)
    manifest = json.loads((output / "manifest.json").read_text())
    directories = sorted(path for path in output.glob("pair-*-*") if (path / "timeline.json").exists())
    if not directories:
        raise ValueError("no completed timelines to plot")
    figure, axes = plt.subplots(3, len(directories), figsize=(6 * len(directories), 9),
                                squeeze=False, sharex="col")
    profile = manifest["profile"]
    for column, path in enumerate(directories):
        series = json.loads((path / "timeline.json").read_text())
        for tenant, color in (("victim", "#1874cd"), ("offender", "#d14b32")):
            points = series[tenant]
            seconds = [p["at_s"] for p in points]
            axes[0][column].plot(seconds, [p["http_ms"]["p99"] for p in points], color=color, label=tenant)
            axes[1][column].stairs([p["completed"] for p in points], [0] + seconds,
                                   color=color, label=f"{tenant} completed")
            axes[1][column].stairs([p["offered"] for p in points], [0] + seconds,
                                   color=color, linestyle=":", label=f"{tenant} offered")
            axes[2][column].plot(seconds, [p["outstanding"] for p in points], color=color, label=tenant)
        for row, label in enumerate(("Successful HTTP P99 (ms)", "Requests / 1s bin", "Outstanding")):
            axes[row][column].axvspan(profile["steady_secs"], profile["steady_secs"] + profile["burst_secs"],
                                     color="#ffb347", alpha=.18, label="offender burst" if row == 0 else None)
            axes[row][column].set_ylabel(label)
            axes[row][column].grid(alpha=.2)
            axes[row][column].legend(fontsize=8)
        axes[0][column].set_title(path.name)
        axes[2][column].set_xlabel("Seconds since measurement start")
        axes[2][column].set_ylim(0, max(1, 1.1 * max(p["outstanding"] for points in series.values() for p in points)))
    figure.suptitle("Local HTTP worker: steady / burst / recovery\nCompletion-time bins. Errors and censoring in report.md", fontsize=11)
    figure.tight_layout()
    figure.savefig(output / "comparison.png", dpi=150, bbox_inches="tight")
    plt.close(figure)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    command = commands.add_parser("build")
    command.add_argument("--output", type=Path, required=True)
    command.add_argument("--release", action="store_true")
    command.set_defaults(function=build)
    command = commands.add_parser("run")
    command.add_argument("--build", type=Path, required=True)
    command.add_argument("--profile", type=Path, required=True)
    command.add_argument("--output", type=Path, required=True)
    command.add_argument("--arms", nargs="+", choices=("off", "on"), default=["off", "on"])
    command.add_argument("--repeats", type=int, choices=range(1, 11), default=2)
    command.set_defaults(function=run)
    command = commands.add_parser("summarize")
    command.add_argument("output", type=Path)
    command.set_defaults(function=lambda args: summarize(args.output))
    command = commands.add_parser("render")
    command.add_argument("output", type=Path)
    command.set_defaults(function=lambda args: render(args.output))
    args = parser.parse_args()
    try:
        args.function(args)
    except (ValueError, OSError, subprocess.CalledProcessError) as error:
        parser.exit(1, f"error: {error}\n")


if __name__ == "__main__":
    main()
