#!/usr/bin/env python3
# Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
# Modifications Copyright 2026 PingCAP, Inc.
"""Independently validate isolated CSE-5235 source-buffer replay artifacts.

The baseline models the historical post-5584/pre-5648 path: correct request
lifetime, a count limit, and no byte admission. This does not exercise HTTP or
claim that the current production DFS path lacks byte admission.
"""

import argparse
import copy
import hashlib
import json
from pathlib import Path


MIB = 1024 * 1024
CASE = "CSE-5235-source-buffer"
BUDGET = 384 * MIB
MEMORY_MAX = 512 * MIB
REQUEST_LIMIT = 64


def require(condition, message):
    if not condition:
        raise ValueError(message)


def read_json(path):
    return json.loads(path.read_text())


def read_records(path):
    return [json.loads(line) for line in path.read_text().splitlines() if line]


def expected_decisions(plan, budget):
    """Predict admission from scheduled sizes and lifetimes, without telemetry."""
    active = {}
    decisions = {}
    peak_bytes = 0
    peak_active = 0
    for request in plan["requests"]:
        active = {key: value for key, value in active.items()
                  if value[0] > request["at_ms"]}
        size = request["bytes"]
        live = sum(value[1] for value in active.values())
        if len(active) == REQUEST_LIMIT:
            reason = "request_count"
        elif budget is not None and live + size > budget:
            reason = "bytes"
        else:
            reason = "admitted"
            active[request["id"]] = (request["at_ms"] + request["hold_ms"], size)
            peak_bytes = max(peak_bytes, live + size)
            peak_active = max(peak_active, len(active))
        decisions[request["id"]] = reason
    return decisions, peak_bytes, peak_active


def validate_records(records, plan, controlled, complete):
    """Reconstruct live allocations from offer/allocation/admit/drop events."""
    starts = [row for row in records if row["event"] == "admission_start"]
    require(len(starts) == 1, "missing unique admission_start")
    start = starts[0]
    budget = BUDGET if controlled else None
    require(start["case"] == CASE and start["prototype_enabled"] is controlled,
            "wrong case or allocation path")
    require(start["control_budget_bytes"] == budget
            and start["request_limit"] == REQUEST_LIMIT
            and start["plan_requests"] == len(plan["requests"]),
            "startup budget, request limit, or plan length differs")
    active = {}
    allocated = set()
    allocation_times = {}
    offered_requests = {}
    admitted = set()
    completed = set()
    rejected = {}
    offered = []
    snapshots = []
    results = []
    pending = None
    snapshot_due = False
    peak_bytes = 0
    peak_active = 0
    first_byte_rejection = None
    smaller_admission = None
    recovery = None
    arrival_lateness = []
    previous_elapsed = 0
    predictions, predicted_peak, predicted_active = expected_decisions(plan, budget)
    for row in records:
        event = row["event"]
        require(event != "failed", "replay reported an invariant failure")
        require(not snapshot_due or event == "admission_snapshot",
                "decision or completion was not followed by a snapshot")
        require(row["elapsed_ms"] >= previous_elapsed, "event timestamps moved backwards")
        previous_elapsed = row["elapsed_ms"]
        if event == "request_offered":
            require(pending is None and len(offered) < len(plan["requests"]),
                    "overlapping or excess request offers")
            request = plan["requests"][len(offered)]
            require(row["id"] == request["id"]
                    and row["requested_bytes"] == request["bytes"]
                    and row["hold_ms"] == request["hold_ms"]
                    and row["at_ms"] == request["at_ms"], "workload changed")
            pending = request
            offered.append(row["id"])
            offered_requests[row["id"]] = request
            if row["id"] == plan["requests"][-1]["id"]:
                recovery = {"id": row["id"], "live_bytes_before": sum(active.values()),
                            "active_requests_before": len(active), "elapsed_ms": row["elapsed_ms"]}
            lateness = row["elapsed_ms"] - start["elapsed_ms"] - request["at_ms"]
            require(lateness >= -1, "request arrived before its scheduled time")
            arrival_lateness.append(max(lateness, 0))
        elif event in ("allocation_completed", "request_admitted", "request_rejected"):
            require(pending is not None and row["id"] == pending["id"]
                    and row["requested_bytes"] == pending["bytes"],
                    f"{event} lacks its matching offer")
            request_id = row["id"]
            size = row["requested_bytes"]
            live = sum(active.values())
            if event == "allocation_completed":
                require(request_id not in allocated, "duplicate allocation")
                require(len(active) < REQUEST_LIMIT, "allocation exceeded request limit")
                require(budget is None or live + size <= budget,
                        "allocation exceeded byte budget")
                allocated.add(request_id)
                allocation_times[request_id] = row["elapsed_ms"]
            elif event == "request_admitted":
                require(request_id in allocated and request_id not in admitted,
                        "admission lacks a unique allocation")
                require(predictions[request_id] == "admitted",
                        "admission differs from independent schedule model")
                active[request_id] = size
                admitted.add(request_id)
                peak_bytes = max(peak_bytes, sum(active.values()))
                peak_active = max(peak_active, len(active))
                if (first_byte_rejection is not None and smaller_admission is None
                        and size < first_byte_rejection["requested_bytes"]
                        and len(completed) == first_byte_rejection["completed_before"]):
                    smaller_admission = {"id": request_id, "requested_bytes": size,
                                         "live_bytes_before": live, "live_bytes_after": live + size,
                                         "elapsed_ms": row["elapsed_ms"]}
                pending = None
                snapshot_due = True
            else:
                require(request_id not in allocated, "rejected request allocated a payload")
                require(row["reason"] == predictions[request_id]
                        and row["live_bytes_before"] == live, "invalid rejection")
                require(row["reason"] == "bytes" and controlled
                        and live + size > budget and len(active) < REQUEST_LIMIT,
                        "expected a byte rejection below the request limit")
                rejected[request_id] = row["reason"]
                if first_byte_rejection is None:
                    first_byte_rejection = {"id": request_id, "requested_bytes": size,
                                            "live_bytes_before": live, "active_requests_before": len(active),
                                            "completed_before": len(completed),
                                            "elapsed_ms": row["elapsed_ms"]}
                pending = None
                snapshot_due = True
        elif event == "request_completed":
            request_id = row["id"]
            require(request_id in active and request_id not in completed
                    and row["requested_bytes"] == active[request_id],
                    "completion lacks an active allocation")
            require(row["elapsed_ms"] - allocation_times[request_id]
                    >= offered_requests[request_id]["hold_ms"] - 1,
                    "payload was released before its planned holding time")
            del active[request_id]
            completed.add(request_id)
            snapshot_due = True
        elif event in ("admission_snapshot", "admission_result"):
            require(pending is None, "snapshot interrupts an allocation decision")
            expected = {"active_requests": len(active), "live_bytes": sum(active.values()),
                        "peak_live_bytes": peak_bytes, "admitted": len(admitted),
                        "completed": len(completed), "rejected": len(rejected),
                        "offered": len(offered), "budget_bytes": budget,
                        "request_limit": REQUEST_LIMIT, "prototype_enabled": controlled,
                        "reserved_bytes": sum(active.values()) if controlled else None,
                        "trace_bytes": sum(active.values()) if controlled else None}
            require(all(row[key] == value for key, value in expected.items()),
                    f"independent allocation reconstruction differs: {expected}")
            snapshots.append(row)
            snapshot_due = False
            if event == "admission_result":
                results.append(row)
    require(snapshots, "no allocation snapshots")
    require(allocated == admitted, "completed allocation was never admitted")
    require(not admitted & rejected.keys(), "request was both admitted and rejected")
    if complete:
        require(len(results) == 1 and pending is None and not active,
                "successful run lacks a drained final result")
        require(any(row["event"] == "passed" for row in records), "missing replay success")
        require(len(offered) == len(plan["requests"]) and admitted == completed,
                "successful run did not finish all admitted requests")
        expected_admitted = {key for key, value in predictions.items() if value == "admitted"}
        require(admitted == expected_admitted and len(admitted) + len(rejected) == len(offered)
                and peak_bytes == predicted_peak and peak_active == predicted_active,
                "completed workload differs from independent plan prediction")
        require(recovery is not None and recovery["id"] in completed
                and recovery["live_bytes_before"] == 0 and recovery["active_requests_before"] == 0,
                "recovery request did not arrive after drain and complete")
        if controlled:
            require(rejected and smaller_admission is not None,
                    "did not admit a smaller request after a large rejection before any completion")
    else:
        require(not results and not rejected and active,
                "OOM baseline finished, rejected requests, or had no retained source buffers")
        require(peak_active < REQUEST_LIMIT, "OOM baseline reached the count limit")
    return {"offered": len(offered), "admitted": len(admitted), "completed": len(completed),
            "rejected": len(rejected), "rejected_ids": sorted(rejected),
            "peak_recorded_live_bytes": peak_bytes, "peak_active_requests": peak_active,
            "verified_snapshots": len(snapshots), "final_snapshot": snapshots[-1],
            "max_arrival_lateness_ms": max(arrival_lateness),
            "pending_request_at_termination": None if pending is None else pending["id"],
            "active_ids_at_termination": sorted(active),
            "smaller_request_admitted_after_large_rejection": smaller_admission is not None,
            "first_byte_rejection": first_byte_rejection,
            "smaller_admission_before_any_completion": smaller_admission,
            "recovery_arrival": recovery,
            "recovery_completed": plan["requests"][-1]["id"] in completed}


def analyze_run(path, controlled, expect_oom):
    manifest = read_json(path / "manifest.json")
    summary = read_json(path / "summary.json")
    plan_raw = (path / "plan.json").read_bytes()
    plan = json.loads(plan_raw)
    mode = "controlled" if controlled else "baseline"
    require(manifest["effective_mode"] == summary["effective_mode"] == mode,
            "runner mode mismatch")
    require(manifest["control_budget_bytes"] == (BUDGET if controlled else None),
            "runner configured an unexpected prototype budget")
    require(hashlib.sha256(plan_raw).hexdigest() == manifest["plan_sha256"],
            "saved plan hash differs from runner manifest")
    require(plan["case"] == CASE and plan["request_limit"] == REQUEST_LIMIT
            and len({r["id"] for r in plan["requests"]})
            == len(plan["requests"]), "wrong case or duplicate request IDs")
    require(manifest["memory_max"] == MEMORY_MAX and manifest["memory_swap_max"] == 0,
            "requested cgroup limits differ")
    gate = summary["child_before_exec"]
    require(gate["memory.max"] == MEMORY_MAX and gate["memory.swap.max"] == 0
            and gate["pids.max"] == 64 and gate["memory.oom.group"] == 1,
            "verified cgroup limits differ")
    require(summary["scope_verified"] and not summary["cleanup_errors"],
            "runner isolation or cleanup failed")
    require(summary["anchor_oom_kill_delta"] == 0
            and summary["anchor_properties"]["ActiveState"] == "active",
            "independent anchor was affected")
    before = summary["parent_before"]["memory.events"]
    after = summary["parent_after"]["memory.events"]
    oom, killed = after["oom"] - before["oom"], after["oom_kill"] - before["oom_kill"]
    target = summary["target_properties"]
    if expect_oom:
        require(summary["outcome"] == "confirmed_oom" and oom > 0 and killed > 0
                and (target["Result"] == "oom-kill" or
                     (int(target["ExecMainCode"]) == 2 and int(target["ExecMainStatus"]) == 9)),
                "baseline OOM lacks independent kernel and process evidence")
    else:
        require(summary["outcome"] == "no_oom" and oom == killed == 0
                and target["Result"] == "success" and int(target["ExecMainCode"]) == 1
                and int(target["ExecMainStatus"]) == 0, "expected a clean exit without OOM")
    samples = read_records(path / "samples.jsonl")
    child_samples = [row["child"]["memory.current"] for row in samples
                     if row.get("child") and isinstance(row["child"].get("memory.current"), int)]
    require(child_samples, "no independent child cgroup samples")
    result = validate_records(read_records(path / "child.jsonl"), plan, controlled, not expect_oom)
    result.update({"run": path.name, "artifact_directory": str(path.resolve()),
                   "prototype_enabled": controlled, "outcome": summary["outcome"],
                   "control_budget_bytes": manifest["control_budget_bytes"],
                   "plan_sha256": manifest["plan_sha256"],
                   "binary_sha256": manifest["binary_sha256"],
                   "peak_cgroup_bytes": int(target["MemoryPeak"]),
                   "peak_sampled_cgroup_bytes": max(child_samples),
                   "oom_delta": oom, "oom_kill_delta": killed,
                   "target_result": target["Result"], "cleanup_errors": []})
    return result, plan


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for argument in ("baseline", "controlled", "small-baseline", "output-dir"):
        parser.add_argument("--" + argument, required=True, type=Path)
    args = parser.parse_args()
    baseline, plan = analyze_run(args.baseline, controlled=False, expect_oom=True)
    controlled, controlled_plan = analyze_run(args.controlled, controlled=True, expect_oom=False)
    small, small_plan = analyze_run(args.small_baseline, controlled=False, expect_oom=False)
    require(plan == controlled_plan and baseline["plan_sha256"] == controlled["plan_sha256"],
            "baseline and prototype workloads differ")
    normalized = copy.deepcopy(small_plan)
    require(len(normalized["requests"]) == len(plan["requests"]), "small workload count differs")
    for small_request, request in zip(normalized["requests"], plan["requests"]):
        require(small_request["bytes"] == MIB, "small workload payload is not 1 MiB")
        small_request["bytes"] = request["bytes"]
    require(normalized == plan, "small workload differs beyond payload sizes")
    runs = [baseline, controlled, small]
    require(len({row["binary_sha256"] for row in runs}) == 1, "runs used different binaries")
    require(small["rejected"] == 0 and small["peak_active_requests"] == REQUEST_LIMIT,
            "small workload did not exercise the same count ceiling")
    validation = {"accepted": True, "same_binary": True, "same_mixed_plan": True,
                  "small_plan_only_changes_sizes": True, "independent_allocation_ledger": True,
                  "kernel_oom_evidence_and_cleanup": True,
                  "analyzer_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                  "scope": "Synthetic historical post-5584/pre-5648 source-buffer admission gap",
                  "limitations": ["No deployed DFS service, HTTP stack, or original SQL replay.",
                                  "Recorded live peaks may omit an allocation interrupted by OOM.",
                                  "Source review establishes the pre-allocation gate; events alone do not.",
                                  "Current production DFS already has byte admission from PR #5648."]}
    args.output_dir.mkdir(parents=True, exist_ok=True)
    output = {"validation": validation, "runs": runs}
    (args.output_dir / "results.json").write_text(json.dumps(output, ensure_ascii=False, indent=2) + "\n")
    lines = ["# CSE-5235：字节准入对照验证", "",
             "抽象复现 #5584 后、#5648 前的完整 source buffer 风险：两组生命周期均正确，",
             "均限制 64 个请求；原型额外在分配前申请 384 MiB 公共预算。容器上限 512 MiB，swap=0。",
             "每组执行一次，使用同一二进制的独立分配路径；混合大小两组计划文件完全一致。", "",
             "| 组别 | 结果 | 到达/接收/完成/拒绝 | 已记录 buffer 峰值 MiB | cgroup 峰值 MiB | 在途请求峰值 | oom/oom_kill Δ |",
             "|---|---|---|---:|---:|---:|---|" ]
    for name, row in zip(("混合大小基线", "混合大小原型", "全 1 MiB 基线"), runs):
        lines.append(f"| {name} | {row['outcome']} | "
                     f"{row['offered']}/{row['admitted']}/{row['completed']}/{row['rejected']} | "
                     f"{row['peak_recorded_live_bytes'] / MIB:g} | {row['peak_cgroup_bytes'] / MIB:.3f} | "
                     f"{row['peak_active_requests']} | {row['oom_delta']}/{row['oom_kill_delta']} |")
    rejected = controlled["first_byte_rejection"]
    accepted = controlled["smaller_admission_before_any_completion"]
    recovery = controlled["recovery_arrival"]
    lines += ["", "独立分析器按请求 ID 复算每次分配、准入、释放与存活字节，并对照固定负载独立预测结果。",
              "混合大小基线在触达请求数上限前 OOM；同样到达节奏与持有时间、仅缩小 payload 的基线正常完成。",
              f"原型第一次拒绝发生于请求 ID {rejected['id']}：已有 {rejected['active_requests_before']} 个请求、"
              f"{rejected['live_bytes_before'] / MIB:g} MiB 数据，再申请 {rejected['requested_bytes'] / MIB:g} MiB 会超过预算。",
              f"此前请求尚未完成释放，随后 ID {accepted['id']} 的 {accepted['requested_bytes'] / MIB:g} MiB 仍获准，"
              f"存活数据变为 {accepted['live_bytes_after'] / MIB:g} MiB。这次差异由请求大小决定，未触发计数上限。",
              f"ID {recovery['id']} 在 {recovery['elapsed_ms']} ms 到达时已有数据和请求均已清零，恢复请求获准并完成。",
              "拒绝事件没有对应的 payload 分配完成事件；分配前拒绝的调用顺序由源码审查确认。", "",
              "本实验不使用缓存或共享引用，不依赖修复配额提前归还；生效差异是新增的分配前字节准入。",
              "代价是过载拒绝，并不表示所有请求仍能完成。384 MiB 是实验预算，不是生产推荐值。",
              "这里是历史机制的抽象实验：原 #5235 已修复，当前生产 DFS 已有 #5648 字节准入。",
              "已记录 buffer 峰值不等于 OOM 瞬间的精确分配量，也不等于进程总内存。", ""]
    (args.output_dir / "report.md").write_text("\n".join(lines))
    print(json.dumps({"accepted": True, "results": str(args.output_dir / "results.json"),
                      "report": str(args.output_dir / "report.md")}, ensure_ascii=False))


if __name__ == "__main__":
    main()
