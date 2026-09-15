#!/usr/bin/env python3
"""Recompute the GC-driven major compaction gates from collected shard stats and
cut the safe point advance into steps of N regions.

Input: the directory written by `gc-advance.sh collect` (store-<id>.json +
manifest.txt). Output: steps.csv (one target TSO per
step), overview.txt, candidates.csv and summary.json.

Gate logic mirrors `Shard::check_need_gc_compaction` on release-nextgen-20251011
(components/kvengine/src/shard.rs:1458):
  gate 1  lv2plus_max_ts <= gc_safe_point
  gate 2  tombs >= tombs_count && entries >= tombs && tombs/entries >= tombs_ratio
  gate 3  old_data_size >= old_data_size_min && old_data_size/data_size >= old_data_ratio
Gate 3's byte counter is not exported per level, so it is estimated from
old_entries/entries * data_size and reported separately (included in the plan
by default because missing it errs on the dangerous side).
"""
import argparse
import csv
import datetime as dt
import glob
import json
import os
import re
import sys
from collections import defaultdict

UTC = dt.timezone.utc
CST = dt.timezone(dt.timedelta(hours=8))
MIB = 1024 * 1024
MAX_TABLE_ROWS = 50   # rows in steps.csv; run only ever executes row 1
HIST_ROWS = 12        # time slices in the overview histogram
HIST_WIDTH = 36       # widest bar, in characters
HIST_TICK = 9         # a tick label every N blocks


def tso_to_dt(tso):
    return dt.datetime.fromtimestamp((tso >> 18) / 1000.0, tz=UTC)


def dt_to_tso(t):
    return int(t.timestamp() * 1000) << 18


def parse_ts_arg(s):
    """Accept a decimal TSO or an RFC3339 time with timezone."""
    if re.fullmatch(r"\d+", s):
        return int(s)
    t = dt.datetime.fromisoformat(s.replace("Z", "+00:00"))
    if t.tzinfo is None:
        raise ValueError("time must carry a timezone: %s" % s)
    return dt_to_tso(t)


def parse_size(s):
    m = re.fullmatch(r"(\d+(?:\.\d+)?)\s*([KMG]i?B?)?", s.strip(), re.I)
    if not m:
        raise ValueError("bad size: %s" % s)
    mult = {"": 1, "K": 1024, "M": MIB, "G": 1024 * MIB}[(m.group(2) or "")[:1].upper()]
    return int(float(m.group(1)) * mult)


def norm_keys(obj):
    """serde kebab-case -> snake_case, recursively."""
    if isinstance(obj, dict):
        return {k.replace("-", "_"): norm_keys(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [norm_keys(x) for x in obj]
    return obj


def fmt_time(tso):
    t = tso_to_dt(tso)
    return t.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z", t.astimezone(CST).strftime("%Y-%m-%d %H:%M:%S")


# ---------------------------------------------------------------- loading

def load_store_files(stats_dir):
    """Return (records, store_meta, issues). One record per (store, shard)."""
    records, store_meta, issues = [], {}, []
    files = sorted(glob.glob(os.path.join(stats_dir, "store-*.json")))
    if not files:
        sys.exit("no store-*.json under %s" % stats_dir)
    for path in files:
        sid = int(re.search(r"store-(\d+)\.json$", path).group(1))
        with open(path) as f:
            shards = norm_keys(json.load(f))
        store_meta[sid] = {"shards": len(shards)}
        for s in shards:
            records.append(shard_record(sid, s))
    return records, store_meta, issues


def shard_record(store_id, s):
    write_cf = s["cfs"][0]["levels"] if s.get("cfs") else []
    lv2 = [l for l in write_cf if l["level"] >= 2]
    entries = sum(l["entries"] for l in lv2)
    tombs = sum(l["tombs"] for l in lv2)
    old_entries = sum(l["old_entries"] for l in lv2)
    data_size = sum(l["data_size"] for l in lv2)
    return {
        "store": store_id,
        "id": s["id"],
        "ver": s["ver"],
        "active": bool(s.get("active")),
        "compacting": bool(s.get("compacting")),
        "manual_major": bool(s.get("manual_major_compaction")),
        "unconverted_l0": int(s.get("unconverted_l0_count", 0)),
        "lv2plus_max_ts": max([l["max_ts"] for l in lv2], default=0),
        "entries": entries,
        "tombs": tombs,
        "old_entries": old_entries,
        "data_size": data_size,
        "num_tables_lv2": sum(l["num_tables"] for l in lv2),
    }


def collect_time(stats_dir):
    """UTC time of the collection, from the manifest's first line."""
    try:
        line = open(os.path.join(stats_dir, "manifest.txt")).readline()
        return dt.datetime.strptime(line[1:20], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=UTC)
    except (OSError, ValueError):
        return None


def drift_since(prev_dir, shards):
    """Leader shards whose lv2plus_max_ts moved later since a previous collection
    (same epoch). Normal L1->L2 compactions do this; a moved shard leaves its step."""
    prev_records, _, _ = load_store_files(prev_dir)
    prev = {r["id"]: r for r in prev_records if r["active"]}
    moved = [sid for sid, cur in shards.items()
             if sid in prev and prev[sid]["ver"] == cur["ver"] and cur["lv2plus_max_ts"] > prev[sid]["lv2plus_max_ts"]]
    return moved, len(prev)


def dedup(records, duplicates):
    """One row per shard id, newest version wins.

    Collection asks each store only for the shards it leads, so a shard normally appears
    once. It appears twice when leadership moved between listing and fetching; that is
    counted, because a jump in the count means the cluster is churning, and otherwise
    ignored because either copy is usable.
    """
    shards = {}
    for r in records:
        prev = shards.get(r["id"])
        if prev is None:
            shards[r["id"]] = r
            continue
        duplicates[0] += 1
        if r["ver"] > prev["ver"]:
            shards[r["id"]] = r
    return shards


# ---------------------------------------------------------------- gates

def evaluate(sh, a):
    e, t = sh["entries"], sh["tombs"]
    gate2 = t >= a.tombs_count and e >= t and e > 0 and t / e >= a.tombs_ratio
    old_ratio = sh["old_entries"] / e if e else 0.0
    est_old_bytes = old_ratio * sh["data_size"]
    gate3_est = est_old_bytes >= a.old_data_size and sh["data_size"] > 0 and old_ratio >= a.old_data_ratio
    sh["tombs_ratio"] = t / e if e else 0.0
    sh["gate2"] = gate2
    sh["old_ratio_est"] = old_ratio
    sh["est_old_bytes"] = est_old_bytes
    sh["gate3_est"] = gate3_est
    sh["candidate"] = gate2 or (True and gate3_est)
    # Blast radius if the old-data estimate is wrong: the engine compares bytes, we only
    # have entry counts, so anything within `margin` of either threshold might still fire.
    borderline = sh["data_size"] > 0 and (old_ratio >= a.old_data_ratio * a.old_data_possible_fraction
                                          or est_old_bytes >= a.old_data_size * a.old_data_possible_fraction)
    # The engine compares old-version BYTES; the estimate above only has entry counts and
    # assumes old versions are the average record size, so it understates whenever they
    # are larger. `borderline` widens it by a margin but is still an estimate. The only
    # statement that holds without byte data: the gate cannot fire unless the shard holds
    # some old version and is itself at least the byte threshold. Anything that passes
    # that test has to count toward the blast radius, or the radius is not a bound.
    unprovable = sh["old_entries"] > 0 and sh["data_size"] >= a.old_data_size
    sh["possible"] = gate2 or gate3_est or borderline or unprovable
    sh["possible_only_unprovable"] = sh["possible"] and not (gate2 or gate3_est or borderline)
    sh["transient_block"] = sh["compacting"] or sh["manual_major"] or sh["unconverted_l0"] > 0
    return sh


# ---------------------------------------------------------------- steps

def budget_end(sorted_ts, budget):
    """Largest timestamp in `sorted_ts` that keeps the count within `budget`.

    Shards sharing one max_ts cannot be split across steps, so stopping at the Nth
    element would drag in the rest of its group and silently overshoot. Stop at the
    end of the last whole group that fits instead. When even the first group is over
    budget, return it anyway: cut_steps reports that as the tie_overflow hard boundary.
    """
    chosen, i = None, 0
    while i < len(sorted_ts):
        ts = sorted_ts[i]
        j = i
        while j < len(sorted_ts) and sorted_ts[j] == ts:
            j += 1
        if j > budget:
            break
        chosen, i = ts, j
    return chosen if chosen is not None else sorted_ts[0]


def pick_target(prev, cands, possibles, a, end_tso):
    """Smallest of the three limits, so the tightest one decides the step.
    regions: the predicted release count. max-possible: what could fire if the
    old-data estimate is wrong. hours: wall-clock span, the only limit that does
    not depend on our own gate recompute."""
    limits = []
    after = [c["lv2plus_max_ts"] for c in cands if c["lv2plus_max_ts"] > prev]
    if len(after) >= a.regions_per_step:
        limits.append(("regions", budget_end(after, a.regions_per_step)))
    poss = [s["lv2plus_max_ts"] for s in possibles if s["lv2plus_max_ts"] > prev]
    if a.max_possible_regions and len(poss) >= a.max_possible_regions:
        limits.append(("max-possible", budget_end(poss, a.max_possible_regions)))
    if a.max_step_hours:
        limits.append(("hours", dt_to_tso(tso_to_dt(prev) + dt.timedelta(hours=a.max_step_hours))))
    if not limits:
        return end_tso, "end"
    reason, target = min(limits, key=lambda x: x[1])
    return (end_tso, "end") if target >= end_tso else (target, reason)


def cut_steps(cands, possibles, start_tso, end_tso, a, issues):
    """cands and possibles sorted by lv2plus_max_ts. Each step is bounded by the
    tightest of the three limits; a step may still release more than regions_per_step when
    shards share one max_ts, which cannot be split."""
    steps, prev, cum = [], start_tso, 0
    while prev < end_tso and len(steps) < MAX_TABLE_ROWS:
        target, reason = pick_target(prev, cands, possibles, a, end_tso)
        if target <= prev:
            issues.append(("no_progress", prev, "limits leave no room past %d" % prev))
            break
        group = [c for c in cands if prev < c["lv2plus_max_ts"] <= target]
        poss = [s for s in possibles if prev < s["lv2plus_max_ts"] <= target]
        tie = sum(1 for c in group if c["lv2plus_max_ts"] == target)
        if tie > a.regions_per_step:
            issues.append(("tie_overflow", target, "%d shards share max_ts, step limit %d" % (tie, a.regions_per_step)))
        elif reason == "regions" and len(group) > a.regions_per_step:
            issues.append(("step_overshoot", target, "step releases %d, limit %d" % (len(group), a.regions_per_step)))
        cum += len(group)
        steps.append(make_step(len(steps) + 1, target, group, poss, cum, reason))
        prev = target
    return steps


def make_step(k, target, group, poss, cum, limited_by):
    utc, cst = fmt_time(target)
    return {
        "step": k,
        "target_tso": target,
        "target_time_utc": utc,
        "target_time_cst": cst,
        "released": len(group),
        "possible": len(poss),
        "limited_by": limited_by,
        "is_end": limited_by == "end",
    }


# ---------------------------------------------------------------- outputs

def write_outputs(a, shards, steps, store_meta, issues, cur_sp, end_tso, now, duplicates=0):
    os.makedirs(a.out_dir, exist_ok=True)
    cands = [s for s in shards.values() if s["candidate"]]
    in_plan = [s for s in cands if cur_sp < s["lv2plus_max_ts"] <= end_tso]
    already = [s for s in cands if s["lv2plus_max_ts"] <= cur_sp]
    future = [s for s in cands if s["lv2plus_max_ts"] > end_tso]
    gate2_only = [s for s in in_plan if s["gate2"]]
    est_only = [s for s in in_plan if not s["gate2"] and s["gate3_est"]]

    with open(os.path.join(a.out_dir, "steps.csv"), "w", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(["step", "target_tso", "target_time_utc", "target_time_cst", "span_hours",
                    "released_regions", "possible_regions", "limited_by"])
        prev = cur_sp
        for s in steps:
            span = (tso_to_dt(s["target_tso"]) - tso_to_dt(prev)).total_seconds() / 3600
            w.writerow([s["step"], s["target_tso"], s["target_time_utc"], s["target_time_cst"],
                        "%.2f" % span, s["released"], s["possible"], s["limited_by"]])
            prev = s["target_tso"]

    with open(os.path.join(a.out_dir, "candidates.csv"), "w", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        cols = ["id", "ver", "store", "lv2plus_max_ts", "max_ts_cst", "entries", "tombs",
                "tombs_ratio", "old_entries", "old_ratio_est", "data_size", "est_old_bytes",
                "gate2", "gate3_est", "candidate", "possible", "transient_block", "class"]
        w.writerow(cols)
        for s in sorted(shards.values(), key=lambda x: x["lv2plus_max_ts"]):
            if s["lv2plus_max_ts"] <= cur_sp:
                cls = "already_released" if s["candidate"] else "mature_not_candidate"
            elif s["lv2plus_max_ts"] > end_tso:
                cls = "beyond_end" if s["candidate"] else "beyond_end_not_candidate"
            else:
                cls = "plan" if s["candidate"] else "not_candidate"
            row = dict(s, max_ts_cst=fmt_time(s["lv2plus_max_ts"])[1], tombs_ratio="%.4f" % s["tombs_ratio"],
                       old_ratio_est="%.4f" % s["old_ratio_est"], est_old_bytes=int(s["est_old_bytes"]))
            row["class"] = cls
            w.writerow([row[c] for c in cols])
    summary = {
        "generated_at_utc": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "stats_dir": os.path.abspath(a.stats_dir),
        "stores": len(store_meta),
        "shards_total": len(shards),
        "current_safe_point": {"tso": cur_sp, "time_utc": fmt_time(cur_sp)[0], "time_cst": fmt_time(cur_sp)[1]},
        "end_target": {"tso": end_tso, "time_utc": fmt_time(end_tso)[0], "time_cst": fmt_time(end_tso)[1]},
        "regions_per_step": a.regions_per_step,
        "max_possible_regions": a.max_possible_regions,
        "max_step_hours": a.max_step_hours,
        "old_data_possible_fraction": a.old_data_possible_fraction,
        "thresholds": {"tombs_count": a.tombs_count, "tombs_ratio": a.tombs_ratio,
                       "old_data_size": a.old_data_size, "old_data_ratio": a.old_data_ratio},
        "candidates_in_plan": len(in_plan),
        "candidates_in_plan_gate2_exact": len(gate2_only),
        "candidates_in_plan_old_data_estimate_only": len(est_only),
        "candidates_already_released": len(already),
        "candidates_beyond_end": len(future),
        "steps": len(steps),
        "tie_overflow": any(i[0] == "tie_overflow" for i in issues),
        "duplicate_shards": duplicates,
        # What one unthrottled GC jump would release right now, and what lands in
        # the last gc-run-interval before the end target (the refill rate near "now").
        "backlog": len(in_plan),
        "backlog_possible": sum(1 for s in shards.values() if s["possible"] and cur_sp < s["lv2plus_max_ts"] <= end_tso),
        # Of those, the ones in only because the entry-count estimate cannot rule them
        # out. A large share here means the blast-radius bound is doing most of the work.
        "backlog_possible_unprovable": sum(1 for s in shards.values() if s["possible_only_unprovable"] and cur_sp < s["lv2plus_max_ts"] <= end_tso),
    }
    if a.previous_stats:
        moved, prev_leaders = drift_since(a.previous_stats, shards)
        t_prev, t_now = collect_time(a.previous_stats), collect_time(a.stats_dir)
        minutes = (t_now - t_prev).total_seconds() / 60 if t_prev and t_now else None
        summary["drift"] = {"since": os.path.abspath(a.previous_stats), "minutes": round(minutes, 1) if minutes else None,
                            "shards_moved_later": len(moved), "compared": prev_leaders,
                            "per_minute": round(len(moved) / minutes, 2) if minutes else None}
    with open(os.path.join(a.out_dir, "summary.json"), "w") as f:
        json.dump(summary, f, indent=2)
    with open(os.path.join(a.out_dir, "steps_detail.json"), "w") as f:
        json.dump(steps, f, indent=1)

    overview = ascii_overview(a, summary, steps, shards, cur_sp, end_tso, now)
    with open(os.path.join(a.out_dir, "overview.txt"), "w") as f:
        f.write(overview + "\n")
    summary["_overview"] = overview
    return summary


def ascii_overview(a, summary, steps, shards, cur_sp, end_tso, now):
    """Terminal-only view of the plan: this runs in a pod, there is no browser and
    no matplotlib. Answers, in order: where is the safe point going, when along the
    way does the work pile up, what do the first steps do, what does it all cost."""
    W = 72
    L = ["", "PLAN OVERVIEW", "=" * W]
    window = [s for s in shards.values() if cur_sp < s["lv2plus_max_ts"] <= end_tso]
    cands = [s for s in window if s["candidate"]]
    poss = [s for s in window if s["possible"]]
    t0, t1 = tso_to_dt(cur_sp), tso_to_dt(end_tso)
    gap_h = (t1 - t0).total_seconds() / 3600

    L.append("  read %d stores, %d shards; gates from /config: tombs %d / %s,"
             % (summary["stores"], summary["shards_total"], a.tombs_count, a.tombs_ratio))
    L.append("  old data %s / %s" % (humanize_bytes(a.old_data_size), a.old_data_ratio))
    L.append("  bounds per step: %d region%s released, %s possible, %s of safe point;" % (
        a.regions_per_step, "" if a.regions_per_step == 1 else "s",
        a.max_possible_regions or "unlimited", humanize_hours(a.max_step_hours) if a.max_step_hours else "no hours cap"))
    L.append("  a shard counts as possible from %.2f of the old-data gate" % a.old_data_possible_fraction)
    L.append("")
    L.append("WHERE THE SAFE POINT IS GOING")
    L.append("  stuck at  %s (UTC+8)   %s behind now" % (summary["current_safe_point"]["time_cst"],
                                                     humanize_hours((now - t0).total_seconds() / 3600)))
    L.append("  target    %s (UTC+8)   now - %d min" % (summary["end_target"]["time_cst"], a.end_lag_min))
    L.append("  to cross  %s of safe point, in %d steps" % (humanize_hours(gap_h), len(steps)))
    L.append("  expecting %d regions to compact%s" % (
        len(cands), "" if len(poss) == len(cands) else ", up to %d if the old-data" % len(poss)))
    if len(poss) != len(cands):
        L.append("            estimate is wrong: the engine compares bytes, we only have")
        L.append("            entry counts, so every shard with old versions that the")
        L.append("            estimate cannot rule out is counted")

    # When the work comes due, over equal slices of the range the safe point sweeps.
    # Equal slices, not log buckets: the operator needs to see which calendar stretch
    # is dense, and a log axis hides a flat month followed by a busy day.
    L.append("")
    L.append("WHEN THOSE REGIONS COME DUE")
    fill, rest = hist_glyphs()
    L.append("  one row = %s of the range the safe point sweeps, oldest first"
             % humanize_hours(gap_h / HIST_ROWS))
    L.append("  expected  regions that should compact           drawn as %s" % (fill * 3))
    L.append("  at worst  plus ones the old-data estimate may   drawn as %s" % (rest * 3))
    L.append("            be wrong about")
    span = max((t1 - t0).total_seconds(), 1.0)
    def slot(sh):
        f = (tso_to_dt(sh["lv2plus_max_ts"]) - t0).total_seconds() / span
        return min(HIST_ROWS - 1, max(0, int(f * HIST_ROWS)))
    rows = []
    for i in range(HIST_ROWS):
        c = sum(1 for x in cands if slot(x) == i)
        p = sum(1 for x in poss if slot(x) == i)
        rows.append((t0 + dt.timedelta(seconds=span * i / HIST_ROWS), c, p))
    peak = max((p for _, _, p in rows), default=0)
    per = max(1, -(-peak // HIST_WIDTH))   # regions per block, rounded up
    L.append("")
    L.append("  %-11s  %8s  %8s   %s" % ("safe point", "expected", "at worst", hist_tick_labels(per)))
    L.append("  %-11s  %8s  %8s   %s" % ("passes", "", "", hist_ticks()))
    L.append("  " + "-" * 68)
    fmt = "%m-%d %H:%M" if gap_h > 36 else "%H:%M"
    for when, c, p in rows:
        # Round each part up: a slice holding one confirmed candidate must still show
        # a block, and a confirmed block must never be lost behind the uncertain ones.
        nc = -(-c // per) if c else 0
        nd = -(-(p - c) // per) if p > c else 0
        if nc + nd > HIST_WIDTH:
            nd = max(0, HIST_WIDTH - nc)
        L.append(("  %-11s  %8d  %8d   %s"
                  % (when.astimezone(CST).strftime(fmt), c, p, fill * nc + rest * nd)).rstrip())
    L.append("  " + "-" * 68)
    L.append("  %-11s  %8d  %8d" % ("total", len(cands), len(poss)))

    # The first steps, then the last if the table is long.
    L.append("")
    L.append("THE STEPS%s" % ("" if steps and steps[-1]["is_end"] else "  (table capped at %d rows; run re-plans every step)" % MAX_TABLE_ROWS))
    L.append("   #  safe point moves to   this step  regions  worst/cap  what capped")
    L.append("                              spans     freed             this step")
    # The first --print-steps rows and the last one; the middle of a long plan is never
    # executed anyway, every step re-plans.
    n = a.print_steps
    head, tail = (steps, []) if len(steps) <= n else (steps[:n], steps[-1:])
    prev = cur_sp
    for s in head:
        L.append("  " + step_line(s, prev, a.max_possible_regions)); prev = s["target_tso"]
    if tail:
        L.append("  ... %d more ..." % (len(steps) - len(head) - len(tail)))
        prev = steps[-2]["target_tso"]
        for s in tail:
            L.append("  " + step_line(s, prev, a.max_possible_regions)); prev = s["target_tso"]

    by_limit = defaultdict(int)
    for s in steps:
        by_limit[s["limited_by"]] += 1
    mins = len(steps) * a.gc_run_interval_min
    L.append("")
    L.append("WHAT IT COSTS")
    L.append("  %d steps, at least %d min each (one tidb_gc_run_interval) = %s%s"
             % (len(steps), a.gc_run_interval_min, humanize_hours(mins / 60),
                "" if steps and steps[-1]["is_end"] else ", and that is a floor"))
    for i, (k, v) in enumerate(sorted(by_limit.items(), key=lambda kv: -kv[1])):
        L.append("  %s %s capped %d step%s" % ("pace:" if i == 0 else "     ",
                                               LIMIT_LABEL.get(k, k), v, "" if v == 1 else "s"))
    L.append("=" * W)
    return "\n".join(L)


def hist_glyphs():
    """Block glyphs read far better than # and ., but a pod with LC_ALL=C gives an
    ASCII stdout and printing them would raise UnicodeEncodeError, so ask first."""
    enc = getattr(sys.stdout, "encoding", None) or "ascii"
    try:
        "\u2588\u2591".encode(enc)
    except (UnicodeEncodeError, LookupError):
        return "#", "."
    return "\u2588", "\u2591"


def hist_ticks():
    return "".join("'" if x % HIST_TICK == 0 else " " for x in range(HIST_WIDTH)).rstrip()


def hist_tick_labels(per):
    out = [" "] * (HIST_WIDTH + 6)
    for x in range(0, HIST_WIDTH, HIST_TICK):
        for i, ch in enumerate(str(x * per)):
            out[x + i] = ch
    return "".join(out).rstrip()


def humanize_bytes(n):
    return "%d MiB" % (n / MIB) if n >= MIB else "%d B" % n


def humanize_hours(h):
    if h >= 48:
        return "%.1f days" % (h / 24)
    if h >= 1:
        return "%.1f h" % h
    return "%d min" % round(h * 60)


LIMIT_LABEL = {"regions": "regions/step", "max-possible": "max-possible/step",
               "hours": "hours/step", "end": "end target"}


def step_line(s, prev, cap):
    span = (tso_to_dt(s["target_tso"]) - tso_to_dt(prev)).total_seconds() / 3600
    return "%3d  %s  %9s  %7d  %9s  %s" % (
        s["step"], s["target_time_cst"], humanize_hours(span), s["released"],
        "%d/%s" % (s["possible"], cap if cap else "-"),
        LIMIT_LABEL.get(s["limited_by"], s["limited_by"]))


# ---------------------------------------------------------------- main

def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--stats-dir", required=True)
    p.add_argument("--out-dir", default=None, help="default <stats-dir>/plan")
    p.add_argument("--regions-per-step", type=int, default=10, help="predicted regions released per step (default 10)")
    p.add_argument("--max-possible-regions", type=int, default=30,
                   help="cap on shards that could fire in one step if the old-data estimate is wrong (default 30, 0 = off)")
    p.add_argument("--max-step-hours", type=float, default=0,
                   help="cap on how far one step moves the safe point (default 0 = off)")
    p.add_argument("--print-steps", type=int, default=20, help="rows of the steps table to print; the last row is always shown")
    p.add_argument("--old-data-possible-fraction", type=float, default=0.5,
                   help="fraction of the old-data thresholds that still counts as possible (default 0.5)")
    p.add_argument("--current-safe-point", default=None,
                   help="TSO or RFC3339; default = min of the keyspace safe point reported by the stores")
    p.add_argument("--keyspace-name", default=None, help="logical cluster id, for the manifest only")
    p.add_argument("--now", default=None, help="RFC3339 with timezone; default = wall clock")
    p.add_argument("--end-lag-min", type=int, default=10, help="end target = now - this many minutes (default 10)")
    p.add_argument("--tombs-count", type=int, default=10000)
    p.add_argument("--tombs-ratio", type=float, default=0.3)
    p.add_argument("--old-data-size", type=parse_size, default="64MiB")
    p.add_argument("--old-data-ratio", type=float, default=0.3)
    p.add_argument("--previous-stats", default=None, help="earlier stats dir; reports how many shards drifted since")
    p.add_argument("--gc-run-interval-min", type=int, default=10, help="tidb_gc_run_interval, sizes the tail window (default 10)")
    a = p.parse_args()
    a.out_dir = a.out_dir or os.path.join(a.stats_dir, "plan")

    manifest = os.path.join(a.stats_dir, "manifest.txt")
    expected_stores = None
    if os.path.exists(manifest):
        text = open(manifest).read()
        m = re.search(r"collect end stores=(\d+) failed=(\d+)", text)
        if m and int(m.group(2)) > 0:
            sys.exit("manifest reports %s failed stores; refusing to plan on partial data" % m.group(2))
        if m:
            expected_stores = int(m.group(1))
        if a.keyspace_name is None:
            m = re.search(r"keyspace_name=(\S+)", text)
            if m and m.group(1) != "?":
                a.keyspace_name = m.group(1)

    records, store_meta, issues = load_store_files(a.stats_dir)
    # A missing store file hides every shard that store leads, so the step would be cut
    # from a smaller backlog than the real one and could fire far more majors than the
    # plan predicts. The manifest is the record of how many stores the round covered.
    if expected_stores is not None and len(store_meta) != expected_stores:
        sys.exit("manifest says %d stores but %d store-*.json are present; refusing to plan on partial data"
                 % (expected_stores, len(store_meta)))
    duplicates = [0]
    shards = dedup(records, duplicates)
    for sh in shards.values():
        evaluate(sh, a)

    now = dt.datetime.fromisoformat(a.now.replace("Z", "+00:00")).astimezone(UTC) if a.now else dt.datetime.now(UTC)
    if not a.current_safe_point:
        sys.exit("--current-safe-point is required; it comes from pd-gc-barrier show")
    cur_sp = parse_ts_arg(a.current_safe_point)
    end_tso = dt_to_tso(now - dt.timedelta(minutes=a.end_lag_min))
    if end_tso <= cur_sp:
        sys.exit("end target %d is not after the current safe point %d" % (end_tso, cur_sp))

    in_plan = sorted((s for s in shards.values() if s["candidate"] and cur_sp < s["lv2plus_max_ts"] <= end_tso),
                     key=lambda s: (s["lv2plus_max_ts"], s["id"]))
    possibles = sorted((s for s in shards.values() if s["possible"] and cur_sp < s["lv2plus_max_ts"] <= end_tso),
                       key=lambda s: (s["lv2plus_max_ts"], s["id"]))
    steps = cut_steps(in_plan, possibles, cur_sp, end_tso, a, issues)
    summary = write_outputs(a, shards, steps, store_meta, issues, cur_sp, end_tso, now, duplicates[0])
    overview = summary.pop("_overview", "")
    print(overview)
    print("wrote %s" % a.out_dir, file=sys.stderr)
    for kind, where, detail in issues:
        if kind == "step_overshoot":
            print("WARN step_overshoot at %s: %s" % (where, detail), file=sys.stderr)
    for kind, where, detail in issues:
        if kind == "no_progress":
            sys.exit("no progress possible past %s: %s" % (where, detail))
    if summary["tie_overflow"]:
        for kind, where, detail in issues:
            if kind == "tie_overflow":
                print("HARD BOUNDARY at %s: %s. Plan A cannot cut this step." % (where, detail), file=sys.stderr)
        sys.exit(3)


if __name__ == "__main__":
    main()
