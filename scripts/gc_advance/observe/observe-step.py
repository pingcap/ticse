#!/usr/bin/env python3
"""Laptop-side observation of one GC safe point advance step on prod-cassandra-chat-on-TiKV.

Covers the two things the pod-side `gc-advance.sh` cannot see: how many major
compactions a step actually triggered (TiKV logs), and whether the customer felt
it (TiDB latency + slow queries from Clinic).

Subcommands:
  report   one window -> printed report, a row appended to the timeline, exit 0/1/2
  steps    list the steps found in a pod-side journal.log copy

Exit codes: 0 OK, 1 REDUCE (halve the step size), 2 STOP.

All Clinic calls are strictly serial with a 2 second pause. Clinic is shared
production infrastructure; do not parallelise this script.
"""
import argparse
import datetime as dt
import os
import json
import re
import subprocess
import sys
import time
from collections import defaultdict

UTC = dt.timezone.utc
CST = dt.timezone(dt.timedelta(hours=8))
MIB = 1024 * 1024

# Adding --pool switches a metrics query to the resource pool behind this cluster,
# so the pool id (2053779186438373376) never has to be passed.
CLUSTER_ID = "10658480506726873193"
TIKV_REGEX = "db-9df550f1-tikv-[a-z0-9]+"  # TiKV pods only; workers are *-tikv-worker-*

# Log substrings, all observed verbatim. See SKILL.md for which were seen on prod
# today and which come from the staging testbed run of the same TiKV build.
LOG_TRIGGER = "trigger major compaction for"
LOG_START = "start major compact"
LOG_DONE = "got response from remote compactor"
LOG_APPLY = "shard meta apply change set"
LOG_LOCAL_FALLBACK = "start compaction for "
LOG_WORKER_BUSY = "remote compactor is busy"

# Proxy breaks the clinic CLI, same as tcctl.
ENV = {k: v for k, v in os.environ.items()
       if k.lower() not in ("http_proxy", "https_proxy", "all_proxy")}

LINKS = [
    ('DFS throughput (TiKV S3 get)',
     'https://clinic.pingcap.com/grafana/d/e53523ea9ee7fcf4nextgenv9_0_x/sharedscope-tikv-details-cluster-clinic?orgId=1&var-tidb_cluster=2053779186438373376&var-instance=All&var-store=All&var-additional_groupby=instance&from=now-1h&to=now&var-tidb_version=v9.0.x&var-org=1372813089197079813&var-org_type=cloud&editPanel=255'),
    ('EBS write latency (TiKV nodes)',
     'https://clinic.pingcap.com/grafana/explore?orgId=1&var-tidb_cluster=2053779186438373376&var-namespace=tidb2053779186438373376&var-k8s_cluster=All&left=%7B%22datasource%22%3A%22P972A85F2928B2C36%22%2C%22queries%22%3A%5B%7B%22refId%22%3A%22A%22%2C%22editorMode%22%3A%22code%22%2C%22expr%22%3A%22%28rate%28node_disk_write_time_seconds_total%7Bdevice%21~%5C%22dm.%2A%5C%22%7D%5B2m%5D%29%20%2F%20rate%28node_disk_writes_completed_total%7Bdevice%21~%5C%22dm.%2A%5C%22%7D%5B2m%5D%29%29%20and%20on%28instance%29%20count%20by%20%28instance%29%20%28label_replace%28kube_pod_info%7Bnamespace%3D%5C%22tidb2053779186438373376%5C%22%2Cpod%3D~%5C%22db-9df550f1-tikv-.%2A%5C%22%7D%2C%5C%22instance%5C%22%2C%5C%22%241%5C%22%2C%5C%22node%5C%22%2C%5C%22%28.%2A%29%5C%22%29%29%22%7D%5D%2C%22range%22%3A%7B%22from%22%3A%22now-1h%22%2C%22to%22%3A%22now%22%7D%7D'),
    ('Nodes Info / Write Disk Wait Latency',
     'https://clinic.pingcap.com/grafana/d/clinic-dataplane-node/dedicated-dataplane-node-info?orgId=1&var-k8s_cluster=All&var-tidb_cluster=2053779186438373376&var-namespace=tidb2053779186438373376&var-pod=All&from=now-1h&to=now&editPanel=94'),
    ('TiDB Query Duration P99/P999',
     'https://clinic.pingcap.com/grafana/d/35c74b1577d3d8ednextgenv9_0_x/userscope-tidb-cluster-clinic?orgId=1&var-tidb_cluster=10658480506726873193&var-instance=All&from=now-1h&to=now&var-tidb_version=v9.0.x&var-org=1372813089197079813&var-org_type=cloud&editPanel=80'),
    ('TiDB P9999 by sql_type',
     'https://clinic.pingcap.com/grafana/explore?orgId=1&var-cluster_id=10658480506726873193&var-tidb_cluster=10658480506726873193&var-org=1372813089197079813&var-org_type=cloud&left=%7B%22datasource%22%3A%22Prometheus%22%2C%22queries%22%3A%5B%7B%22refId%22%3A%22A%22%2C%22editorMode%22%3A%22code%22%2C%22expr%22%3A%22histogram_quantile%280.9999%2C%20sum%28rate%28tidb_server_handle_query_duration_seconds_bucket%7Btidb_cluster_id%3D%5C%2210658480506726873193%5C%22%7D%5B2m%5D%29%29%20by%20%28le%2Csql_type%29%29%22%7D%5D%2C%22range%22%3A%7B%22from%22%3A%22now-1h%22%2C%22to%22%3A%22now%22%7D%7D'),
    ('Loki: start major compact',
     'https://clinic.pingcap.com/grafana/explore?orgId=1&var-cluster_id=10658480506726873193&left=%7B%22datasource%22%3A%22o11y-loki-data%22%2C%22queries%22%3A%5B%7B%22refId%22%3A%22A%22%2C%22editorMode%22%3A%22code%22%2C%22expr%22%3A%22%7Bcluster_env%3D%5C%22prod%5C%22%2C%20namespace%3D%5C%22tidb2053779186438373376%5C%22%2C%20component%3D%5C%22tikv%5C%22%7D%20%7C%3D%20%5C%22start%20major%20compact%5C%22%22%2C%22queryType%22%3A%22range%22%7D%5D%2C%22range%22%3A%7B%22from%22%3A%22now-1h%22%2C%22to%22%3A%22now%22%7D%7D'),
    ('Loki: start compaction for (local fallback)',
     'https://clinic.pingcap.com/grafana/explore?orgId=1&var-cluster_id=10658480506726873193&left=%7B%22datasource%22%3A%22o11y-loki-data%22%2C%22queries%22%3A%5B%7B%22refId%22%3A%22A%22%2C%22editorMode%22%3A%22code%22%2C%22expr%22%3A%22%7Bcluster_env%3D%5C%22prod%5C%22%2C%20namespace%3D%5C%22tidb2053779186438373376%5C%22%2C%20component%3D%5C%22tikv%5C%22%7D%20%7C%3D%20%5C%22start%20compaction%20for%20%5C%22%22%2C%22queryType%22%3A%22range%22%7D%5D%2C%22range%22%3A%7B%22from%22%3A%22now-1h%22%2C%22to%22%3A%22now%22%7D%7D'),
]


def tso_to_dt(tso):
    return dt.datetime.fromtimestamp((tso >> 18) / 1000.0, tz=UTC)


def cst(epoch_s):
    return dt.datetime.fromtimestamp(epoch_s, tz=CST).strftime("%Y-%m-%d %H:%M:%S")


def link_for_window(url, start_s, end_s):
    """Grafana takes epoch milliseconds; both plain and URL-encoded forms appear."""
    f, t = str(start_s * 1000), str(end_s * 1000)
    for old, new in (("%22now-1h%22", '"%s"' % f), ("%22now%22", '"%s"' % t),
                     ("from=now-1h", "from=" + f), ("to=now", "to=" + t)):
        url = url.replace(old, new)
    return url.replace('"', "%22")


# ---------------------------------------------------------------- clinic client

class Clinic:
    """Every call is serial with a 2 s pause. Clinic is shared production."""

    def __init__(self, cluster_id, verbose):
        self.cluster_id = cluster_id
        self.verbose = verbose
        self.calls = 0
        self.failures = []

    def _run(self, cmd, timeout):
        if self.calls:
            time.sleep(2)
        self.calls += 1
        if self.verbose:
            print("  clinic call %d: %s" % (self.calls, " ".join(cmd[1:5])), file=sys.stderr)
        try:
            p = subprocess.run(cmd, capture_output=True, text=True, env=ENV, timeout=timeout)
        except subprocess.TimeoutExpired:
            self.failures.append("timeout: %s" % " ".join(cmd[1:5]))
            return ""
        if p.returncode != 0:
            self.failures.append("%s -> %s" % (" ".join(cmd[1:5]), p.stderr.strip()[:160] or p.stdout.strip()[:160]))
            return ""
        return p.stdout

    def metrics(self, query, start_s, end_s, scope):
        """scope: pool (TiKV, resource pool) | tidb (logical cluster) | infra (--data-server)."""
        cmd = ["clinic", "metrics", "range", "--cluster-id", self.cluster_id, "--query", query,
               "--start", str(start_s), "--end", str(end_s), "--step", "15s", "-o", "json"]
        if scope == "pool":
            cmd.append("--pool")
        elif scope == "infra":
            cmd.append("--data-server")
        out = self._run(cmd, 180)
        try:
            result = json.loads(out)["data"]["result"]
        except Exception:
            return {}
        return {tuple(sorted(x["metric"].items())): [(int(float(t)), float(v)) for t, v in x["values"]]
                for x in result}

    def loki(self, logql, start_s, end_s, limit=1000):
        cmd = ["clinic", "loki", "query", "--cluster-id", self.cluster_id, "--start", str(start_s),
               "--end", str(end_s), "--limit", str(limit), "--direction", "forward", "-o", "json", logql]
        out = self._run(cmd, 300)
        lines = []
        try:
            streams = json.loads(out)["data"]["result"]
        except Exception:
            return lines
        for st in streams:
            inst = st.get("stream", {}).get("instance", "?")
            for ts, line in st["values"]:
                lines.append((int(ts) // 1_000_000_000, inst, line))
        lines.sort()
        return lines

    def loki_full(self, logql, start_s, end_s, depth=0):
        """Loki caps a query at 1000 lines. A capped window is halved and rescanned.
        Measured on this cluster: --end is exclusive, so the halves do not overlap."""
        lines = self.loki(logql, start_s, end_s)
        if len(lines) < 1000:
            return lines, False
        if depth >= 4 or end_s - start_s <= 2:
            return lines, True
        mid = (start_s + end_s) // 2
        left, cl = self.loki_full(logql, start_s, mid, depth + 1)
        right, cr = self.loki_full(logql, mid, end_s, depth + 1)
        return left + right, cl or cr

    def slow_query_count(self, start_s, end_s, threshold_s):
        """slow_query_logs is partitioned by a YYYYMMDD string `date`; `time` is epoch seconds."""
        days, day = set(), dt.datetime.fromtimestamp(start_s, tz=UTC).replace(
            hour=0, minute=0, second=0, microsecond=0)
        last = dt.datetime.fromtimestamp(end_s, tz=UTC)
        while day <= last:
            days.add(day.strftime("%Y%m%d"))
            day += dt.timedelta(days=1)
        sql = ("SELECT count(*) AS total, count_if(query_time > %s) AS slow "
               "FROM clinic_data_proxy.slow_query_logs "
               "WHERE date IN (%s) AND time >= %d AND time < %d"
               % (threshold_s, ",".join("'%s'" % x for x in sorted(days)), start_s, end_s))
        out = self._run(["clinic", "data", "query", "--cluster-id", self.cluster_id, "--sql", sql], 240)
        try:
            row = json.loads(out)["rows"][0]
            return int(row[0]), int(row[1])
        except Exception:
            return None, None


# ---------------------------------------------------------------- collection

def peak_per_instance(series):
    """{instance: peak value} from a `sum by (instance)` matrix."""
    out = {}
    for labels, points in series.items():
        inst = dict(labels).get("instance", "?")
        out[inst] = max((v for _, v in points if v == v), default=0.0)
    return out


def series_peak(series):
    return max((v for points in series.values() for _, v in points if v == v), default=0.0)


def collect_tidb_latency(c, start_s, end_s):
    out = {}
    for q, name in (("0.99", "p99"), ("0.999", "p999"), ("0.9999", "p9999")):
        s = c.metrics("histogram_quantile(%s, sum by (le) (rate("
                      "tidb_server_handle_query_duration_seconds_bucket[2m])))" % q, start_s, end_s, "tidb")
        out[name] = series_peak(s) if s else None
    return out


def collect_majors(c, start_s, end_s):
    """Trigger lines are the authoritative major count; everything else keys off their shard tags."""
    r = {}
    trig, capped = c.loki_full('{component="tikv"} |= "%s"' % LOG_TRIGGER, start_s, end_s)
    r["trigger_lines"] = len(trig)
    r["trigger_capped"] = capped

    by_gate = defaultdict(int)
    by_store = defaultdict(int)
    tags = []
    for _, inst, line in trig:
        by_gate["tombstones" if "for tombstones" in line else "old-version"] += 1
        by_store[inst] += 1
        m = re.search(r'"(\d+:\d+:\d+) trigger major', line)
        if m:
            tags.append(m.group(1))
    r["by_gate"] = dict(by_gate)
    r["by_leader_store"] = dict(sorted(by_store.items(), key=lambda kv: -kv[1]))
    r["shard_tags"] = tags

    start_lines, _ = c.loki_full('{component="tikv"} |= "%s"' % LOG_START, start_s, end_s)
    inputs = [int(m.group(1)) for _, _, line in start_lines
              for m in [re.search(r"input_size:\s*(\d+)", line)] if m]
    r["start_lines"] = len(start_lines)
    r["input_mib"] = sorted(round(x / MIB, 1) for x in inputs)

    # "got response from remote compactor" is logged for every compaction, so the
    # window is filtered server-side by the shard tags of this step's majors.
    takes = []
    for chunk in [tags[i:i + 50] for i in range(0, len(tags), 50)]:
        logql = '{component="tikv"} |~ "(%s) got response"' % "|".join(chunk)
        done, _ = c.loki_full(logql, start_s, end_s)
        for _, _, line in done:
            m = re.search(r"takes=([0-9.]+)(ms|s)\b", line)
            if m:
                takes.append(float(m.group(1)) / (1000.0 if m.group(2) == "ms" else 1.0))
    r["worker_secs"] = sorted(round(x, 2) for x in takes)

    applies, apply_capped = c.loki_full(
        '{component="tikv"} |= "%s" |= "major_compaction {"' % LOG_APPLY, start_s, end_s)
    per_sec = defaultdict(int)
    for ts, inst, _ in applies:
        per_sec[(inst, ts)] += 1
    r["change_set_applies"] = len(applies)
    r["apply_capped"] = apply_capped
    r["max_applies_per_store_per_sec"] = max(per_sec.values(), default=0)
    return r


def collect(c, a, start_s, end_s):
    R = {"window": (start_s, end_s)}

    dfs = c.metrics('sum by (instance) (rate(kv_engine_dfs_throughput_bytes'
                    '{type="get", instance=~"%s"}[1m]))' % a.tikv_regex, start_s, end_s, "pool")
    R["dfs_get"] = {k: v / MIB for k, v in peak_per_instance(dfs).items()}

    lw = c.metrics('sum by (instance) (rate(kv_engine_level_write_bytes'
                   '{instance=~"%s"}[1m]))' % a.tikv_regex, start_s, end_s, "pool")
    R["level_write"] = {k: v / MIB for k, v in peak_per_instance(lw).items()}

    disk = c.metrics('rate(node_disk_write_time_seconds_total{device!~"dm.*"}[2m]) / '
                     'rate(node_disk_writes_completed_total{device!~"dm.*"}[2m])', start_s, end_s, "infra")
    R["disk_write_latency_ms"] = series_peak(disk) * 1000 if disk else None

    R["latency"] = collect_tidb_latency(c, start_s, end_s)
    R["slow_total"], R["slow_count"] = c.slow_query_count(start_s, end_s, a.slow_threshold_s)

    sp = c.metrics('min by (keyspace_name) (tikv_raftstore_keyspace_gc_safe_points'
                   '{keyspace_name="%s"})' % a.keyspace_name, start_s, end_s, "tidb")
    R["safe_point"] = int(next(iter(sp.values()))[-1][1]) if sp else None

    R["major"] = collect_majors(c, start_s, end_s)
    R["local_fallback"], _ = c.loki_full('{component="tikv"} |= "%s"' % LOG_LOCAL_FALLBACK, start_s, end_s)
    R["worker_busy"], _ = c.loki_full('{component="tikv"} |= "%s"' % LOG_WORKER_BUSY, start_s, end_s)

    # An absent log line is the expected answer for the zero-baseline needles. One
    # control query separates "nothing fired" from "the log path is not answering".
    zeros = (R["major"]["trigger_lines"] == 0 and not R["local_fallback"] and not R["worker_busy"])
    R["loki_alive"] = bool(c.loki('{component="tikv"}', start_s, end_s, limit=1)) if zeros else True
    return R


def collect_baseline(c, a, start_s, end_s):
    """Same clock window on each of the prior N days. The workload is diurnal, so an
    adjacent quiet hour is not a baseline."""
    days = []
    for d in range(1, a.baseline_days + 1):
        bs, be = start_s - d * 86400, end_s - d * 86400
        lat = collect_tidb_latency(c, bs, be)
        _, slow = c.slow_query_count(bs, be, a.slow_threshold_s)
        dfs = c.metrics('sum by (instance) (rate(kv_engine_dfs_throughput_bytes'
                        '{type="get", instance=~"%s"}[1m]))' % a.tikv_regex, bs, be, "pool")
        days.append({"day": d, "window": (bs, be), "latency": lat, "slow_count": slow,
                     "dfs_get_max": max(peak_per_instance(dfs).values(), default=0.0) / MIB})
    if not days:
        return None
    def mean(vals):
        vals = [v for v in vals if v is not None]
        return sum(vals) / len(vals) if vals else None
    return {"days": days,
            "latency": {k: mean([d["latency"][k] for d in days]) for k in ("p99", "p999", "p9999")},
            "slow_count": mean([d["slow_count"] for d in days]),
            "dfs_get_max": mean([d["dfs_get_max"] for d in days])}


# ---------------------------------------------------------------- verdict

def verdict(R, B, a):
    level, reasons = 0, []
    M = R["major"]

    # Local fallback is expected on this cluster: cop-worker was scaled out for the
    # advance, so a compaction landing on TiKV is worth reporting, not worth stopping for.
    if R["local_fallback"]:
        reasons.append("%d `%s` lines: compaction ran on TiKV itself. Expected here, watch it"
                       % (len(R["local_fallback"]), LOG_LOCAL_FALLBACK.strip()))
    p999 = R["latency"].get("p999")
    if p999 is not None and p999 > a.p999_stop_s:
        level = 2
        reasons.append("TiDB P999 %.3fs over the %.1fs stop line" % (p999, a.p999_stop_s))
    if a.predicted and M["trigger_lines"] > 2 * a.predicted:
        level = 2
        reasons.append("%d majors against %d predicted: the gate recompute is wrong, do not just shrink the step"
                       % (M["trigger_lines"], a.predicted))

    if R["worker_busy"]:
        level = max(level, 1)
        reasons.append("%d `%s` lines: the worker rejected compactions, baseline is 0"
                       % (len(R["worker_busy"]), LOG_WORKER_BUSY))
    over = {k: v for k, v in R["dfs_get"].items() if v > a.budget_mib_s}
    if over:
        base = "" if not B or B["dfs_get_max"] is None else ", baseline peak %.0f" % B["dfs_get_max"]
        level = max(level, 1)
        reasons.append("S3 download over the %d MiB/s budget on %d store(s), peak %.0f MiB/s on %s%s"
                       % (a.budget_mib_s, len(over), max(over.values()), max(over, key=over.get), base))
    if M["max_applies_per_store_per_sec"] >= 3:
        level = max(level, 1)
        reasons.append("%d major change sets landed on one store within one second"
                       % M["max_applies_per_store_per_sec"])
    if (B and B["slow_count"] is not None and R["slow_count"] is not None
            and R["slow_count"] > 2 * B["slow_count"] + 2):
        level = max(level, 1)
        reasons.append("slow queries %d against a %.0f baseline" % (R["slow_count"], B["slow_count"]))
    if not R["loki_alive"]:
        level = max(level, 1)
        reasons.append("no TiKV log line at all in this window: every zero below is unknown, not confirmed")
    return ["OK", "REDUCE", "STOP"][level], reasons


# ---------------------------------------------------------------- output

def fmt_latency(lat):
    return " / ".join("n/a" if lat.get(k) is None else "%.3f" % lat[k] for k in ("p99", "p999", "p9999"))


def render(R, B, v, reasons, a, c):
    s, e = R["window"]
    M = R["major"]
    L = []
    L.append("GC advance step observation")
    L.append("  window   %s .. %s CST (%d min)" % (cst(s), cst(e)[11:], (e - s) // 60))
    if a.step is not None:
        L.append("  step     %s%s" % (a.step, "" if not a.predicted else ", plan predicted %d regions" % a.predicted))
    if R["safe_point"]:
        L.append("  safe pt  %s CST (tso %d)" % (tso_to_dt(R["safe_point"]).astimezone(CST)
                                                 .strftime("%Y-%m-%d %H:%M:%S"), R["safe_point"]))
    L.append("")
    L.append("VERDICT %s" % v)
    for r in reasons:
        L.append("  - %s" % r)
    if not reasons:
        L.append("  - nothing over a line; carry on with the same step size")
    L.append("")

    L.append("Majors")
    ratio = "" if not a.predicted else "  (predicted %d, actual/predicted %.2f)" % (
        a.predicted, M["trigger_lines"] / a.predicted)
    L.append("  triggered      %d%s%s" % (M["trigger_lines"], ratio,
                                          "  [CAPPED, count is a lower bound]" if M["trigger_capped"] else ""))
    L.append("  by gate        %s" % (", ".join("%s=%d" % kv for kv in M["by_gate"].items()) or "-"))
    L.append("  by leader      %s" % (", ".join("%s=%d" % kv for kv in list(M["by_leader_store"].items())[:6]) or "-"))
    if M["input_mib"]:
        im = M["input_mib"]
        L.append("  input size     %d requests, %.1f-%.1f MiB, total %.1f MiB"
                 % (len(im), im[0], im[-1], sum(im)))
    else:
        L.append("  input size     no `%s` line" % LOG_START)
    if M["worker_secs"]:
        w = M["worker_secs"]
        L.append("  worker took    %.2f-%.2fs, median %.2fs" % (w[0], w[-1], w[len(w) // 2]))
    else:
        L.append("  worker took    no matching `%s` line" % LOG_DONE)
    L.append("  change sets    %d applied%s, peak %d per store per second"
             % (M["change_set_applies"], " [CAPPED]" if M["apply_capped"] else "",
                M["max_applies_per_store_per_sec"]))
    L.append("")

    L.append("Customer impact")
    base_lat = "n/a" if not B else fmt_latency(B["latency"])
    L.append("  TiDB p99/p999/p9999   %s s   (baseline %s s)" % (fmt_latency(R["latency"]), base_lat))
    slow = "n/a" if R["slow_count"] is None else str(R["slow_count"])
    base_slow = "n/a" if not B or B["slow_count"] is None else "%.0f" % B["slow_count"]
    L.append("  slow queries > %.1fs   %s   (baseline %s, of %s logged statements)"
             % (a.slow_threshold_s, slow, base_slow,
                "n/a" if R["slow_total"] is None else R["slow_total"]))
    if B:
        for d in B["days"]:
            L.append("    day -%d %s   p999 %s   slow %s" % (
                d["day"], cst(d["window"][0])[:16],
                "n/a" if d["latency"]["p999"] is None else "%.3f" % d["latency"]["p999"],
                "n/a" if d["slow_count"] is None else d["slow_count"]))
    L.append("")

    L.append("Red lines")
    known = "confirmed by a live control query" if R["loki_alive"] else "UNKNOWN, no TiKV log answered"
    L.append("  local fallback        %d lines (baseline 0, %s)" % (len(R["local_fallback"]), known))
    L.append("  remote compactor busy %d lines (baseline 0, %s)" % (len(R["worker_busy"]), known))
    top = sorted(R["dfs_get"].items(), key=lambda kv: -kv[1])[:5]
    L.append("  S3 get peak MiB/s     %s (budget %d)"
             % (", ".join("%s=%.0f" % (k.rsplit("-", 1)[-1], v) for k, v in top) or "no series", a.budget_mib_s))
    lwt = sorted(R["level_write"].items(), key=lambda kv: -kv[1])[:3]
    L.append("  local write MiB/s     %s" % (", ".join("%s=%.0f" % (k.rsplit("-", 1)[-1], v) for k, v in lwt) or "no series"))
    dl = R["disk_write_latency_ms"]
    L.append("  disk write latency    %s"
             % ("%.2f ms peak" % dl if dl else "no series from --data-server (known on this cluster; use the Grafana link)"))
    L.append("")

    L.append("Panels for this window")
    for name, url in LINKS:
        L.append("  %-38s %s" % (name, link_for_window(url, s, e)))
    if c.failures:
        L.append("")
        L.append("Clinic calls that failed (%d of %d)" % (len(c.failures), c.calls))
        for f in c.failures:
            L.append("  - %s" % f)
    return "\n".join(L)


TIMELINE_HEADER = (
    "# GC advance observation timeline\n\n"
    "| step | window CST | verdict | majors (gate) | predicted | worker s | S3 get peak | "
    "p99/p999/p9999 | slow > thr | baseline slow | local fb | busy | safe point CST |\n"
    "|---|---|---|---|---|---|---|---|---|---|---|---|---|\n")


def append_timeline(path, R, B, v, reasons, a):
    s, e = R["window"]
    M = R["major"]
    w = M["worker_secs"]
    row = "| %s | %s-%s | %s | %d (%s) | %s | %s | %.0f | %s | %s | %s | %d | %d | %s |" % (
        a.step if a.step is not None else "-", cst(s)[5:], cst(e)[11:16], v,
        M["trigger_lines"], ",".join("%s:%d" % kv for kv in M["by_gate"].items()) or "-",
        a.predicted if a.predicted else "-",
        "%.2f-%.2f" % (w[0], w[-1]) if w else "-",
        max(R["dfs_get"].values(), default=0.0),
        fmt_latency(R["latency"]),
        "n/a" if R["slow_count"] is None else R["slow_count"],
        "n/a" if not B or B["slow_count"] is None else "%.0f" % B["slow_count"],
        len(R["local_fallback"]), len(R["worker_busy"]),
        tso_to_dt(R["safe_point"]).astimezone(CST).strftime("%m-%d %H:%M") if R["safe_point"] else "n/a")
    if os.path.dirname(path):
        os.makedirs(os.path.dirname(path), exist_ok=True)
    new = not os.path.exists(path)
    with open(path, "a") as f:
        if new:
            f.write(TIMELINE_HEADER)
        f.write(row + "\n")
        for r in reasons:
            f.write("  - %s\n" % r)


# ---------------------------------------------------------------- journal

JOURNAL_SET = re.compile(r"^\[(\S+)\] step=(\d+) SET \S+ -> (\d+) .*?releases (\d+) regions, up to (\d+)")
JOURNAL_LANDED = re.compile(r"^\[(\S+)\] step=(\d+) LANDED gc_safe_point=(\d+) after (\d+)s")


def parse_journal(path):
    """`gc-advance.sh` journal: one SET and one LANDED line per step."""
    steps = {}
    for line in open(path):
        m = JOURNAL_SET.match(line)
        if m:
            t = dt.datetime.strptime(m.group(1), "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC)
            steps.setdefault(int(m.group(2)), {}).update(
                set_s=int(t.timestamp()), target=int(m.group(3)),
                released=int(m.group(4)), possible=int(m.group(5)))
            continue
        m = JOURNAL_LANDED.match(line)
        if m:
            t = dt.datetime.strptime(m.group(1), "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC)
            steps.setdefault(int(m.group(2)), {}).update(
                landed_s=int(t.timestamp()), landed_tso=int(m.group(3)), land_secs=int(m.group(4)))
    return steps


def window_from_journal(steps, step, window_min):
    """A step's majors fire after the safe point lands, so the window runs from the
    set to landing + window_min, cut short by the next step's set."""
    if step not in steps:
        sys.exit("step %s not in the journal; run `steps` to see what is there" % step)
    st = steps[step]
    if "set_s" not in st:
        sys.exit("step %s has no SET line in the journal" % step)
    start = st["set_s"]
    end = st.get("landed_s", start) + window_min * 60
    nxt = min((v["set_s"] for k, v in steps.items() if k > step and "set_s" in v), default=None)
    if nxt:
        end = min(end, nxt)
    return start, min(end, int(time.time())), st.get("released")


# ---------------------------------------------------------------- main

def parse_time(value):
    if re.fullmatch(r"\d+", value):
        return int(value)
    t = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    if t.tzinfo is None:
        sys.exit("%s has no timezone; write it as ...Z or with an offset" % value)
    return int(t.timestamp())


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)

    st = sub.add_parser("steps", help="list the steps found in a pod-side journal.log copy")
    st.add_argument("--journal", required=True)

    r = sub.add_parser("report", help="report on one window")
    r.add_argument("--journal", help="copy of $WORKDIR/journal.log from the pod; picks the window for --step")
    r.add_argument("--step", type=int, help="step number; with --journal it also sets the window and --predicted")
    r.add_argument("--window-min", type=int, default=10, help="window length, default 10")
    r.add_argument("--start", help="explicit window start, epoch seconds or RFC3339")
    r.add_argument("--end", help="explicit window end, epoch seconds or RFC3339, default now")
    r.add_argument("--predicted", type=int, help="regions the plan expected this step to release")
    r.add_argument("--baseline-days", type=int, default=3, help="prior days for the same-clock baseline, 0 to skip")
    r.add_argument("--cluster-id", default=CLUSTER_ID)
    r.add_argument("--keyspace-name", default=CLUSTER_ID)
    r.add_argument("--tikv-regex", default=TIKV_REGEX)
    r.add_argument("--budget-mib-s", type=int, default=100)
    r.add_argument("--slow-threshold-s", type=float, default=1.5)
    r.add_argument("--p999-stop-s", type=float, default=1.5)
    r.add_argument("--timeline", default="gc-advance-timeline.md")
    r.add_argument("--verbose", action="store_true")
    a = p.parse_args()

    if a.cmd == "steps":
        steps = parse_journal(a.journal)
        for k in sorted(steps):
            v = steps[k]
            print("step %-3d set %s  landed %s  releases %s (up to %s)  target %s CST" % (
                k, cst(v["set_s"]) if "set_s" in v else "-",
                cst(v["landed_s"]) if "landed_s" in v else "not landed",
                v.get("released", "-"), v.get("possible", "-"),
                tso_to_dt(v["target"]).astimezone(CST).strftime("%m-%d %H:%M") if "target" in v else "-"))
        return 0

    if a.journal and a.step is not None:
        start_s, end_s, released = window_from_journal(parse_journal(a.journal), a.step, a.window_min)
        if a.predicted is None:
            a.predicted = released
    else:
        end_s = parse_time(a.end) if a.end else int(time.time())
        start_s = parse_time(a.start) if a.start else end_s - a.window_min * 60
    if end_s <= start_s:
        sys.exit("empty window: %d .. %d" % (start_s, end_s))

    c = Clinic(a.cluster_id, a.verbose)
    R = collect(c, a, start_s, end_s)
    B = collect_baseline(c, a, start_s, end_s) if a.baseline_days > 0 else None
    v, reasons = verdict(R, B, a)
    print(render(R, B, v, reasons, a, c))
    append_timeline(a.timeline, R, B, v, reasons, a)
    return {"OK": 0, "REDUCE": 1, "STOP": 2}[v]


if __name__ == "__main__":
    sys.exit(main())
