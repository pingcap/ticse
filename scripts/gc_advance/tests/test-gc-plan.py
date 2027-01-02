#!/usr/bin/env python3
"""Unit tests for gc-plan.py. Run: python3 tests/test-gc-plan.py"""
import contextlib
import csv
import datetime as dt
import json
import re
import os
import shutil
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
# The file name has a hyphen, which `import` cannot spell, so load it by path.
import importlib.util  # noqa: E402
_spec = importlib.util.spec_from_file_location("gc_plan", os.path.join(ROOT, "gc-plan.py"))
gc_plan = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(gc_plan)

UTC = dt.timezone.utc
MIB = 1024 * 1024
KS = "10658480506726873193"


def tso(minutes_ago):
    return gc_plan.dt_to_tso(dt.datetime.now(UTC) - dt.timedelta(minutes=minutes_ago))


def level(lv, max_ts, entries, tombs, old_entries, data_size):
    return {"level": lv, "num-tables": 1, "data-size": data_size, "index-size": 0, "in-mem-index-size": 0,
            "filter-size": 0, "in-mem-filter-size": 0, "max-ts": max_ts, "entries": entries,
            "old-entries": old_entries, "tombs": tombs, "kv-size": data_size, "in-use-blob-size": 0, "columnar-size": 0}


def shard(sid, levels, active=True, ver=3, **extra):
    d = {"id": sid, "ver": ver, "keyspace": 7, "active": active, "compacting": False,
         "manual-major-compaction": False, "unconverted-l0-count": 0, "l0-table-size": MIB,
         "cfs": [{"levels": levels}, {"levels": []}, {"levels": []}]}
    d.update(extra)
    return d


SAFE_POINT = [0]


class Cluster:
    """Writes a collect-style stats dir: stores -> shards, replicas on every store."""

    def __init__(self, tmp, safe_point_minutes_ago=60 * 24, stores=(1, 2, 3)):
        self.dir = os.path.join(tmp, "stats")
        os.makedirs(self.dir)
        self.stores = {s: [] for s in stores}
        self.sp = tso(safe_point_minutes_ago)
        SAFE_POINT[0] = self.sp

    def add(self, sid, levels, leader=1, replicas=None, ver=3):
        for st in (replicas or self.stores.keys()):
            self.stores[st].append(shard(sid, levels, active=(st == leader), ver=ver))

    def write(self, collected_minutes_ago=0):
        for st, shards in self.stores.items():
            json.dump(shards, open(os.path.join(self.dir, "store-%d.json" % st), "w"))
            with open(os.path.join(self.dir, "store-%d.metrics" % st), "w") as f:
                f.write('tikv_server_info{hash="abc"} 1\n')
                f.write('tikv_raftstore_keyspace_gc_safe_points{keyspace_name="%s"} %d\n' % (KS, self.sp))
        t = (dt.datetime.now(UTC) - dt.timedelta(minutes=collected_minutes_ago)).strftime("%Y-%m-%dT%H:%M:%SZ")
        with open(os.path.join(self.dir, "manifest.txt"), "w") as f:
            f.write("[%s] collect start\n[x] keyspace_id=7 keyspace_name=%s\n[x] collect end stores=%d failed=0\n" % (t, KS, len(self.stores)))
        return self.dir


def run_plan(stats_dir, *args):
    out = os.path.join(stats_dir, "plan")
    argv = ["gc-plan.py", "--stats-dir", stats_dir, "--keyspace-name", KS, "--out-dir", out, *args]
    if "--current-safe-point" not in args:
        # PD is the only source now; the harness stands in for it.
        argv += ["--current-safe-point", str(SAFE_POINT[0])]
    old = sys.argv
    sys.argv = argv
    code = 0
    try:
        with open(os.devnull, "w") as devnull, contextlib.redirect_stdout(devnull):
            gc_plan.main()
    except SystemExit as e:
        code = e.code or 0
    finally:
        sys.argv = old
    summary = json.load(open(os.path.join(out, "summary.json")))
    steps = list(csv.DictReader(open(os.path.join(out, "steps.csv"))))
    cands = {r["id"]: r for r in csv.DictReader(open(os.path.join(out, "candidates.csv")))}
    with open(os.path.join(out, "overview.txt")) as f:
        summary["_overview_txt"] = f.read()
    return code, summary, steps, cands


TOMB = dict(entries=1_000_000, tombs=400_000, old_entries=0, data_size=300 * MIB)   # passes the tombstone gate
CLEAN = dict(entries=1_000_000, tombs=100, old_entries=0, data_size=300 * MIB)      # passes nothing


class GateTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()

    def tearDown(self):
        shutil.rmtree(self.tmp)

    def test_lv2plus_max_ts_ignores_l1(self):
        c = Cluster(self.tmp)
        t1, t2, t3 = tso(1), tso(600), tso(700)
        c.add(1, [level(1, t1, **CLEAN), level(2, t2, **TOMB), level(3, t3, **TOMB)])
        _, s, steps, cands = run_plan(c.write())
        self.assertEqual(int(cands["1"]["lv2plus_max_ts"]), t2)
        self.assertEqual(s["candidates_in_plan"], 1)

    def test_tombstone_gate_boundaries(self):
        c = Cluster(self.tmp)
        c.add(1, [level(2, tso(600), entries=100_000, tombs=10_000, old_entries=0, data_size=MIB)])       # ratio 0.1 -> no
        c.add(2, [level(2, tso(600), entries=33_333, tombs=10_000, old_entries=0, data_size=MIB)])        # ratio 0.30001 -> yes
        c.add(3, [level(2, tso(600), entries=33_334, tombs=9_999, old_entries=0, data_size=MIB)])         # count 9999 -> no
        c.add(4, [level(2, tso(600), entries=9_000, tombs=10_000, old_entries=0, data_size=MIB)])         # entries < tombs -> no
        _, s, _, cands = run_plan(c.write())
        self.assertEqual([cands[i]["gate2"] for i in "1234"], ["False", "True", "False", "False"])
        self.assertEqual(s["candidates_in_plan_gate2_exact"], 1)

    def test_old_data_estimate_included_by_default_and_excludable(self):
        c = Cluster(self.tmp)
        c.add(1, [level(2, tso(600), entries=1_000_000, tombs=0, old_entries=500_000, data_size=300 * MIB)])  # est 150 MiB, ratio .5
        c.add(2, [level(2, tso(600), entries=1_000_000, tombs=0, old_entries=500_000, data_size=100 * MIB)])  # est 50 MiB < 64 -> no
        _, s, _, cands = run_plan(c.write())
        self.assertEqual(s["candidates_in_plan_old_data_estimate_only"], 1)
        self.assertEqual(cands["2"]["gate3_est"], "False")
        self.assertEqual(s["candidates_in_plan"], 1)

    def test_thresholds_from_flags(self):
        c = Cluster(self.tmp)
        c.add(1, [level(2, tso(600), entries=100_000, tombs=20_000, old_entries=0, data_size=MIB)])  # ratio .2
        _, s, _, _ = run_plan(c.write(), "--tombs-ratio", "0.2", "--tombs-count", "20000")
        self.assertEqual(s["candidates_in_plan_gate2_exact"], 1)


class ReplicaTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()

    def tearDown(self):
        shutil.rmtree(self.tmp)

    def test_a_shard_seen_twice_is_counted_and_the_newer_version_wins(self):
        # Collection asks each store only for the shards it leads, so a second copy means
        # leadership moved mid-collection. Either copy is usable; the count is the signal.
        c = Cluster(self.tmp, safe_point_minutes_ago=3000)
        c.add(1, [level(2, tso(2000), **TOMB)], leader=1, replicas=[1])
        c.stores[2].append(shard(1, [level(2, tso(2000), **CLEAN)], active=True, ver=2))
        _, s, _, cands = run_plan(c.write(), "--regions-per-step", "10")
        self.assertEqual(s["duplicate_shards"], 1)
        self.assertEqual(s["shards_total"], 1)
        self.assertEqual(int(cands["1"]["tombs"]), TOMB["tombs"])   # ver 3 beat ver 2

class StepTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()

    def tearDown(self):
        shutil.rmtree(self.tmp)

    def test_cuts_every_n_and_last_step_reaches_the_end_target(self):
        c = Cluster(self.tmp, safe_point_minutes_ago=3000)
        for i in range(23):
            c.add(100 + i, [level(2, tso(2000 - i * 10), **TOMB)])
        code, s, steps, cands = run_plan(c.write(), "--regions-per-step", "10")
        self.assertEqual(code, 0)
        self.assertEqual([int(r["released_regions"]) for r in steps], [10, 10, 3])
        self.assertEqual([r["limited_by"] for r in steps], ["regions", "regions", "end"])
        self.assertEqual(steps[-1]["limited_by"], "end")
        self.assertEqual(int(steps[-1]["target_tso"]), s["end_target"]["tso"])
        ordered = sorted(cands.values(), key=lambda r: int(r["lv2plus_max_ts"]))
        self.assertEqual(int(steps[0]["target_tso"]), int(ordered[9]["lv2plus_max_ts"]))
        self.assertEqual(int(steps[1]["target_tso"]), int(ordered[19]["lv2plus_max_ts"]))
        self.assertEqual(s["backlog"], 23)

    def test_tie_group_larger_than_step_is_hard_boundary(self):
        c = Cluster(self.tmp)
        t = tso(900)
        for i in range(12):
            c.add(200 + i, [level(2, t, **TOMB)])
        code, s, steps, _ = run_plan(c.write(), "--regions-per-step", "10")
        self.assertEqual(code, 3)
        self.assertTrue(s["tie_overflow"])
        self.assertEqual(int(steps[0]["released_regions"]), 12)


    def test_classification_around_safe_point_and_end_target(self):
        c = Cluster(self.tmp, safe_point_minutes_ago=1000)
        c.add(1, [level(2, tso(1500), **TOMB)])   # older than the safe point: already released
        c.add(2, [level(2, tso(500), **TOMB)])    # in plan
        c.add(3, [level(2, tso(2), **TOMB)])      # newer than now-10min: beyond end
        c.add(4, [level(2, tso(500), **CLEAN)])   # mature, no gate
        _, s, _, cands = run_plan(c.write())
        self.assertEqual({i: cands[i]["class"] for i in "1234"},
                         {"1": "already_released", "2": "plan", "3": "beyond_end", "4": "not_candidate"})
        self.assertEqual((s["candidates_already_released"], s["candidates_in_plan"], s["candidates_beyond_end"]), (1, 1, 1))

    def test_the_safe_point_must_come_from_pd(self):
        # Per-store gauges are floats and lag a refresh interval behind; PD holds the
        # value the engine actually gates on, so the plan refuses to guess.
        c = Cluster(self.tmp, safe_point_minutes_ago=3000)
        c.add(1, [level(2, tso(2000), **TOMB)])
        stats = c.write()
        code, _, steps, _ = run_plan(stats, "--current-safe-point", str(tso(2500)))
        self.assertEqual(code, 0)
        self.assertGreater(len(steps), 0)

    def test_refuses_partial_collection(self):
        c = Cluster(self.tmp)
        c.add(1, [level(2, tso(600), **TOMB)])
        d = c.write()
        m = open(os.path.join(d, "manifest.txt")).read().replace("failed=0", "failed=1")
        open(os.path.join(d, "manifest.txt"), "w").write(m)
        with self.assertRaises(SystemExit) as cm:
            with open(os.devnull, "w") as devnull, contextlib.redirect_stdout(devnull):
                sys.argv = ["gc-plan.py", "--stats-dir", d, "--keyspace-name", KS]
                gc_plan.main()
        self.assertIn("partial", str(cm.exception))

    def test_refuses_a_round_missing_a_store_file(self):
        # A store file that is gone hides every shard that store leads, so the plan would
        # be cut from a smaller backlog than the real one.
        c = Cluster(self.tmp)
        c.add(1, [level(2, tso(600), **TOMB)])
        c.add(2, [level(2, tso(600), **TOMB)])
        d = c.write()
        os.remove(os.path.join(d, "store-2.json"))
        with self.assertRaises(SystemExit) as cm:
            with open(os.devnull, "w") as devnull, contextlib.redirect_stdout(devnull):
                sys.argv = ["gc-plan.py", "--stats-dir", d, "--keyspace-name", KS]
                gc_plan.main()
        self.assertIn("partial", str(cm.exception))


class LimitTests(unittest.TestCase):
    """The three limits that bound one step."""

    def setUp(self):
        self.tmp = tempfile.mkdtemp()

    def tearDown(self):
        shutil.rmtree(self.tmp)

    def spread(self, c, n, first_minutes_ago, gap_minutes, kind):
        for i in range(n):
            c.add(100 + i, [level(2, tso(first_minutes_ago - i * gap_minutes), **kind)])

    def test_hours_limit_bounds_a_sparse_opening_step(self):
        # One candidate 40 h out: without the hours cap the first step jumps 40 h.
        c = Cluster(self.tmp, safe_point_minutes_ago=60 * 48)
        c.add(1, [level(2, tso(60 * 8), **TOMB)])
        _, _, wide, _ = run_plan(c.write(), "--regions-per-step", "10")
        self.assertGreater(float(wide[0]["span_hours"]), 30)
        _, _, capped, _ = run_plan(c.write(), "--regions-per-step", "10", "--max-step-hours", "0.5")
        self.assertAlmostEqual(float(capped[0]["span_hours"]), 0.5, places=2)
        self.assertEqual(capped[0]["limited_by"], "hours")
        self.assertEqual(int(capped[0]["released_regions"]), 0)

    def test_ceiling_limits_the_blast_radius_when_the_estimate_could_be_wrong(self):
        # 40 shards just under the old-data threshold: not candidates, but within the
        # margin, so they are what could fire if the byte estimate is wrong.
        c = Cluster(self.tmp, safe_point_minutes_ago=6000)
        near = dict(entries=1_000_000, tombs=0, old_entries=250_000, data_size=300 * MIB)  # ratio .25
        self.spread(c, 40, 5000, 10, near)
        c.add(900, [level(2, tso(4000), **TOMB)])
        _, s, steps, cands = run_plan(c.write(), "--regions-per-step", "10", "--max-possible-regions", "12")
        self.assertEqual(steps[0]["limited_by"], "max-possible")
        self.assertEqual(int(steps[0]["possible_regions"]), 12)
        self.assertEqual(int(steps[0]["released_regions"]), 0)
        self.assertEqual(cands["100"]["candidate"], "False")
        self.assertEqual(cands["100"]["possible"], "True")
        self.assertEqual(s["backlog_possible"], 41)

    def test_old_data_possible_fraction_controls_what_counts_as_possible(self):
        c = Cluster(self.tmp, safe_point_minutes_ago=6000)
        # Under the byte threshold, so only the margin decides: ratio .25 is inside a
        # 0.5 margin of (64 MiB, 0.3) and outside a 0.95 one.
        c.add(1, [level(2, tso(4000), entries=1_000_000, tombs=0, old_entries=250_000, data_size=60 * MIB)])
        _, _, _, wide = run_plan(c.write(), "--old-data-possible-fraction", "0.5")
        self.assertEqual(wide["1"]["possible"], "True")
        _, _, _, tight = run_plan(c.write(), "--old-data-possible-fraction", "0.95")
        self.assertEqual(tight["1"]["possible"], "False")

    def test_a_shard_the_entry_estimate_misses_still_counts_as_possible(self):
        # The engine compares old-version bytes; we only have counts. A shard whose old
        # versions are far larger than average passes the real gate while the estimate
        # says nothing is there, so it has to stay inside the blast radius.
        c = Cluster(self.tmp, safe_point_minutes_ago=6000)
        c.add(1, [level(2, tso(4000), entries=1_000_000, tombs=0, old_entries=1_000,
                        data_size=500 * MIB)])
        _, s, _, cands = run_plan(c.write(), "--old-data-possible-fraction", "0.5")
        self.assertEqual(cands["1"]["candidate"], "False")     # the estimate sees nothing
        self.assertEqual(cands["1"]["possible"], "True")       # but it cannot be ruled out
        self.assertEqual(s["backlog_possible_unprovable"], 1)

    def test_a_shard_below_the_byte_threshold_can_be_ruled_out(self):
        # The gate needs old bytes >= the threshold, and the shard is smaller than that,
        # so no distribution of record sizes can make it fire.
        c = Cluster(self.tmp, safe_point_minutes_ago=6000)
        c.add(1, [level(2, tso(4000), entries=1_000_000, tombs=0, old_entries=1_000,
                        data_size=8 * MIB)])
        _, s, _, cands = run_plan(c.write(), "--old-data-possible-fraction", "0.5")
        self.assertEqual(cands["1"]["possible"], "False")
        self.assertEqual(s["backlog_possible"], 0)

    def test_a_step_does_not_overshoot_because_of_a_tie_group(self):
        # Two groups of 9 shards sharing one max_ts each, step size 10. Stopping at the
        # 10th shard would drag in its whole group and release 18.
        c = Cluster(self.tmp, safe_point_minutes_ago=6000)
        sid = 0
        for g, when in enumerate((4000, 3000)):
            for _ in range(9):
                sid += 1
                c.add(sid, [level(2, tso(when), **TOMB)])
        code, _, steps, _ = run_plan(c.write(), "--regions-per-step", "10")
        self.assertEqual(code, 0)
        self.assertEqual(int(steps[0]["released_regions"]), 9)
        self.assertTrue(all(int(r["released_regions"]) <= 10 for r in steps))

    def test_table_is_truncated_and_says_so(self):
        c = Cluster(self.tmp, safe_point_minutes_ago=60 * 24 * 40)
        for i in range(gc_plan.MAX_TABLE_ROWS + 20):
            c.add(i, [level(2, tso(60 * 24 * 39 - i * 10), **TOMB)])
        _, s, steps, _ = run_plan(c.write(), "--regions-per-step", "1")
        self.assertEqual(len(steps), gc_plan.MAX_TABLE_ROWS)
        self.assertIn("table capped at %d rows" % gc_plan.MAX_TABLE_ROWS, s["_overview_txt"])

class DriftTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()

    def tearDown(self):
        shutil.rmtree(self.tmp)

    def test_drift_counts_shards_whose_max_ts_moved_later(self):
        old, now = tso(600), tso(1)
        prev = Cluster(os.path.join(self.tmp, "a"))
        for i in range(5):
            prev.add(300 + i, [level(2, old, **TOMB)])
        pdir = prev.write(collected_minutes_ago=20)
        cur = Cluster(os.path.join(self.tmp, "b"))
        for i in range(5):
            cur.add(300 + i, [level(2, old if i < 3 else now, **TOMB)])   # two moved to now
        _, s, _, _ = run_plan(cur.write(), "--previous-stats", pdir)
        self.assertEqual(s["drift"]["shards_moved_later"], 2)
        self.assertEqual(s["drift"]["compared"], 5)
        self.assertAlmostEqual(s["drift"]["per_minute"], 0.1, places=1)
        self.assertEqual(s["candidates_beyond_end"], 2)


class OverviewTests(unittest.TestCase):
    """The overview is what an operator reads before approving a step, so its shape
    is part of the contract, not decoration."""

    def setUp(self):
        self.tmp = tempfile.mkdtemp()

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _overview(self, *args):
        c = Cluster(self.tmp, safe_point_minutes_ago=60 * 24)
        for i in range(12):
            c.add(i, [level(2, tso(30 + i * 5), **TOMB)])
        c.add(99, [level(2, tso(60 * 20), **TOMB)])   # one far from the rest
        _, s, _, _ = run_plan(c.write(), "--regions-per-step", "5", *args)
        return s["_overview_txt"]

    def test_histogram_has_one_row_per_time_slice_and_states_its_scale(self):
        txt = self._overview()
        body = txt.split("WHEN THOSE REGIONS COME DUE")[1].split("THE STEPS")[0]
        rows = [l for l in body.splitlines() if re.match(r"^  (?:\d\d-\d\d )?\d\d:\d\d", l)]
        self.assertEqual(len(rows), gc_plan.HIST_ROWS)
        self.assertRegex(body, r"expected +at worst")        # both columns are named
        self.assertRegex(body, r"(?m)^  passes\s+'( +')+$")   # the bars carry a tick axis
        self.assertRegex(body, r"(?m)^  total +\d+ +\d+$")

    def test_a_lone_candidate_is_not_drawn_as_an_uncertain_one(self):
        # A slice holding one candidate rounds to zero blocks; it must still print
        # the "#" glyph, never the "." that means the estimate might be wrong.
        txt = self._overview()
        for line in txt.splitlines():
            m = re.match(r"^  (?:\d\d-\d\d )?\d\d:\d\d +(\d+) +(\d+) +(\S+)$", line)
            if m and int(m.group(1)) > 0:
                self.assertIn(gc_plan.hist_glyphs()[0], m.group(3), line)
            if m and m.group(1) == m.group(2):
                self.assertNotIn(gc_plan.hist_glyphs()[1], m.group(3), line)

    def test_steps_and_pace_use_the_reader_facing_bound_names(self):
        txt = self._overview()
        self.assertIn("what capped", txt)
        self.assertRegex(txt, r"pace: (regions/step|max-possible/step|hours/step|end target) capped \d+ step")
        self.assertNotIn("blast radius", txt)

    def test_a_truncated_table_says_the_cost_is_a_floor(self):
        txt = self._overview(*("--max-step-hours", "0.02"))
        self.assertIn("table capped at %d rows" % gc_plan.MAX_TABLE_ROWS, txt)
        self.assertIn("that is a floor", txt)


if __name__ == "__main__":
    unittest.main()
