#!/usr/bin/env python3
"""Fake PD + TiKV status servers for gc-advance.sh tests, plain HTTP.

One HTTP server per store (each on its own port) serving the PD routes and that
store's /kvengine/keyspace/<id>, /metrics, /config. Shard data comes from a
make-fake-stats.py directory. From the second /kvengine request on, shards with
id % 7 == 0 get their L2+ max_ts moved to "now", which is what an L1->L2
compaction does on a real cluster; a re-plan after a step must notice it.

The keyspace GC safe point in /metrics is read from the stub tool's state file
($STUB_STATE), so `status` sees what `set` did.

Usage: stub-cluster.py <data-dir> <keyspace-name> <state-file> [num-stores]
Prints one line "PORTS <p1> <p2> ..." then serves until killed.
"""
import datetime as dt
import json
import os
import sys
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

UTC = dt.timezone.utc
KEYSPACE_ID = 7
LOCK = threading.Lock()
REQUESTS = {"kvengine": 0, "metrics": 0}
SCHEDULE = {"region-schedule-limit": 2048, "leader-schedule-limit": 4}
STATE = {"stores_calls": 0}


def tso_now():
    return int(dt.datetime.now(UTC).timestamp() * 1000) << 18


def make_handler(store_id, shards, ports, keyspace_name, state_file):
    class H(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def send(self, code, body, ctype="application/json"):
            data = body.encode() if isinstance(body, str) else body
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_POST(self):
            if self.path != "/pd/api/v1/config":
                return self.send(404, "not found")
            body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or b"{}")
            with LOCK:
                SCHEDULE.update({k: v for k, v in body.items() if k in SCHEDULE})
            return self.send(200, '"Config is updated."')

        def do_GET(self):
            p = self.path
            # A test can make every store fail its shard endpoints by creating the file
            # named in $STUB_FAIL_FILE, to see a partial round refused.
            if p.startswith("/kvengine/") and os.path.exists(os.environ.get("STUB_FAIL_FILE", "/nonexistent")):
                return self.send(500, "stub failure")
            if p == "/pd/api/v1/config/schedule":
                return self.send(200, json.dumps(SCHEDULE))
            if p == "/pd/api/v1/version":
                return self.send(200, json.dumps({"version": "stub"}))
            if p.startswith("/pd/api/v2/keyspaces/"):
                name = p.rsplit("/", 1)[1]
                if name != keyspace_name:
                    return self.send(404, "not found")
                return self.send(200, json.dumps({"id": KEYSPACE_ID, "name": name, "config": {"gc_management_type": "keyspace_level"}}))
            if p == "/pd/api/v1/stores":
                # PD gives no order guarantee, and the real cluster does return the stores
                # in a different order from call to call. Rotate, so anything that counts
                # progress by position in this list fails here instead of in a pod.
                items = list(ports.items())
                STATE["stores_calls"] = STATE.get("stores_calls", 0) + 1
                r = STATE["stores_calls"] % max(len(items), 1)
                items = items[r:] + items[:r]
                stores = [{"store": {"id": sid, "address": "127.0.0.1:%d" % port, "status_address": "127.0.0.1:%d" % port,
                                     "state_name": "Up", "labels": []}, "status": {}} for sid, port in items]
                stores.append({"store": {"id": 99, "status_address": "127.0.0.1:1", "state_name": "Up",
                                         "labels": [{"key": "engine", "value": "tiflash"}]}, "status": {}})
                return self.send(200, json.dumps({"count": len(stores), "stores": stores}, indent=2))
            if p == "/kvengine/active_lite":
                # Shards this store leads, shaped like the real endpoint: the txn key
                # prefix is 'x' plus a 3-byte keyspace id, which is what the collector
                # filters on.
                ks = [ord("x"), (KEYSPACE_ID >> 16) & 255, (KEYSPACE_ID >> 8) & 255, KEYSPACE_ID & 255]
                body = [{"id": sh["id"], "ver": sh["ver"], "start": ks + [0, 0],
                         "end": ks + [255, 255], "total-size": sh.get("total-size", 0)}
                        for sh in shards if sh.get("active")]
                return self.send(200, json.dumps(body))
            if p.startswith("/kvengine/keyspace/"):
                with LOCK:
                    REQUESTS["kvengine"] += 1
                    n = REQUESTS["kvengine"]
                body = shards
                if n > len(ports):
                    body = drift(shards)
                return self.send(200, json.dumps(body))
            if p.startswith("/kvengine/") and p.rsplit("/", 1)[1].isdigit():
                with LOCK:
                    REQUESTS["kvengine"] += 1
                    n = REQUESTS["kvengine"]
                sid = int(p.rsplit("/", 1)[1])
                body = drift(shards) if n > len(ports) * 50 else shards
                for sh in body:
                    if sh["id"] == sid:
                        return self.send(200, json.dumps(sh))
                return self.send(404, "not found")
            if p == "/metrics":
                with LOCK:
                    REQUESTS["metrics"] += 1
                    n = REQUESTS["metrics"]
                st = json.load(open(state_file))
                lines = ['tikv_server_info{hash="stubhash",version="v0"} 1',
                         'tikv_raftstore_keyspace_gc_safe_points{keyspace_name="%s"} %d' % (keyspace_name, st["gc"]),
                         'tikv_raftstore_keyspace_gc_safe_points{keyspace_name="SYSTEM"} %d' % tso_now(),
                         'tikv_raftstore_region_count{type="region"} %d' % len(shards),
                         'kv_engine_dfs_throughput_bytes{type="get"} %d' % (n * 8 * 1024 * 1024),
                         'kv_engine_dfs_throughput_bytes{type="put"} %d' % (n * 1024 * 1024),
                         'kv_engine_level_write_bytes{level="2"} %d' % (n * 4 * 1024 * 1024),
                         'kv_engine_level_write_bytes{level="3"} %d' % (n * 4 * 1024 * 1024)]
                return self.send(200, "\n".join(lines) + "\n", "text/plain")
            if p == "/config":
                return self.send(200, json.dumps({
                    "kvengine": {"compaction-tombs-count": 10000, "compaction-tombs-ratio": 0.3,
                                 "compaction-old-data-size": "64MiB", "compaction-old-data-ratio": 0.3},
                    "raftstore": {"update-gc-safe-point-interval": "1s", "split-region-check-tick-interval": "1s"},
                    "dfs": {"allow-fallback-local": True}, "rocksdb": {"max-background-jobs": 9}}))
            return self.send(404, "not found")
    return H


def drift(shards):
    now = tso_now()
    out = []
    for s in shards:
        if s["id"] % 7 == 0:
            s = json.loads(json.dumps(s))
            for lv in s["cfs"][0]["levels"]:
                if lv["level"] >= 2:
                    lv["max-ts"] = now
        out.append(s)
    return out


def main():
    data_dir, keyspace_name, state_file = sys.argv[1], sys.argv[2], sys.argv[3]
    num = int(sys.argv[4]) if len(sys.argv) > 4 else 3
    files = sorted(f for f in os.listdir(data_dir) if f.startswith("store-") and f.endswith(".json"))[:num]
    servers, ports = [], {}
    for f in files:
        sid = int(f[6:-5])
        srv = HTTPServer(("127.0.0.1", 0), None)
        ports[sid] = srv.server_address[1]
        servers.append((srv, sid, json.load(open(os.path.join(data_dir, f)))))
    for srv, sid, shards in servers:
        srv.RequestHandlerClass = make_handler(sid, shards, ports, keyspace_name, state_file)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
    print("PORTS " + " ".join(str(ports[s]) for s in sorted(ports)), flush=True)
    threading.Event().wait()


if __name__ == "__main__":
    main()
