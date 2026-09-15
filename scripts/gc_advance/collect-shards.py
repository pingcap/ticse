#!/usr/bin/env python3
"""Fetch one store's per-shard stats over a single reused HTTPS connection.

The whole-keyspace endpoint answers in one 14 MB response that holds a status-server
thread for the duration. This asks per shard instead: each reply is ~5 KB and holds the
thread for well under a millisecond, so a Prometheus scrape landing in the middle waits
for one shard, not for the whole store.

Only shards this store leads are fetched. `active` on a shard is set from
`peer.is_leader()`, so the union over all stores covers every region exactly once and
there is nothing to de-duplicate.

Usage: collect-shards.py <host:port> <cert-dir|none> <keyspace-id> <batch> <sleep-ms> <out.json>
       collect-shards.py ... --probe <n>    fetch only n shards, report timings, write nothing
Prints "shards=<n> skipped=<n> secs=<n>" to stderr.
"""
import http.client
import json
import ssl
import sys
import time


def connect(host, port, cert_dir):
    if cert_dir == "none":
        return http.client.HTTPConnection(host, port, timeout=60)
    ctx = ssl.create_default_context(cafile=cert_dir + "/ca.crt")
    ctx.load_cert_chain(cert_dir + "/tls.crt", cert_dir + "/tls.key")
    # The cert is issued for the service, not for the pod address we dial.
    ctx.check_hostname = False
    return http.client.HTTPSConnection(host, port, context=ctx, timeout=60)


def get(conn, path):
    conn.request("GET", path)
    resp = conn.getresponse()
    body = resp.read()
    if resp.status != 200:
        raise IOError("%s -> %d" % (path, resp.status))
    return body


def in_keyspace(start, keyspace_id):
    """Txn keys are 'x' + 3-byte big-endian keyspace id. A shard whose start key is
    shorter or differently prefixed belongs to another mode or keyspace."""
    if len(start) < 4 or start[0] != ord("x"):
        return False
    return (start[1] << 16 | start[2] << 8 | start[3]) == keyspace_id


def probe(conn, ids, batch, sleep_ms, n, lite_secs):
    """Time a sample of shards and extrapolate the store, instead of walking it all.
    A sample is enough because the cost per shard is what we are measuring, and 100
    samples give a p99 that says whether the distribution is even."""
    n = min(n, len(ids))
    lat = []
    for i, sid in enumerate(ids[:n]):
        a = time.time()
        get(conn, "/kvengine/%d" % sid)
        lat.append((time.time() - a) * 1000)
        if (i + 1) % batch == 0 and sleep_ms:
            time.sleep(sleep_ms / 1000.0)
    lat.sort()
    p50, p99 = lat[n // 2], lat[min(n - 1, int(n * 0.99))]
    per_shard_ms = p50 + sleep_ms / float(batch)
    print("PROBE active_lite %.3fs, %d leader shards" % (lite_secs, len(ids)))
    print("PROBE per shard: p50 %.2f ms, p99 %.2f ms, sampled %d" % (p50, p99, n))
    print("PROBE busy per store %.2f s, wall per store %.2f s"
          % (len(ids) * p50 / 1000.0, len(ids) * per_shard_ms / 1000.0))
    if p99 > p50 * 5:
        print("PROBE WARN p99 is %.1fx p50; the per-shard cost is uneven, the estimate is loose"
              % (p99 / p50))
    return 0


def main():
    argv = sys.argv[1:]
    probe_n = 0
    if "--probe" in argv:
        i = argv.index("--probe")
        probe_n = int(argv[i + 1])
        argv = argv[:i] + argv[i + 2:]
    host_port, cert_dir, keyspace_id, batch, sleep_ms, out = argv[:6]
    host, port = host_port.rsplit(":", 1)
    keyspace_id, batch, sleep_ms = int(keyspace_id), int(batch), int(sleep_ms)
    t0 = time.time()
    conn = connect(host, int(port), cert_dir)
    try:
        lite = json.loads(get(conn, "/kvengine/active_lite"))
        lite_secs = time.time() - t0
        ids = [s["id"] for s in lite if in_keyspace(s.get("start") or [], keyspace_id)]
        if probe_n:
            return probe(conn, ids, batch, sleep_ms, probe_n, lite_secs)
        shards, skipped = [], 0
        for i, sid in enumerate(ids):
            try:
                shards.append(json.loads(get(conn, "/kvengine/%d" % sid)))
            except Exception:
                # A shard can split or move away between the listing and the fetch.
                # Losing one is worth reporting, not worth failing the whole store on.
                skipped += 1
                conn.close()
                conn = connect(host, int(port), cert_dir)
            if (i + 1) % batch == 0 and sleep_ms:
                time.sleep(sleep_ms / 1000.0)
    finally:
        conn.close()
    with open(out, "w") as f:
        json.dump(shards, f)
    print("shards=%d skipped=%d secs=%d" % (len(shards), skipped, round(time.time() - t0)),
          file=sys.stderr)
    return 1 if not shards else 0


if __name__ == "__main__":
    sys.exit(main())
