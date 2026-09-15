#!/usr/bin/env bash
# Stand-in for pd-gc-barrier in tests. Same argument shape and JSON output.
# State lives in $STUB_STATE (json: txn, gc, barrier, barrier_id, shows_since_set).
# The safe point "lands" (gc = txn = barrier) once `show` has been called
# $STUB_LAND_AFTER times after a `set` (default 1); 100000 means never.
#
# $STUB_STOP_ON_SHOW, when set, makes `show` create that file once it has been called
# $STUB_STOP_ON_SHOW_AFTER times. It reproduces a stop arriving while the caller is mid
# round trip, after its own earlier checks have already passed.
set -euo pipefail
: "${STUB_STATE:?}"
LAND_AFTER="${STUB_LAND_AFTER:-1}"
sub=""; pos=()
while [ $# -gt 0 ]; do
  case "$1" in
    --pd|--keyspace-id|--timeout|--cacert|--cert|--key|--ttl) shift 2 ;;
    show|set|delete) sub="$1"; shift ;;
    *) pos+=("$1"); shift ;;
  esac
done
if [ "$sub" = show ] && [ -n "${STUB_STOP_ON_SHOW:-}" ]; then
  n=$(cat "$STUB_STOP_ON_SHOW.count" 2>/dev/null || echo 0); n=$((n+1))
  echo "$n" > "$STUB_STOP_ON_SHOW.count"
  [ "$n" -ge "${STUB_STOP_ON_SHOW_AFTER:-1}" ] && touch "$STUB_STOP_ON_SHOW"
fi
python3 - "$sub" "$LAND_AFTER" "${pos[@]}" <<'EOF'
import json, os, sys, datetime as dt
state_file = os.environ["STUB_STATE"]
sub, land_after, pos = sys.argv[1], int(sys.argv[2]), sys.argv[3:]
st = json.load(open(state_file))
def ts(t):
    return {"tso": str(t), "time": dt.datetime.fromtimestamp((t >> 18) / 1000, tz=dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"}
def barriers():
    return [{"barrier_id": st["barrier_id"], "barrier_ts": ts(st["barrier"]), "ttl": "never"}] if st.get("barrier") else []
if sub == "show":
    if st.get("barrier") and st["barrier"] > st["gc"]:
        st["shows_since_set"] = st.get("shows_since_set", 0) + 1
        if st["shows_since_set"] >= land_after:
            st["txn"] = st["gc"] = st["barrier"]
    json.dump(st, open(state_file, "w"))
    print(json.dumps({"keyspace_id": 7, "txn_safe_point": ts(st["txn"]), "gc_safe_point": ts(st["gc"]), "barriers": barriers()}, indent=2))
elif sub == "set":
    bid, target = pos[0], int(pos[1])
    if target < st["txn"]:
        print("barrier timestamp %d is behind transaction safe point %d" % (target, st["txn"]), file=sys.stderr); sys.exit(1)
    st["barrier"], st["barrier_id"], st["shows_since_set"] = target, bid, 0
    json.dump(st, open(state_file, "w"))
    print(json.dumps({"keyspace_id": 7, "barrier": barriers()[0]}, indent=2))
else:
    print("stub: unsupported subcommand %r" % sub, file=sys.stderr); sys.exit(2)
EOF
