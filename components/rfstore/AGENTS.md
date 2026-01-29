# RfStore Agent Notes

This file scopes guidance to `components/rfstore/**`.

## What This Crate Is

`rfstore` is a raft-based storage engine built on `raftstore` + `rfengine` + `kvengine`. It owns
peer/store state machines (FSMs), raft apply, snapshot handling, and the router glue that connects
store logic to the rest of the system.

## Where To Look First

- `components/rfstore/src/router.rs`: routing glue and exported entrypoints.
- `components/rfstore/src/store/store_fsm.rs`: store-level FSM.
- `components/rfstore/src/store/peer_fsm.rs`: peer-level FSM.
- `components/rfstore/src/store/apply.rs`: apply/execute raft commands.
- `components/rfstore/src/store/peer_storage.rs`: persisted peer state.
- `components/rfstore/src/store/snapshot.rs`: snapshot generation/apply.
- `components/rfstore/src/errors.rs`: crate error types.

## Build / Test

- Build only this crate: `cargo build -p rfstore`.
- Unit tests: `cargo test -p rfstore`.
- Integration tests and end-to-end scenarios often live in `test_rfstore`:
  `cargo test -p test_rfstore`.
- Failpoint-enabled builds (when adding/changing failpoints): `FAIL_POINT=1 make build`.

## Safety / Correctness Rules

- Preserve Raft safety invariants: treat changes to apply order, persistence points, message
  handling, or membership logic as correctness-critical.
- Avoid introducing unbounded work per tick/message; keep per-FSM processing bounded.
- Prefer existing thread/task spawning utilities (see workspace clippy configuration) instead of
  ad-hoc `std::thread::spawn` / tokio task spawning.
- When changing metrics or scheduling, update the corresponding files in
  `components/rfstore/src/store/metrics.rs` and verify labels stay stable.

