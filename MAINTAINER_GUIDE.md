# Read lock hints

Storage, the coprocessor endpoint, and the storage config manager share one
atomically replaced immutable [lock-hint policy](src/storage/lock_hints.rs).
Filter hints once at the request boundary, before memory-lock checks or remote
serialization. An in-flight request retains its initial decision. Request origin
is client metadata, not an authentication boundary.

[CloudStore](src/storage/txn/cloud_store.rs) reads committed Put/Delete locks only
after ordinary non-conflict and resolved-lock bypass checks. Scans validate the
entire requested lock range before returning any row, then merge lock values
with Write CF in scan order. Keep the bounded prefix cache and snapshot-based
suffix fallback; a Delete overlay must hide the older Write CF value. Paths
requiring transaction metadata cannot use a hint that contains only start_ts.
