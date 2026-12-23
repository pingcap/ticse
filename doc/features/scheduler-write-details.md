# Scheduler fields in WriteDetail

The transaction scheduler fills these existing `WriteDetail` fields for every
engine, using its task's request tracker. This adds no metric labels and does
not change scheduling, flow-control accounting, or response policies.

| Field | Measured interval |
| --- | --- |
| `latch_wait_nanos` | From creating the scheduler task context until acquiring its latches. A deadline or precheck error while waiting ends the interval at the first error response; a later latch wake does not add it again. |
| `process_nanos` | Wall time inside MVCC command processing, after snapshot acquisition and before quota/flow-control waiting or engine submission. Both read and write command phases are included, even when preparation fails or produces no writes. |
| `throttle_nanos` | Actual elapsed Region/Store flow-control acquisition time when the request waits. It is zero for an immediate successful grant. A failed acquisition includes the elapsed attempt through the error, including a deadline while waiting. |

All values are nanoseconds. Multiple command phases executed for the same RPC
accumulate in its tracker. Scheduler rejection before a stage starts leaves
that stage unchanged; a no-op or in-memory pessimistic lock can therefore have
nonzero `process_nanos` with zero `throttle_nanos`. Internal resumed lock
batches retain the existing task tracker; these fields do not reconstruct a
separate timeline for each key callback in such a batch.

`process_nanos` is not CPU time: asynchronous MVCC reads and cooperative yields
inside command processing remain part of its wall time. It excludes the
initial snapshot, worker queueing before processing starts, quota-limiter
waiting after preparation, and Raft/persistence/apply waits. `throttle_nanos`
can include worker rescheduling after a limiter wakes the task.

These fields describe stages reached before the RPC response. In particular,
a pipelined pessimistic lock can respond before persistence and apply finish;
its response cannot describe later work. Missing tracker data or an unvisited
stage also yields zero. The existing Raft waterfall fields have their own,
potentially overlapping intervals; the fields are not an additive breakdown
of RPC latency, and their percentiles must not be added or subtracted.

Targeted scheduler tests exercise a held latch, its early deadline/precheck
responses, successful and failed MVCC preparation, no-op preparation, and
successful/expired Store grants. They use actual latch ownership and limiter
deadlines rather than synthetic duration setters or sleeps.
MVCC runs against a real cloud-engine snapshot; a test engine records the
prepared `WriteData` and completes its write callback at the downstream
boundary. These tests do not simulate or validate Raft persistence.
