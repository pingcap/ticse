# RCA: `test_random_cdc` Sync Diff Failure — Syncpoint Advanced Before Prior DML Flush

**Date**: 2026-06-10  
**Test**: `test_random_cdc` (`tests/random/test_cdc.rs`)  
**Log directory**: `/data/nvme0n1/pingyu/random/cdc-logs-20260610-212728-f4689c0a0/logs/random_cdc_000001_0_tc`  
**CDC version**: `v8.5.4-nextgen.202510.5-292-g38150e96-dirty` (branch `safepoint-0603`)

---

## Summary

The actionable inconsistency is in `tpcc_ks2.customer` and `tpcc_ks2.district`. The current evidence points to a **syncpoint flush-barrier race**:

1. `sync_diff` compares a source snapshot at primary ts `466904190812160000` with a target snapshot at mapped secondary ts `466904192029818881`.
2. The affected PAYMENT DMLs have commit_ts values below the source snapshot boundary, so their effects should be visible in the downstream target snapshot selected by that syncpoint.
3. The target snapshot still contains stale values for the affected customer and district rows.
4. Current TiCDC code writes syncpoint block events without actually draining prior MySQL-sink DMLs: the dispatcher calls `FlushDMLBeforeBlock`, but the MySQL sink implementation returns immediately.

`tpcc_ks2.history` is intentionally not replicated for this workload and should not be treated as a bug or actionable root cause in this report.

---

## Sync Diff Summary

From `sync_diff_ks2/output/summary.txt`:

```text
Source Database
snapshot = "466904190812160000"

Target Databases
snapshot = "466904192029818881"

The following tables contains inconsistent data
| `tpcc_ks2`.`district` | succeed | true  | +2/-2   |  20 |  20 |
| `tpcc_ks2`.`customer` | succeed | true  | +2/-2   | 600 | 600 |
| `tpcc_ks2`.`history`  | skipped | false | +937/-0 | 937 |   0 |
```

Only `customer` and `district` are actionable here. `history` is excluded because it is intentionally not replicated.

---

## Impact

| Table | Primary Key | Stale Downstream State | Missing PAYMENT Effect |
|---|---|---|---|
| `tpcc_ks2.customer` | `(c_id=8, c_d_id=9, c_w_id=1)` | `c_balance=1721.54`, `c_ytd_payment=10.00`, `c_payment_cnt=1` | `$2695.51` payment not visible |
| `tpcc_ks2.customer` | `(c_id=23, c_d_id=2, c_w_id=2)` | `c_balance=79534.24`, `c_ytd_payment=10.00`, `c_payment_cnt=1` | `$96.65` payment not visible |
| `tpcc_ks2.district` | `(d_id=9, d_w_id=1)` | `d_ytd` is lower by `$2695.51` | `$2695.51` payment not visible |
| `tpcc_ks2.district` | `(d_id=2, d_w_id=2)` | `d_ytd` is lower by `$96.65` | `$96.65` payment not visible |

The row counts match for `customer` and `district`; this is not a missing-table or missing-row problem. It is a stale-value problem at the syncpoint-selected comparison boundary.

---

## Key Evidence

### Syncpoint Boundary

- Source snapshot: `466904190812160000`.
- Target snapshot: `466904192029818881`.
- The target snapshot is the downstream timestamp mapped from the syncpoint, not a timestamp that should be compared numerically against the source commit_ts.
- The relevant correctness condition is: all upstream DMLs at or below the source snapshot boundary must be visible when reading the target at the mapped downstream snapshot.

### Affected DMLs Are Before the Source Snapshot

The affected PAYMENT rows have commit_ts values below `466904190812160000`:

| Row | PAYMENT CommitTs | Expected Effect |
|---|---:|---|
| customer `(8,9,1)` / district `(9,1)` | `466904190789877762` | include `$2695.51` payment |
| customer `(23,2,2)` / district `(2,2)` | `466904190789877761` | include `$96.65` payment |

Because both commit_ts values are below the source snapshot, sync-diff should see those effects on the downstream side if the syncpoint is a true drain barrier.

### Direct Log Evidence

- `cdc.log:42531` shows the district `(9,1)` PAYMENT value `d_ytd=40205.14` at commit_ts `466904190789877762`.
- `downstream-tidb.log:19134` shows downstream TiDB parsing the same district PAYMENT SQL.
- `cdc.log:42701` shows customer `(8,9,1)` PAYMENT values `c_balance=-973.97`, `c_ytd_payment=2705.51`, `c_payment_cnt=2` at commit_ts `466904190789877762`.
- `cdc.log:25745` contains the earlier stale customer `(23,2,2)` value `c_balance=79534.24` at commit_ts `466904187604828469`.
- `cdc.log:32713` contains the earlier stale customer `(8,9,1)` value `c_balance=1721.54` at commit_ts `466904188850012267`.

These logs support the stale-value observation. They do **not** prove that TiCDC emitted lower-commit-ts DELIVERY SQL after higher-commit-ts PAYMENT SQL. The previous report overstated that ordering conclusion.

---

## Root Cause: Syncpoint Does Not Drain Prior MySQL-Sink DML

### Intended Barrier

`BasicDispatcher.DealWithBlockEvent` treats syncpoints as block events. Before reporting a blocking event as ready, it calls the sink drain hook:

```go
// Keep block-event write/pass order with prior DML.
// For storage sink this waits all previous enqueued DML events flushed.
// For non-storage sinks it is usually a no-op.
if err := d.sink.FlushDMLBeforeBlock(event); err != nil {
    ...
}
```

Current code path: `/data/nvme0n1/home/pingyu/workspace/ticdc/downstreamadapter/dispatcher/basic_dispatcher.go:1004`.

### Actual MySQL Sink Behavior

The MySQL sink drain hook is a no-op:

```go
func (s *Sink) FlushDMLBeforeBlock(_ commonEvent.BlockEvent) error {
    return nil
}
```

Current code path: `/data/nvme0n1/home/pingyu/workspace/ticdc/downstreamadapter/sink/mysql/sink.go:286`.

That means the dispatcher can proceed with a syncpoint block event even while earlier DMLs are still only enqueued or buffered in the MySQL sink pipeline.

### Why This Can Advance the Syncpoint Too Early

The DML path distinguishes enqueue from downstream persistence:

- `AddDMLEventsToSink` registers `PostEnqueue` callbacks and then calls `sink.AddDMLEvent` for each DML event.
- `DMLEvent.PostEnqueue` explicitly says enqueue does **not** mean data is already written downstream.
- `DMLEvent.PostFlush` is the stage that marks the transaction as flushed to downstream.

Current code paths:

- `/data/nvme0n1/home/pingyu/workspace/ticdc/downstreamadapter/dispatcher/basic_dispatcher.go:280`
- `/data/nvme0n1/home/pingyu/workspace/ticdc/pkg/common/event/dml_event.go:654`
- `/data/nvme0n1/home/pingyu/workspace/ticdc/pkg/common/event/dml_event.go:667`

For syncpoints, `WriteBlockEvent` calls `FlushSyncPointEvent` and then `event.PostFlush()` for the block event. The syncpoint writer records `primary_ts -> secondary_ts` by querying downstream `@@tidb_current_ts` and inserting the row into `ticdc_system.syncpoint_v1`.

Current code paths:

- `/data/nvme0n1/home/pingyu/workspace/ticdc/downstreamadapter/sink/mysql/sink.go:290`
- `/data/nvme0n1/home/pingyu/workspace/ticdc/pkg/sink/mysql/mysql_writer_for_syncpoint.go:47`

Because `FlushDMLBeforeBlock` does not wait for prior MySQL-sink DML flush completion, the syncpoint row can be committed before all DMLs below the source syncpoint primary ts are durably visible in downstream TiDB.

---

## Why the Previous Out-of-Order Explanation Was Too Strong

The earlier report claimed:

> DELIVERY batch UPDATE (lower commit_ts) emitted AFTER PAYMENT UPDATE (higher commit_ts), overwriting PAYMENT effects with stale column values.

The current evidence does not prove that exact ordering. The logs show stale values and show the PAYMENT DMLs that should be included, but the wall-clock/log evidence available here is more consistent with this narrower conclusion:

> At the syncpoint boundary used by sync-diff, downstream did not yet expose all prior DML effects, even though the syncpoint row mapped the source snapshot to a downstream snapshot.

TiCDC's TiDB/MySQL sink can still batch multi-row UPDATEs, and stale full-row UPDATEs are a plausible way stale values appear downstream. However, the actionable bug shown by this run is the missing drain guarantee before syncpoint publication, not a proven per-row commit_ts inversion.

---

## Root Cause Classification

| Finding | Classification | Bug? |
|---|---|---|
| `history` absent downstream | Intentional test/workload behavior | No, excluded by user instruction |
| `customer` and `district` stale at mapped syncpoint snapshot | Syncpoint flush-barrier correctness issue | Yes |

The bug is that a syncpoint can advertise a source snapshot boundary before the downstream target snapshot is guaranteed to include all DMLs up to that source boundary.

---

## Recommended Investigation Direction

Do not treat this as proven commit_ts reordering yet. Validate and fix the syncpoint barrier first:

1. Make MySQL sink `FlushDMLBeforeBlock` wait until all DMLs enqueued before the block event have reached `PostFlush`, not merely `PostEnqueue`.
2. Add a failpoint test where a DML below the syncpoint primary ts is intentionally delayed in the MySQL sink while the syncpoint event proceeds.
3. Assert that sync-diff at the mapped syncpoint target snapshot includes the delayed DML after the barrier fix.
4. Keep `history` excluded from this test's failure criteria unless the workload deliberately enables replication for no-PK tables.

---

## Key Timestamps

| Event | CommitTs | Relation to Source Snapshot `466904190812160000` |
|---|---:|---|
| DELIVERY/stale customer `(23,2,2)` value | `466904187604828469` | before snapshot |
| DELIVERY/stale customer `(8,9,1)` value | `466904188850012267` | before snapshot |
| PAYMENT customer `(23,2,2)` / district `(2,2)` | `466904190789877761` | before snapshot |
| PAYMENT customer `(8,9,1)` / district `(9,1)` | `466904190789877762` | before snapshot |

The two PAYMENT transactions are below the source snapshot and therefore should be visible at the downstream snapshot selected by the syncpoint mapping.
