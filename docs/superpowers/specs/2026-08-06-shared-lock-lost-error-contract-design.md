# Typed shared-lock loss error contract

Status: Draft for review

Date: 2026-08-06

This design adds a concrete `SharedLockLost` error across kvproto, Cloud
Storage Engine (CSE), client-go, and TiDB. The error reports that a pending
shared-lock upgrader has deterministically lost its original shared-lock
ownership and did not acquire the requested exclusive lock.

The design separates this confirmed terminal failure from a genuinely
undetermined RPC or commit outcome. client-go preserves `SharedLockLost` as
the transaction's fatal cause, rejects later lock and commit operations, and
keeps rollback available. TiDB returns a dedicated SQL error, rolls back the
current transaction, and keeps the connection open. Unknown outcomes retain
the existing `ErrResultUndetermined` behavior and connection close.

## Context and problem

Shared-lock upgrade occurs in the middle of a pessimistic transaction. The
client already records the key as `HasLockedInShareMode`, and earlier foreign
key checks or other decisions may rely on that ownership.

When a pending upgrader loses its shared sub-lock, CSE currently converts the
internal `PendingUpgraderWakeupKind::SharedLockLost` result into
`MvccErrorInner::PessimisticLockNotFound`. `extract_key_error` has no typed
mapping for that MVCC error, so CSE sends a generic `KeyError.abort`. client-go
cannot distinguish that abort from an unknown upgrade result and stores it in
`twoPhaseCommitter.undeterminedErr`. TiDB consequently reports "execution
result undetermined" and closes the connection.

The current path is fail-closed and therefore safe, but it conflates two
different facts:

- A missing response or uncertain write can leave the remote upgrade outcome
  unknown.
- A confirmed lock-state update can prove that the original shared lock is
  gone and that the pending upgrade did not obtain an exclusive lock.

The second case is deterministic, but the transaction still cannot continue.
Keeping the transaction alive would let it depend on local shared-lock state
and prior checks that no longer have lock protection.

The relevant CSE paths are
[`lock_waiting_queue.rs`](../../../src/storage/lock_manager/lock_waiting_queue.rs),
[`scheduler.rs`](../../../src/storage/txn/scheduler.rs),
[`errors.rs`](../../../src/storage/errors.rs), and
[`mvcc/mod.rs`](../../../src/storage/mvcc/mod.rs). The existing outcome
boundary is defined in the [outcome-aware lock-state update
design](2026-08-04-lock-state-update-write-outcome-design.md).

## Goals

The change makes the confirmed loss path accurate without broadening it into
a generic transaction invalidation framework.

- Add a concrete `SharedLockLost` error to CSE and kvproto.
- Emit the error only from confirmed durable lock state.
- Preserve the typed error through client-go and TiDB.
- Separate client-go's determined fatal state from `undeterminedErr`.
- Return the original fatal cause from later `LockKeys` and `Commit` calls.
- Keep `Rollback` available to clean up other locks.
- Make TiDB roll back the current transaction without closing the connection.
- Keep every unknown-outcome and mixed-version fallback fail-closed.
- Cover API v2 key decoding and key redaction.
- Keep the implementation localized to shared-lock upgrade behavior.

## Non-goals

The change does not establish a general taxonomy for every way a transaction
can become unusable.

- Do not add a public `TransactionInvalidated` protocol error.
- Do not migrate ordinary `PessimisticLockNotFound` paths.
- Do not classify every commit-time failure as `fatalTxnErr`.
- Do not replace `KVTxn.Valid()` with an active, poisoned, and closed state
  machine.
- Do not block snapshot reads or local mem-buffer mutations in client-go.
- Do not infer typed errors from a generic abort string.
- Do not change the outcome-aware handling of undetermined engine writes.
- Do not change `LockUpgradeConflict` semantics.
- Do not change the shared-lock upgrade feature gate or its default.
- Do not add a new RPC, storage format, public metric, or durable state.
- Do not add a brittle TiDB RealTiKV test that forges another session's
  transaction identity.

## Terminology and invariants

The design uses separate terms for a remote fact and a local transaction
policy.

`SharedLockLost` is a concrete remote fact. It means all of the following are
true:

- The request was registered as a pending shared-lock upgrader.
- The transaction held the relevant shared sub-lock when the wait was
  registered.
- A later engine write completed successfully.
- The resulting confirmed lock state no longer contains that transaction as a
  shared holder, or the shared wrapper no longer exists.
- The pending request did not acquire the exclusive lock.

`fatalTxnErr` is client-go state. It records a determined error that happened
while the transaction was still live and that must prevent later lock
acquisition and commit. It does not claim to contain every error that can make
a transaction fail eventually.

`undeterminedErr` retains its existing epistemic meaning. It records an RPC,
primary commit, async commit, 1PC, or lock-upgrade outcome that the client
cannot determine. If any real unknown outcome exists, it takes precedence
over a determined fatal cause.

The primary safety invariants are:

- CSE must not derive `SharedLockLost` from staged or uncertain state.
- client-go must not treat `SharedLockLost` as a deterministic error that
  permits the transaction to continue.
- client-go must not convert `SharedLockLost` into
  `ErrResultUndetermined` on a fully upgraded path.
- TiDB must end the transaction before it returns error 9015 to the SQL
  client.
- Only a genuinely undetermined outcome may use the result-undetermined
  connection-close path.

## Alternatives considered

Three approaches can preserve correctness, but only the concrete typed error
and a dedicated fatal latch meet the semantic goal with a narrow change.

### Concrete error and dedicated fatal latch

The selected approach adds a concrete wire error, an `ErrSharedLockLost`
client type, and a `fatalTxnErr` latch in `twoPhaseCommitter`. TiDB maps the
error to a dedicated SQL code and rolls back the transaction.

This approach preserves the exact cause, keeps the client state change local,
and does not promise a complete transaction-invalidated taxonomy.

### Explicit `KVTxn` lifecycle state machine

An alternative would replace the current valid flag with states such as
`Active`, `Poisoned`, and `Closed`. Every transaction API would then need a
policy for poisoned transactions.

This model is potentially useful as a separate refactor, but it affects reads,
mem-buffer operations, snapshots, commit, rollback, and all client-go
consumers. It is too broad for this error-contract correction.

### Typed error with the existing undetermined latch

The smallest alternative would add `SharedLockLost` to CSE and kvproto but
continue converting it to `ErrResultUndetermined` in client-go.

This remains fail-closed, but TiDB still reports an unknown result and closes
the connection. It is retained only as the mixed-version fallback, not as the
new-version behavior.

## Cross-repository architecture

The feature spans four repositories and their existing feature worktrees.

- kvproto:
  `/home/wenxuan/dev/pingcap/kvproto/.wt/feat/shared-lock-upgrade-next-gen`
- CSE:
  `/home/wenxuan/dev/pingcap/cloud-storage-engine/.wt/feat/shared-lock-upgrade-next-gen`
- client-go:
  `/home/wenxuan/dev/tikv/client-go/.wt/feat/shared-lock-upgrade-next-gen`
- TiDB:
  `/home/wenxuan/dev/pingcap/tidb/.wt/feat/shared-lock-upgrade-next-gen`

The complete new-version flow is:

```text
CSE confirmed holder loss
    -> MvccErrorInner::SharedLockLost
    -> KeyError.shared_lock_lost
    -> client-go ErrSharedLockLost
    -> twoPhaseCommitter.fatalTxnErr
    -> TiDB ErrSharedLockLost (9015)
    -> rollback current transaction
    -> keep the SQL connection open
```

The unknown-outcome flow remains:

```text
missing response or unknown write outcome
    -> client-go ErrResultUndetermined
    -> TiDB terror.ErrResultUndetermined
    -> close the SQL connection
```

## Protocol contract

kvproto adds one concrete message and one `KeyError` field.

```protobuf
message KeyError {
  // Existing fields remain unchanged.
  LockUpgradeConflict lock_upgrade_conflict = 13;
  SharedLockLost shared_lock_lost = 14;
}

message SharedLockLost {
  bytes key = 1;
  uint64 start_ts = 2;
}
```

The message does not include a reason enum. The contract has one stable cause,
and adding a placeholder taxonomy would create an unnecessary public surface.

The fields have these meanings:

- `key` identifies the shared-lock key whose ownership was lost. It is a
  key-bearing response field and requires API v2 decoding and redaction.
- `start_ts` identifies the transaction whose shared ownership was lost.

The message does not include `owner_start_ts` because `start_ts` is the lost
owner. It does not include `for_update_ts` because that timestamp does not
identify shared-lock ownership or change the required client action.

The protocol comments must state that the error is deterministic, the pending
upgrade did not acquire the exclusive lock, and the client must not continue
the transaction. The comments must also state that rollback remains valid.

CSE sets only `shared_lock_lost` for this response. It does not set `abort` as
a second cause. Although `KeyError` is not a protobuf `oneof`, each response
must have one primary error field.

## CSE design

CSE owns the durable-state fact. Its implementation must preserve the current
engine-outcome boundary.

### Internal error

`MvccErrorInner` adds the following variant:

```rust
SharedLockLost {
    start_ts: TimeStamp,
    key: Vec<u8>,
}
```

The error string identifies the start timestamp and uses the existing safe key
logging wrapper. `try_clone`, exhaustive matches, and test error construction
must handle the new variant.

`components/error_code/src/storage.rs` adds a distinct
`SHARED_LOCK_LOST` code. `ErrorCodeExt` maps the new MVCC variant to that code
instead of `PESSIMISTIC_LOCK_NOT_FOUND` or `UNKNOWN`.

### Production point

`PendingUpgraderWakeupKind::SharedLockLost` already captures the queue-level
decision and keeps its name. `finish_pending_upgrader` changes only the final
conversion:

```text
PendingUpgraderWakeupKind::SharedLockLost
    -> MvccErrorInner::SharedLockLost
```

It no longer creates `MvccErrorInner::PessimisticLockNotFound`.

`extract_key_error` adds a typed mapping that copies the key and start
timestamp into `kvrpcpb::SharedLockLost` and sets
`KeyError.shared_lock_lost`.

### Confirmed-state boundary

`scheduler.on_lock_state_updates_finished` remains the only completion
boundary for these lock-state decisions:

```text
EngineResult::Ok
    -> apply_lock_state_updates

EngineResult::Err(Undetermined)
    -> retry_pending_upgraders

EngineResult::Err(Determined)
    -> discard staged lock updates
```

`apply_lock_state_updates` can return `SharedLockLost` when a `Deleted` update
removes the wrapper or a `Present` update proves that the pending transaction
is no longer a shared holder.

`retry_pending_upgraders` must continue to ignore staged holder state and
return only `PessimisticRetry`. It must never return `SharedLockLost` or
`PessimisticLockNotFound`.

### Excluded CSE paths

CSE must not emit the new error for the following conditions:

- A write result is undetermined.
- A staged update has not reached the engine completion boundary.
- A pending upgrader times out or its context is canceled.
- A queue token is missing or has already been consumed.
- An ordinary pessimistic prewrite or commit cannot find a lock.
- An initial request lacks proof that it previously held the shared lock.
- A helper can only guess the remote state.

All ordinary `PessimisticLockNotFound` behavior remains unchanged.

## client-go design

client-go preserves the concrete error and records a separate terminal state.
It does not infer the new type from legacy text.

### Typed error extraction

The public error package adds:

```go
// ErrSharedLockLost wraps *kvrpcpb.SharedLockLost.
type ErrSharedLockLost struct {
    *kvrpcpb.SharedLockLost
}

func (e *ErrSharedLockLost) Error() string {
    return fmt.Sprintf("shared lock lost { %s }", e.String())
}
```

`ExtractKeyErr` recognizes `keyErr.SharedLockLost` before any error category
that can let the caller continue. The defensive extraction order starts with
the terminal error:

```text
SharedLockLost
Conflict
LockUpgradeConflict
Retryable
AssertionFailed
Abort
other existing fields
unexpected KeyError
```

Normal CSE responses set one primary field. The priority only ensures that a
malformed response containing both a terminal and a retryable cause remains
fail-closed.

The design adds no separate `IsErrSharedLockLost` helper. TiDB can use
`errors.As` on the exported type, matching nearby typed-error patterns.

### Fatal transaction latch

`twoPhaseCommitter.mu` adds one field:

```go
mu struct {
    sync.RWMutex
    undeterminedErr error
    fatalTxnErr     error
    committed       bool
}
```

`fatalTxnErr` has the following rules:

- Accept only a non-nil determined error.
- Preserve the first cause and never overwrite it.
- Never clear the value while the transaction remains live.
- Store the original wrapped `ErrSharedLockLost`, not a generic sentinel.
- Apply only to mid-transaction failures that require a persistent API gate.

The first version sets `fatalTxnErr` only for `ErrSharedLockLost`.

### Upgrade error classification

The upgrade error path recognizes the terminal cause before it calls
`isLockUpgradeResultUndetermined`:

```go
if isUpgrade {
    var sharedLockLost *tikverr.ErrSharedLockLost
    if errors.As(err, &sharedLockLost) {
        txn.committer.setFatalTxnErr(err)
        return 0, err
    }

    if isLockUpgradeResultUndetermined(err) {
        txn.committer.setUndeterminedErr(err)
        return 0, errors.WithStack(tikverr.ErrResultUndetermined)
    }

    return 0, err
}
```

The implementation must not add `ErrSharedLockLost` to a deterministic
whitelist that permits the transaction to continue. The result is determined,
but the original shared lock is not trustworthy.

### API gates

Later `LockKeys` and `Commit` calls return the stored fatal cause without
sending a new lock, prewrite, or commit RPC.

`LockKeys` checks both states under the existing synchronization boundary. If
an impossible state contains both errors, `undeterminedErr` takes precedence
because a real unknown outcome still requires the stronger upper-layer
response.

`Commit` reads both latches under the committer mutex before installing its
normal deferred `txn.close()`:

- If `undeterminedErr` is nil and `fatalTxnErr` is non-nil, `Commit` returns
  the fatal cause immediately. It does not close the transaction or send an
  RPC, so `Rollback` remains available.
- If `undeterminedErr` is non-nil, including the defensive both-set case,
  `Commit` does not take the fatal early return. It installs the normal close
  defer and reaches the existing undetermined-state guard, which returns
  `ErrResultUndetermined` before any prewrite or commit RPC.
- If both latches are nil, the existing commit path is unchanged.

This ordering lets a direct client-go caller perform this sequence:

```text
upgrade returns ErrSharedLockLost
    -> Commit returns the same fatal cause without an RPC
    -> Rollback remains available and closes the transaction
```

The undetermined branch closes the transaction exactly as it does today. The
design does not make a transaction with an unknown primary commit outcome
rollbackable after a commit attempt.

### Rollback and local flags

`Rollback` does not check `fatalTxnErr` or `undeterminedErr`. It keeps its
existing best-effort pessimistic-lock cleanup behavior and then closes the
transaction.

The first `SharedLockLost` response does not clear
`HasLockedInShareMode`, mark the key exclusive, or remove it from the local
locked-key collection. The local collection records keys that may still need
cleanup. A missing lock on one key does not prove that every other lock is
gone.

The fatal latch, rather than local flag rewriting, prevents a commit from
depending on stale ownership.

### Scope of the client gate

The change does not gate snapshot reads, `Get`, `BatchGet`, or local mem-buffer
mutations. Those operations cannot make the poisoned transaction commit, and
TiDB rolls back as soon as it receives the first typed error.

Blocking every transaction operation would require the broader lifecycle state
machine that this design rejects. The minimal correctness boundary is no new
pessimistic lock and no commit.

### API v2 and redaction

`SharedLockLost.Key` requires symmetric API v2 response decoding and
table-driven codec coverage.

`RedactKeyErrIfNecessary` must redact `SharedLockLost.Key`. The same change
also closes an existing shared-lock upgrade gap by redacting
`LockUpgradeConflict.Key`, which already has API v2 decoding but lacks a
redaction branch on the current feature branch.

No error path may log or expose an unprocessed raw key when redaction is
enabled.

## TiDB design

TiDB maps the typed cause to a dedicated standard error and ends the current
transaction. It does not reinterpret the storage fact as a deadlock.

### SQL error

TiDB adds the next available TiKV/CSE error code:

```go
ErrSharedLockLost = 9015
```

`pkg/errno/errname.go` defines a message with this meaning:

```text
Shared lock was lost during lock upgrade; transaction cannot continue,
txnStartTS=%d, key=%s
```

The error says "cannot continue" rather than "has been rolled back" because
lower layers can construct it before session cleanup runs.

`pkg/kv/error.go` defines `kv.ErrSharedLockLost` with `ClassTiKV`. The driver
maps `*tikverr.ErrSharedLockLost` to that error, preserves the stack, includes
the start timestamp, and formats the key through existing safe TiDB helpers.

The result must not equal any of the following errors:

- `kv.ErrTxnRetryable`
- `kv.ErrWriteConflict`
- a retryable or non-retryable deadlock
- `terror.ErrResultUndetermined`

### Statement handling

The error reaches the existing pessimistic lock-error hook as a non-retryable
statement error. It does not trigger write-conflict retry, retryable-deadlock
retry, RC check retry, or transaction auto retry.

`LockUpgradeConflict` keeps its existing non-retryable deadlock mapping. The
new error does not reuse that mapping because confirmed ownership loss is not
an upgrade-upgrade deadlock.

### Automatic transaction rollback

`autoCommitAfterStmt` extends its transaction cleanup predicate. A local
helper can express the exact policy:

```go
func shouldRollbackTxnOnError(txn kv.Transaction, err error) bool {
    if !txn.Valid() {
        return false
    }
    if kv.ErrSharedLockLost.Equal(err) {
        return true
    }
    return txn.IsPessimistic() && exeerrors.ErrDeadlock.Equal(err)
}
```

`ErrSharedLockLost` does not require a second `IsPessimistic` check. The
protocol can only produce it for a shared-lock upgrade, but a defensive mode
mismatch must still roll back rather than leave TiDB in a transaction whose
client object is already fatal.

The rollback runs before TiDB returns error 9015 to the SQL client. It cleans
remaining pessimistic and shared locks, clears `SessionVars.InTxn`, notifies
the transaction manager, and records the abort duration through the existing
path.

### Connection behavior

The mapped error is not `terror.ErrResultUndetermined`, so
`pkg/server/conn.go` does not enter its connection-close branch. TiDB sends SQL
error 9015 and continues the command loop.

The user can run the next statement outside the failed transaction or start a
new transaction on the same connection.

No `conn.go` special case is required. Accurate lower-layer mapping is
sufficient.

### Observability

The existing logging and error counters provide enough classification without
a new public metric.

- CSE reports `SHARED_LOCK_LOST` rather than a not-found or unknown code.
- client-go retains the typed cause and structured fields.
- TiDB reports SQL error 9015.
- TiDB's rollback log records the shared-lock-loss reason and transaction start
  timestamp.
- Existing execution-error accounting can classify error 9015.
- `DisconnectErrorUndetermined` does not increase for this path.

## Error and outcome matrix

Every upgrade outcome keeps one explicit client and TiDB policy.

| CSE result | Remote state | Original S lock | client-go | TiDB |
| --- | --- | --- | --- | --- |
| Upgrade succeeds | Determined | Replaced by X | Promote local flags | Continue statement |
| `PessimisticRetry` | Retry required | No loss assertion | Return retry cause | Existing statement retry |
| `LockUpgradeConflict` | Determined failure | Still trustworthy | Return typed conflict | Roll back as non-retryable deadlock |
| Safe validation error | Determined failure | Still trustworthy | Return original error | Existing handling |
| `SharedLockLost` | Determined failure | Confirmed lost | Set `fatalTxnErr` | Error 9015 and rollback |
| Missing response or RPC error | Unknown | Unknown | Set `undeterminedErr` | Result-undetermined and disconnect |
| Legacy not-found abort | Client cannot prove | Client cannot prove | Unknown fallback | Result-undetermined and disconnect |

The client must not parse a generic abort string containing
`PessimisticLockNotFound`. Debug formatting is not a stable protocol, and the
same text can originate from ordinary lock paths. Only the typed field can
enter the determined fatal path.

## Compatibility and rollout

TiDB and client-go are compiled together, so the practical runtime boundary is
between a TiDB binary and a CSE server.

### New CSE with new TiDB

The fully upgraded path returns typed `SharedLockLost`, stores the fatal cause,
rolls back the transaction, returns SQL error 9015, and keeps the connection
open.

### Old CSE with new TiDB

The old server returns a generic `abort(PessimisticLockNotFound)`. The new
client does not parse that string, so it retains the existing
`ErrResultUndetermined` fallback. TiDB closes the connection.

The behavior remains safe but does not gain precise observability until CSE is
upgraded.

### New CSE with old TiDB

The old generated proto does not recognize field 14. Its client reaches an
unknown or unexpected `KeyError`, which is outside the safe upgrade whitelist.
The old path returns `ErrResultUndetermined` and closes the connection.

The transaction cannot continue or commit.

### Old CSE with old TiDB

The existing behavior remains unchanged.

### Merge and dependency order

The repository changes follow this order:

1. Merge the kvproto schema and generated Go code.
2. Update CSE to emit the new typed field.
3. Update client-go to extract the error and enforce the fatal latch.
4. Update TiDB to consume the client error and roll back the transaction.

The feature worktrees already use local `Cargo.toml` patching and `go.work`
entries for development. Implementation must use those worktrees and must not
edit a main checkout by mistake.

The existing `tidb_enable_shared_lock_upgrade` gate remains off by default and
does not gain a second error-specific gate.

## Performance and resource impact

The success path gains only checks for an additional nil error field and an
additional pointer-sized field in `twoPhaseCommitter`. The CSE success path for
ordinary locks is unchanged.

`SharedLockLost` is a rare error path. It allocates the typed protobuf and
error wrapper only when confirmed ownership loss occurs. The design adds no
RPC, engine read-back, lock-table scan, durable write, or hot-path collection.

No benchmark or dedicated performance metric is required. Final review must
confirm that no new key clone or formatting work occurs before the error path
is selected.

## Testing strategy

The test plan proves each layer independently and preserves explicit negative
coverage for uncertainty.

### kvproto validation

Regenerate and compile the protocol bindings. Verify that field 14 and the two
message fields exist, old field numbers remain unchanged, and both protobuf
backends compile.

Run:

```bash
make proto-fmt-check
make go
make rust
```

### CSE unit tests

Add `test_extract_key_error_shared_lock_lost` in `src/storage/errors.rs`. It
constructs the MVCC error and asserts that only `KeyError.shared_lock_lost` is
set with the expected key and start timestamp. It also asserts that the source
error reports `SHARED_LOCK_LOST` through `ErrorCodeExt`.

Replace the pending-wrapper-deletion test's not-found expectation with
`SharedLockLost` and rename it to
`test_pending_upgrader_reports_shared_lock_lost_on_wrapper_delete`. Add
`test_pending_upgrader_reports_shared_lock_lost_on_holder_removal` for
confirmed `Present({H})` state when pending upgrader `U`'s previous confirmed
holder set was `{U, H}`. Add
`test_pending_upgrader_reports_shared_lock_lost_on_non_shared_replacement` for
the non-shared replacement case.

Cover the complete queue decision matrix:

- `SharedLock {U, H}` keeps the pending upgrader waiting.
- `SharedLock {U}` returns `PessimisticRetry`.
- `SharedLock {H}` returns `SharedLockLost` for U.
- A non-shared replacement returns `SharedLockLost`.
- `Deleted` returns `SharedLockLost`.

Retain and strengthen the existing undetermined tests. They must explicitly
assert `PessimisticRetry` and exclude both `SharedLockLost` and
`PessimisticLockNotFound`.

### CSE integration test

Add one production-reachable confirmed-removal test named
`test_confirmed_holder_removal_returns_shared_lock_lost`:

1. Acquire shared locks for U and H.
2. Put U's upgrade into pending wait.
3. Remove U's shared sub-lock through U's raw pessimistic rollback.
4. Wait for the successful durable write.
5. Assert that the upgrade response contains
   `KeyError.shared_lock_lost { start_ts: U, key }`.
6. Assert that it contains no generic abort.
7. Assert that H remains a durable shared holder.
8. Assert that the pending wait entry is gone.

If the test uses a global failpoint for synchronization, place it in
`tests/cloud_engine_failpoints`. If existing wait-entry observation provides
deterministic synchronization without a failpoint, place it in the ordinary
cloud-engine transaction suite.

Keep `test_undetermined_holder_removal_retries_pending_upgrader` as the direct
negative counterpart. A successful removal returns `SharedLockLost`; an
undetermined result returns only `PessimisticRetry`.

### client-go error and codec tests

Add `TestExtractKeyErrSharedLockLost` for an actual
`KeyError{SharedLockLost: ...}`. Assert the typed error and its fields, and
exclude retryable, write-conflict, deadlock, and result-undetermined types. In
the same test, construct a malformed `KeyError` containing both
`shared_lock_lost` and a retryable cause and assert that the terminal typed
error wins.

Add a `SharedLockLost` case to `TestCodecV2` for API v2 response decoding. Add
`TestRedactKeyErrSharedLockLostAndUpgradeConflict` for both
`SharedLockLost.Key` and the currently uncovered `LockUpgradeConflict.Key`,
with redaction enabled and disabled.

### client-go fatal transaction tests

Use the existing recorder transaction helper to return the typed wire error
for an upgrade key. Assert all of the following behavior:

- The first call returns `ErrSharedLockLost`.
- `IsErrorUndetermined` returns false.
- `HasLockedInShareMode` remains set.
- No exclusive local flag is installed.
- A later `LockKeys` returns the stored typed cause and sends no RPC.
- `Commit` returns the stored typed cause and sends no RPC.
- `Rollback` remains available after the rejected commit, sends cleanup for
  locally recorded lock keys, and closes the transaction.

Add a defensive latch-priority case that seeds both states directly. Assert
that `LockKeys` and `Commit` return `ErrResultUndetermined`, send no RPC, and
that the rejected commit closes the transaction as it does today. This case
does not create a production path that sets both latches.

Keep the existing missing-response test and assert that it still returns
`ErrResultUndetermined` rather than `ErrSharedLockLost`.

Add a legacy compatibility regression with
`KeyError.abort = "...PessimisticLockNotFound..."`. Assert that client-go does
not parse the string and continues to use the result-undetermined fallback.
Also cover an empty or unexpected `KeyError` as an unknown-field analogue.

### TiDB driver and errno tests

Register `kv.ErrSharedLockLost` in the existing standard-error test. Assert SQL
code 9015 and a non-unknown MySQL code.

Add `TestSharedLockLostErrorMapping` with a stack-wrapped client-go typed
error. Assert the start timestamp and safely formatted key, and exclude
write-conflict, retryable, deadlock, and result-undetermined equality.

### TiDB session tests

Add `TestSharedLockLostRollsBackTransaction`. Exercise post-statement handling
with an active explicit transaction and `kv.ErrSharedLockLost`. Assert that
TiDB returns the same error, calls `RollbackTxn`, clears `InTxn`, invalidates
the transaction, notifies transaction end, and records abort duration through
the existing path.

Cover the defensive non-pessimistic-mode mismatch and assert that the typed
terminal error still rolls back. Keep existing deadlock rollback tests passing.

A network-level connection test is not required. The driver test proves that
the error is not `terror.ErrResultUndetermined`, and the session test proves
that rollback occurs before the error returns. `conn.go` has no other matching
disconnect branch.

### TiDB RealTiKV scope

Do not add a new SQL RealTiKV scenario for this internal race. A single SQL
connection cannot issue rollback while its upgrade statement is blocked, and
forging another transaction's start timestamp would make the test brittle.

Existing RealTiKV tests continue to cover upgrade success, waiting for the
last holder, second-upgrader deadlock behavior, and foreign key cases. The CSE
integration, client recorder, and TiDB session tests provide the required
composed proof for confirmed ownership loss.

## Verification

Run only targeted tests during implementation and do not run concurrent Cargo
commands.

For CSE, run the focused unit and integration tests, followed by the required
format and lint checks:

```bash
cargo test --package tikv --lib test_extract_key_error_shared_lock_lost \
  --features testexport
cargo test --package tikv --lib \
  test_pending_upgrader_reports_shared_lock_lost \
  --features testexport
cargo test --package tikv --lib \
  lock_waiting_queue::tests::test_undetermined \
  --features testexport
cargo test --package tests --test cloud_engine --features testexport \
  test_confirmed_holder_removal_returns_shared_lock_lost
cargo test --package tests --test cloud_engine_failpoints \
  --features testexport \
  test_undetermined_holder_removal_retries_pending_upgrader
make format
make clippy
```

If deterministic synchronization requires a global failpoint, place the test
in the failpoint suite and replace only its integration command with:

```bash
cargo test --package tests --test cloud_engine_failpoints \
  --features testexport \
  test_confirmed_holder_removal_returns_shared_lock_lost
```

For client-go, run:

```bash
go test ./error -run '^TestExtractKeyErrSharedLockLost$'
go test ./util/redact \
  -run '^TestRedactKeyErrSharedLockLostAndUpgradeConflict$'
go test ./internal/apicodec -run '^TestCodecV2$'
go test ./txnkv/transaction -run '^TestSharedLockUpgrade$'
```

For TiDB, use the repository's targeted test and Ready verification rules. The
expected minimum is:

```bash
make bazel_prepare
make failpoint-enable
go test ./pkg/kv -run '^TestError$'
go test ./pkg/store/driver/txn -run '^TestSharedLockLostErrorMapping$'
go test ./pkg/session -run '^TestSharedLockLostRollsBackTransaction$'
make failpoint-disable
make lint
```

`make bazel_prepare` is required if the final diff adds a top-level Go test,
changes imports, or changes Bazel metadata. Preserve unrelated user changes in
all worktrees, including existing `go.work.sum`, `BUILD.bazel`, and untracked
design and plan files.

## Acceptance criteria

The implementation is complete when all of these properties hold:

- kvproto defines `KeyError.shared_lock_lost = 14` and `SharedLockLost` with
  `key` and `start_ts`.
- CSE emits the typed error only after a confirmed successful lock-state write.
- An undetermined engine write never produces `SharedLockLost`.
- Ordinary `PessimisticLockNotFound` behavior remains unchanged.
- CSE reports the distinct `SHARED_LOCK_LOST` diagnostic code.
- client-go returns `ErrSharedLockLost` for the first typed response.
- client-go does not mark that response result-undetermined.
- client-go preserves the first fatal cause.
- Later `LockKeys` and `Commit` send no RPC and return the fatal cause.
- A rejected fatal-state commit does not consume rollback capability.
- `Rollback` cleans remaining locks and closes the transaction.
- The local shared-lock flag remains set until rollback or transaction close.
- Legacy generic aborts and unknown fields remain fail-closed.
- No code parses a `PessimisticLockNotFound` error string.
- TiDB returns `ErrSharedLockLost` with SQL code 9015.
- TiDB does not retry the statement or map the error to deadlock.
- TiDB rolls back the current transaction before returning the error.
- TiDB keeps the SQL connection open.
- Genuine result-undetermined errors retain the existing disconnect behavior.
- API v2 decoding handles `SharedLockLost.Key`.
- Redaction handles both `SharedLockLost.Key` and
  `LockUpgradeConflict.Key`.
- The shared-lock upgrade feature gate and default remain unchanged.
- No generic `TransactionInvalidated` contract is introduced.
- No unrelated fatal errors are migrated into `fatalTxnErr`.
- The change adds no hot-path RPC, engine read, durable write, or public metric.
- Targeted tests, formatting, linting, and `git diff --check` pass in every
  modified repository.

## Next steps

After this specification is approved, create a cross-repository implementation
plan with exact file edits, dependency order, test-first steps, and sequential
verification commands. Do not modify implementation code before that plan is
reviewed.
