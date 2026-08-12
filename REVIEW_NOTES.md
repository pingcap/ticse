# Shared lock upgrade review notes

This temporary checklist collects shared-lock-upgrade review topics that need more context than an inline review comment can provide. It gives reviewers a short conclusion first, preserves the evidence behind that conclusion, and records the decisions that still need to be made.

<!-- prettier-ignore -->
> [!IMPORTANT]
> This file is a temporary review aid, not permanent product documentation. Before the pull requests merge, close each entry or move the remaining work into a dedicated issue, link that issue from the pull request, and remove this file.

## How to use this checklist

Each entry has a stable review ID and the same internal layout. Adding another review topic does not require changing the structure of existing entries.

- Use the index to find open decisions and their current severity.
- Read the short answer before the detailed event sequence.
- Check the decision boxes only after reviewers agree on the behavior and disposition.
- If follow-up work is needed, create an issue with the scope described by the entry instead of keeping this file after merge.

## Entry index

The classification in this table describes the current review assessment. An entry in this file is not automatically a merge blocker.

| ID | Topic | Scope | Current assessment | Follow-up |
| --- | --- | --- | --- | --- |
| R-001 | A pipelined shared-lock lifecycle request can return before its write is applied | Inherited shared-lock behavior with an upgrade-specific manifestation | Reliability and compatibility concern; no silent incorrect commit path found | Reviewer decision pending; no issue created |

## R-001: Pipelined shared-lock lifecycle requests can return before apply

This entry explains why a client can temporarily record a successful S-to-X upgrade before CSE knows the final write result, why the pending-upgrader wakeup does not prevent that window, and why the current prewrite path still fails closed.

- **Status:** Open for reviewer classification
- **Introduced by upgrade:** No; the response timing predates upgrade support
- **Upgrade-specific behavior:** Yes; a failed conversion leaves the client in X mode while storage can remain in S mode
- **Current severity:** Medium reliability and compatibility concern, plus a lower-severity diagnostic concern
- **Correctness assessment:** No path to a silent incorrect commit was found with the current client-go mutation construction and CSE prewrite checks

### Reviewer decision checklist

Use these checks to turn the technical analysis into an explicit review disposition.

- [ ] Confirm that a successful shared-lock RPC is allowed to mean “proposed and subject to prewrite validation,” rather than “applied.”
- [ ] Confirm that the fail-closed prewrite behavior is sufficient for the current foreign-key-only use of shared locks.
- [ ] Decide whether the late transaction failure rate justifies a follow-up issue for all shared-lock lifecycle writes.
- [ ] If the success contract must mean “applied,” create one issue covering shared acquire, holder addition or refresh, and S-to-X conversion instead of treating upgrade as the only affected operation.
- [ ] Decide whether the upgrade-specific generic prewrite error needs a separate typed-error or retry-policy issue.
- [ ] Before merge, link any resulting issues from the pull request and remove this entry or the whole file.

### Short answer

With server-side pipelined pessimistic locking enabled, `AcquirePessimisticLock` uses `ResponsePolicy::OnProposed`. The scheduler can therefore return a prepared success response before `WriteEvent::Finished` reports whether the write applied. Client-go immediately records the returned lock mode in its local mem-buffer flags.

For an S-to-X upgrade, this means client-go can record X after the conversion proposal while CSE still has S if the conversion later has a determined non-applied result, or if an undetermined result corresponds to a write that did not apply. This observation remains valid even though a different transaction's shared-wrapper shrink does not wake a pending upgrader at `Proposed`.

The inspected path is fail-closed. Client-go includes locally locked keys in prewrite and sets `DO_PESSIMISTIC_CHECK`. If storage still contains the transaction's shared wrapper, an ordinary X-mode mutation is rejected. The transaction can fail later and waste work, but it cannot silently commit the mutation while relying on an upgrade that never applied.

### Terminology boundary

This entry concerns the CSE server setting `pessimistic-txn.pipelined`, which defaults to enabled. It does not concern the distinct client-go or TiDB “pipelined transaction” feature. Rejecting shared locks in a client-side pipelined transaction does not disable server-side pipelined pessimistic-lock responses for an ordinary pessimistic transaction.

The write milestones have different meanings:

- `Proposed` means the Raft write was proposed and is eligible for an early RPC response under the pipelined response policy.
- `Finished(Ok)` is the completion boundary used to confirm the staged lock-state update.
- `Finished(Err)` can be determined, meaning the staged state did not become durable, or undetermined, meaning the callback alone cannot establish whether the old or new state is durable.
- A missing `Finished` event leaves the scheduler without a safe finalization boundary; the current scheduler retains the same-key latch instead of guessing the outcome.

### Trigger conditions

The client and storage state can diverge only when all applicable conditions below hold.

1. Server-side pipelined pessimistic locking is enabled. This is the default in CSE.
2. The operation produces a real pessimistic-lock write and uses `ResponsePolicy::OnProposed`.
3. CSE receives `WriteEvent::Proposed` and returns the prepared success response to client-go.
4. Client-go records the returned shared or exclusive lock mode locally.
5. The write does not later receive a successful applied outcome. The relevant cases are a determined non-applied `Finished` result, an undetermined result whose write did not apply, or a missing `Finished` event.
6. The transaction continues far enough for the temporary state mismatch to affect later work or prewrite.

The S-to-X conversion has two ways to reach these conditions:

- **Upgrade-specific prerequisite:** The shared-lock-upgrade feature is enabled, and client-go requests an exclusive lock for a key that it already records as shared. In the current product scope, TiDB reaches this path through foreign-key processing; `SELECT ... FOR SHARE` is not supported.
- **Sole-holder fast path:** Storage already contains `Shared{U}` for upgrader `U`. The exclusive request directly stages `Shared{U} -> Exclusive{U}`, and that conversion request can return at its own `Proposed` event.
- **Pending-upgrader path:** Storage contains `Shared{U, H}`. `U` waits while another holder remains. A successful wrapper shrink reaches `Finished(Ok)`, the lock waiting queue observes `Shared{U}`, and `U` receives `PessimisticRetry`. The retried exclusive request then stages the actual conversion, and this new request can return at its own `Proposed` event.

The proposal that removes or refreshes holder `H` does not directly grant X to `U`. In particular, its `Proposed` event does not apply `LockStateUpdate` and does not wake the pending upgrader. The early-success window belongs to the subsequent conversion request.

### Upgrade event sequence

The following sequence separates pending-upgrader progress from the actual S-to-X write.

```text
Storage: Shared{U, H}; U requests X
        |
        +-- U becomes the pending upgrader
        |
H changes or removes its shared sub-lock
        |
        +-- Proposed ----------> U remains pending
        |
        `-- Finished(Ok) ------> queue observes Shared{U}
                                  and returns PessimisticRetry to U
                                                   |
                                                   v
U retries the exclusive acquire
        |
        +-- MVCC reads sole-holder Shared{U}
        +-- stages Shared{U} -> Exclusive{U}
        |
        +-- Proposed ----------> RPC returns success
        |                         client-go marks the key X
        |
        `-- Finished
              |
              +-- Ok --------------------> storage and client both have X
              +-- determined failure ----> storage remains S; client has X
              `-- undetermined ----------> storage may be S or X; client has X
```

When storage already contains `Shared{U}`, the sequence starts at “U retries the exclusive acquire.” No pending-upgrader wakeup is involved.

### Possible consequences

The consequences depend on the final storage outcome. The common theme is late validation, not an unguarded commit.

- If `Finished(Ok)` arrives, storage reaches X and the early response causes no state mismatch.
- If the conversion has a determined non-applied result, storage retains `Shared{U}` while client-go has already marked the key X.
- If the conversion result is undetermined and the write did not apply, the same S-versus-X mismatch remains. If the write did apply, storage already has X and the client can continue normally.
- While storage remains in S mode, another exclusive writer is still blocked by `U`'s shared holder. If the retained wrapper is not shrink-only, new shared holders can still join; a shrink-only wrapper rejects new holders but can retain existing ones. Either residual form differs from the X state recorded by client-go.
- The transaction can execute more statements or perform other work after the early success, then fail only during prewrite. This increases wasted work and makes the original proposal failure harder to diagnose.
- The upgrade mismatch currently surfaces as the generic error `use Op::SharedLock to prewrite on a shared lock`, rather than a typed upgrade, retry, or lock-loss error.
- If the write stream never produces `Finished`, the scheduler retains the same-key latch. Later work on that key can stall or time out; the scheduler does not release the latch and pretend that the proposal succeeded.
- With the current end-to-end prewrite invariant, the mismatch does not let the transaction commit an ordinary mutation while storage still has only the shared lock.

### Behavior comparison

The same early-response timing existed before upgrade support, but the state left in storage and the available prewrite recovery differ by lock type.

| Operation | Client state after early `Proposed` success | Storage state if the write did not apply | Prewrite behavior | Observable result |
| --- | --- | --- | --- | --- |
| New S-to-X conversion | Client-go changes the key flag from S to X | The transaction's prior `Shared{U}` wrapper remains | Client-go sends an ordinary `Op::Lock`, `Put`, or `Del` mutation with `DO_PESSIMISTIC_CHECK`. CSE sees the transaction's own shared wrapper and rejects the non-shared mutation. The missing-lock amend branch is not reachable because a lock record is present. | The transaction fails closed at prewrite, usually with the generic shared-mode mismatch error. It can do unnecessary work between lock success and prewrite. |
| Typical shared-lock acquire before upgrade support | Client-go marks the key S | For a new wrapper, no shared wrapper exists. For a holder addition, the wrapper lacks this transaction's sub-lock. | Client-go includes the locked-only key as `Op::SharedLock` and sets `DO_PESSIMISTIC_CHECK`. CSE does not amend a missing shared lock or holder; it returns `PessimisticLockNotFound` in the typical missing-holder case. | The transaction fails closed at prewrite. Because shared protection was absent, a competing writer can commit first, but the transaction that believed it held S cannot then commit successfully. This behavior predates upgrade. |
| Ordinary exclusive pessimistic-lock acquire | Client-go marks the key X | The pessimistic lock can be absent | For a missing lock with `DO_PESSIMISTIC_CHECK`, CSE runs `amend_pessimistic_lock`. It checks rollback records, extra-CF conflicts, and committed writes. If no conflicting record exists and the latest committed write has `commit_ts < start_ts`, prewrite continues as an amended optimistic-style write; otherwise it returns a lock-not-found or conflict error. | The transaction often survives the lost pipelined lock when no conflicting change occurred. If another transaction changed or locked the key, it still fails closed. |

This comparison is why the issue is better described as an inherited **pipelined shared-lock lifecycle reliability gap** than as an upgrade-specific correctness defect. Upgrade adds a new residual state and a less precise error, but it does not introduce the underlying `Proposed`-before-`Finished` contract.

### Why current prewrite remains fail-closed

The safety conclusion depends on the current client-go and CSE behavior together. Reviewers must re-evaluate this conclusion if either side changes these invariants.

1. Client-go keeps every successfully locked key in the transaction mem-buffer, including a locked-only key with no value mutation.
2. The local S or X flag determines whether a locked-only prewrite mutation uses `Op::SharedLock` or ordinary `Op::Lock`.
3. A pessimistically locked key uses `DO_PESSIMISTIC_CHECK` during prewrite.
4. CSE requires an `Op::SharedLock` prewrite to find the transaction's shared holder and refuses to amend a missing shared lock.
5. CSE rejects an ordinary mutation that encounters the same transaction's surviving shared holder.
6. The 2PC committer cannot commit until every required prewrite succeeds.

These checks mean that early success can increase aborts, retries, latency, and diagnostic ambiguity, but the inspected paths do not permit a silent foreign-key or write-isolation violation.

### Implementation evidence

The following locations establish the current behavior and provide starting points for review.

- [`AcquirePessimisticLock` always returns `ResponsePolicy::OnProposed`](src/storage/txn/commands/acquire_pessimistic_lock.rs), while the scheduler subscribes to `Proposed` only when server-side pipelining is active in [`scheduler.rs`](src/storage/txn/scheduler.rs).
- [The sole-holder conversion in `acquire_pessimistic_lock.rs`](src/storage/txn/actions/acquire_pessimistic_lock.rs) stages an ordinary pessimistic lock with shared-lifecycle handling.
- [The lock waiting queue](src/storage/lock_manager/lock_waiting_queue.rs) returns `PessimisticRetry` only after a confirmed holder-set update makes the upgrader the sole holder. An undetermined wrapper update also returns retry without trusting the staged holder set.
- [The prewrite lock checks and `amend_pessimistic_lock`](src/storage/txn/actions/prewrite.rs) show the key difference: ordinary missing pessimistic locks can be amended, missing shared holders cannot, and an ordinary mutation cannot consume a surviving shared holder.
- [The outcome-aware lock-state design](docs/superpowers/specs/2026-08-04-lock-state-update-write-outcome-design.md) defines why `LockStateUpdate` is finalized at `Finished` even when the requester callback was consumed at `Proposed`.
- [The pending-upgrader boundary design](docs/superpowers/specs/2026-08-05-shared-lock-upgrade-deadlock-boundary-design.md) documents the directed retry after a confirmed sole-holder state.
- In client-go, `txnkv/transaction/txn.go` sets the local S flag after an ordinary shared acquire and changes it to X after a successful upgrade response. `txnkv/transaction/2pc.go` retains locked-only keys and selects `Op::SharedLock` or `Op::Lock`; `txnkv/transaction/prewrite.go` selects `DO_PESSIMISTIC_CHECK` for those keys.
- The behavior predates upgrade at CSE commit `175a164cea40`, where `AcquirePessimisticLock` already used `OnProposed` for shared requests and prewrite already rejected a missing shared holder. Client-go commit `aff3e66810a8` already recorded a shared-mode flag immediately after a successful lock response and included that key in prewrite.

### Suggested issue boundaries

If reviewers decide that follow-up work is needed, keep the performance contract and the diagnostic improvement separate unless one implementation naturally resolves both.

- **Shared lifecycle completion contract:** Decide whether shared acquire, holder addition or refresh, wrapper shrink, and S-to-X conversion must respond only after apply. An `OnApplied` policy would reduce late failures but add Raft apply latency to all affected shared-lock operations, not only upgrade.
- **Upgrade failure diagnostics:** Replace the generic prewrite mode-mismatch error with a typed, actionable outcome if late validation remains part of the accepted pipelined contract.
- **Regression coverage:** Add failpoint tests for `Proposed` followed by a determined non-applied `Finished` result for a new shared acquire and a sole-holder S-to-X conversion. Assert the early success, the durable residual state, the exact prewrite error, and the absence of commit.
- **Contract documentation:** State explicitly whether a successful server-side pipelined shared-lock RPC means “proposed” or “applied,” and document that prewrite is the final validation boundary if “proposed” remains acceptable.

<details>
<summary>Template for additional review entries</summary>

Copy this structure when another topic needs durable context during review. Keep the short answer and reviewer decision checklist near the top so reviewers do not have to read the full investigation before acting.

```markdown
## R-XXX: Concise topic

One paragraph explaining why this topic is in the review checklist.

- **Status:** Open, closed, or moved to an issue
- **Introduced by upgrade:** Yes, no, or partially
- **Current severity:** Classification and rationale
- **Correctness assessment:** One-sentence conclusion

### Reviewer decision checklist

One sentence introducing the decisions.

- [ ] Confirm the behavior and assumptions.
- [ ] Decide whether this is a merge blocker, follow-up issue, or accepted behavior.
- [ ] Record and link the final disposition.

### Short answer

State the conclusion before the detailed analysis.

### Trigger conditions

List all conditions required to reproduce the behavior.

### Event sequence

Show only the ordering needed to understand the issue.

### Possible consequences

Separate correctness, availability, compatibility, performance, and diagnostic effects.

### Comparison with existing behavior

Explain whether the behavior is new, inherited, or only changed in shape.

### Implementation evidence

Link the source, tests, specifications, and relevant baseline commits.

### Suggested issue boundaries

Describe the smallest coherent follow-up issues and their tradeoffs.
```

</details>
