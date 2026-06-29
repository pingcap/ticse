# Phase 0 Review: raft-rs Dependency Switch + Compilation Fixes

**Date:** 2025-01-20
**Scope:** `git diff -- '*.rs' '*.toml'` (5 files, +26/-8 lines)

---

## Summary

The changes switch the `raft`/`raft-proto` dependency from the upstream git branch to a local path containing a new `AddWitness` variant on `ConfChangeType`, then add placeholder arms so all exhaustive `match` statements compile.

The core approach is sound, but there are several issues ranging from a blocking local-path dependency to spurious whitespace corruption.

---

## P0 — Must Fix Before Commit

### P0-1: `Cargo.toml` uses hardcoded local path

```toml
raft = { path = "/Users/genius/project/raft-rs" }
raft-proto = { path = "/Users/genius/project/raft-rs/proto" }
```

This is a machine-specific absolute path. It will fail to build for:
- Any other developer
- CI
- Anyone cloning the repo

**Fix:** Either:
1. Use a relative path if the raft-rs checkout lives at a known relative location, or
2. Keep the git patch but point to the fork/branch that contains AddWitness, or
3. Use a `[patch]` override only in a local `.cargo/config.toml` that isn't committed (but then the `AddWitness` variant won't exist for other builders).

At minimum, the committed `Cargo.toml` should not contain `/Users/genius/`.

---

## P1 — Should Fix

### P1-1: Redundant `unreachable!()` arms after early-return guard in `raftstore/src/store/fsm/apply.rs`

```rust
pub fn inc_all(cct: ConfChangeType) {
    if let ConfChangeType::AddWitness = cct {
        return;
    }
    let metrics = match cct {
        ...
        ConfChangeType::AddWitness => unreachable!(),  // dead code
    };
}
```

The early `if let` returns before the match, so `ConfChangeType::AddWitness => unreachable!()` inside the match is **dead code** — it can never be reached. The compiler still requires it for exhaustiveness, but `unreachable!()` is misleading since the guard above is the actual handler.

**Fix:** Replace `unreachable!()` with a simple comment, or better yet, use a wildcard arm:

```rust
let metrics = match cct {
    ConfChangeType::AddNode => &PEER_ADMIN_CMD_COUNTER.add_peer,
    ConfChangeType::RemoveNode => &PEER_ADMIN_CMD_COUNTER.remove_peer,
    ConfChangeType::AddLearnerNode => &PEER_ADMIN_CMD_COUNTER.add_learner,
    // AddWitness is filtered out above.
    _ => unreachable!(),
};
```

Same issue in `inc_success`.

### P1-2: Spurious whitespace corruption in 3 files

The diff introduces **accidental indentation changes** on lines that were not logically modified. These appear to be editor/tab-conversion artifacts:

**`raftstore/src/store/fsm/apply.rs`:**
```diff
-    pub fn inc_all(cct: ConfChangeType) {
+        pub fn inc_all(cct: ConfChangeType) {       // ← extra indent (4→8 spaces)
```

**`rfstore/src/store/apply.rs`:**
```diff
-                    None => unreachable!(),
+                                        None => unreachable!(),  // ← tabs→spaces
```

**`rfstore/src/store/store_fsm.rs`** (3 separate lines):
```diff
-                let end_key = raw_end_key(&region);
+                                let end_key = raw_end_key(&region);  // ← tabs→spaces
...
-                }
+                                }              // ← tabs→spaces
...
-                        }
+                                                }   // ← tabs→spaces
```

These are unrelated lines that should not be in the diff. They pollute the diff, make blame less useful, and may cause `make format` to either fail or reverts these lines.

**Fix:** Revert all whitespace-only changes. Only add the new arms and comments. Run `make format` before committing.

### P1-3: `todo!()` vs `unreachable!()` inconsistency for AddWitness arms

The placeholder arms use two different panic strategies across the codebase:

| File | Strategy |
|------|----------|
| `raftstore/fsm/apply.rs` (metrics) | Early-return guard (safe, no panic) |
| `rfstore/store/apply.rs` | `todo!("AddWitness not supported in Phase 0")` |
| `rfstore/store/store_fsm.rs` | `todo!("AddWitness not supported in Phase 0")` |
| `raftstore/store/util.rs` | Returns string (no panic) |

`todo!()` panics at runtime if an AddWitness confchange ever reaches these code paths. This is acceptable for Phase 0 (no AddWitness should be sent), but the inconsistency with the metrics function (which silently ignores) is surprising — a user could send an AddWitness, get a panic in one place but not another.

**Recommendation:** Pick one strategy. Either:
- All reject with `todo!()`/`unreachable!()` (clear failure), or
- All silently ignore (graceful degradation).

Given that AddWitness is genuinely unsupported, **rejecting early with a clear error** (not a panic) would be the most robust approach — e.g., the conf change validation in `peer.rs` (line ~3770) already has a catch-all that returns `Err`. Relying on that validation to block AddWitness before it reaches apply/store_fsm would be cleaner than `todo!()`.

---

## P2 — Nice to Have

### P2-1: Missing test coverage for `conf_change_type_str(AddWitness)`

`raftstore/src/store/util.rs` now handles `AddWitness` in `conf_change_type_str`, but the existing test `test_conf_change_type_str` (line ~2043) only checks `AddNode` and `RemoveNode`.

**Fix:** Add an assertion for the new variant:
```rust
assert_eq!(
    conf_change_type_str(ConfChangeType::AddWitness),
    STR_CONF_CHANGE_ADDWITNESS
);
```

### P2-2: Consider adding a test that AddWitness confchanges are rejected

Since Phase 0 does not support AddWitness, a test verifying that proposing an AddWitness confchange fails gracefully (rather than panicking) would prevent regressions when the feature is partially implemented in later phases.

---

## P3 — Observations

### P3-1: Other `ConfChangeType` match statements — coverage check

Searched all `ConfChangeType` usages. Confirmed all exhaustive matches are handled:

| Location | Exhaustive? | AddWitness handled? |
|----------|-------------|---------------------|
| `raftstore/fsm/apply.rs` `inc_all`/`inc_success` | ✅ | ✅ (early return + dead arm) |
| `raftstore/store/util.rs` `conf_change_type_str` | ✅ | ✅ (returns string) |
| `rfstore/store/apply.rs` `region_apply_conf_change` | ✅ | ✅ (`(_, AddWitness) => todo!()`) |
| `rfstore/store/store_fsm.rs` conf change handling | ✅ | ✅ (`AddWitness => todo!()`) |
| `rfstore/store/peer.rs` conf change validation | Has wildcard `_` | ✅ (AddWitness falls into catch-all error — correct behavior) |
| `test_pd_client/src/pd.rs` joint confchange sim | Has wildcard `_` | ✅ (AddWitness falls into catch-all — fine for test helper) |

**No missed match statements.** All non-wildcard matches have been updated.

### P3-2: `AddWitness = 3` overlaps with old `AddLearnerNode` value

In the new `eraftpb.proto`, `AddWitness = 3`. In the original raft-rs, `AddLearnerNode = 3`. This is a breaking proto change. If any persisted Raft logs or snapshots contain the old `ConfChangeType` wire values, deserialization could misinterpret old `AddLearnerNode` (3) as `AddWitness` (3).

**Impact:** Only matters if there's an upgrade path from old raft-rs to this new version with existing Raft logs. For a fresh/cloud-native deployment this is likely a non-issue, but worth flagging for the design doc.

---

## Checklist

- [ ] **P0-1:** Fix `Cargo.toml` hardcoded local path
- [ ] **P1-1:** Clean up redundant `unreachable!()` dead arms in metrics
- [ ] **P1-2:** Revert all spurious whitespace changes, run `make format`
- [ ] **P1-3:** Standardize AddWitness placeholder strategy
- [ ] **P2-1:** Add test for `conf_change_type_str(AddWitness)`
- [ ] **P2-2:** Add test that AddWitness is rejected
- [ ] Run `make clippy` before commit