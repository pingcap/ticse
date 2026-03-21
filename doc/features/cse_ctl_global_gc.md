# cse-ctl Manual Global GC Command Design

## Background

This branch still uses one cluster-wide GC safepoint for all keyspaces. We did
not have a single `cse-ctl` command for operators to safely trigger one manual
GC round.

The user requirement for the first version is intentionally narrow:

- advance the cluster GC safepoint once,
- take a user-supplied GC lifetime,
- reject values that are not strictly greater than 10 minutes,
- resolve locks before advancing the safepoint,
- wait for the round to finish and log progress periodically,
- stay inside `cse-ctl` and reuse existing PD/store interfaces only, and
- do no follow-up work such as compaction.

The key safety constraint is that updating the GC safepoint before lock cleanup
is unsafe. The implementation therefore follows a strict two-stage order:

1. clean up stale locks across the whole cluster for the target safepoint, then
2. advance the PD GC safepoint once.

## Goals

- Add `cse-ctl global-gc`.
- Compute `target_gc_safe_point = now - gc_lifetime`.
- Require `gc_lifetime > 10m`.
- Clean up stale locks cluster-wide before touching the GC safepoint.
- Explicitly advance the PD GC safepoint once.
- Wait for the cleanup RPC and safepoint update RPC to finish.
- Emit periodic progress logs while those stages are running.

## Non-goals

- Per-keyspace GC.
- Destroy-range execution.
- Major compaction or any other follow-up action.
- Adding new TiKV or PD APIs beyond wiring existing RPCs through current client
  layers.
- Verifying that every store has already compacted old versions away after the
  safepoint advance.

For this command, "finished" means:

- lock cleanup completed successfully for the requested safepoint horizon, and
- PD reports the safepoint at or above the requested value.

If PD returns a smaller safepoint than requested, the command treats that as a
completed but blocked round and returns an error.

## User-facing command

```bash
cse-ctl global-gc --gc-lifetime 24h --config /path/to/tikv.toml
```

Explicit PD/TLS example:

```bash
cse-ctl global-gc \
  --pd http://127.0.0.1:2379 \
  --gc-lifetime 2h \
  --cacert /path/to/ca.pem \
  --cert /path/to/client.pem \
  --key /path/to/client-key.pem
```

### Arguments

- `--config`
  - Optional config file.
- `--pd`
  - Optional PD endpoint override.
- `--cacert`, `--cert`, `--key`
  - Optional TLS overrides.
- `--gc-lifetime`
  - Required.
  - Parsed as `ReadableDuration`.
  - Must be strictly greater than 10 minutes.
- `--progress-interval`
  - Optional.
  - Default: `10s`.
  - Must be greater than zero.

This first version does not expose a separate retry timeout knob. It waits for
the lock-cleanup future and PD safepoint-update future to complete, while
printing progress logs at the configured interval.

## Interfaces used

The implementation stays entirely inside `cse-ctl` and reuses existing client
surfaces:

- existing `cse-ctl` config and TLS loading,
- existing PD client creation helper,
- existing transactional TiKV client,
- `tikv-client.cleanup_locks(.., &target_safepoint, ...)` for cluster-wide
  stale-lock cleanup, and
- PD `UpdateGcSafePoint` RPC through a new `pd_client::PdClient::set_gc_safe_point`
  wrapper.

No new server endpoint is introduced.

## High-level flow

1. Parse CLI arguments and load config/TLS overrides.
2. Validate `gc_lifetime > 10m` and `progress_interval > 0`.
3. Create:
   - a PD client, and
   - a transactional TiKV client.
4. Fetch the current timestamp from the transactional client.
5. Compute the target safepoint as `now - gc_lifetime`, with logical part `0`.
6. Read the current GC safepoint from PD.
7. If the current safepoint is already at or above the target, exit
   successfully as a no-op.
8. Run `cleanup_locks(.., &target_safepoint, ResolveLocksOptions::default())`
   over the full cluster key range.
9. Re-read the GC safepoint from PD after cleanup.
10. If another actor already advanced the safepoint to the target or beyond,
    exit successfully.
11. Call `set_gc_safe_point(target)`.
12. Interpret the PD response:
    - `returned == target`
      - success,
    - `returned > target`
      - success, another actor advanced further,
    - `returned < target`
      - fail, because the advance was blocked by a service safepoint or another
        PD-side constraint.

## Why cluster-wide lock cleanup is enough

All keyspaces currently share the same global GC safepoint in this branch.
Because of that, the first implementation does not need to enumerate keyspaces
individually. Running `cleanup_locks` over the full transactional key range is
the simplest way to satisfy the safety requirement before the global safepoint
is advanced.

This keeps the command smaller and avoids extra keyspace-control-plane
dependencies in `cse-ctl`.

## Progress reporting

Progress reporting is stage-based.

While waiting for either of these long-running futures:

- `cleanup_locks`
- `set_gc_safe_point`

the command logs a periodic structured progress message including:

- stage name,
- elapsed time, and
- target GC safepoint.

The command also prints user-facing summary lines when:

- the target is computed,
- the request is already satisfied,
- lock cleanup finishes, and
- the safepoint advance succeeds or is blocked.

## Failure handling

The command returns an error when:

- `gc_lifetime <= 10m`,
- `progress_interval <= 0`,
- the target safepoint underflows the current physical timestamp,
- the transactional client cannot be created,
- the current timestamp cannot be fetched,
- reading the current GC safepoint fails,
- stale-lock cleanup fails, or
- PD accepts only a safepoint smaller than requested.

The last case is surfaced as a clear blocked result because it most likely
means an existing service safepoint is preventing the requested advance.

## Testing

The implementation is covered by:

- unit tests for argument validation and safepoint calculations in
  `cmd/cse-ctl/src/global_gc.rs`,
- integration tests for the new PD safepoint setter in
  `tests/integrations/pd/test_rpc_client.rs`, and
  `tests/integrations/pd/test_rpc_client_legacy.rs`, and
- test-PD mock support for `UpdateGcSafePoint`, including interaction with
  service safepoints.
