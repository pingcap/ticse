# Flaky CI RCA: `test_shared_lock_logs_survive_compaction_and_restart`

## Failure summary

- Workflow: `Integrations`
- PR: `#5250`
- Failing job attempt: `78820134722`
- Failing test: `tests::cloud_engine_failpoints::cases::test_rfengine::test_shared_lock_logs_survive_compaction_and_restart`
- Tracking issue: `#5260`

The failing CI attempt crashed during restart recovery, before the test could reach its post-restart shared-lock assertions.

## Evidence

- The workflow step runs `cargo nextest run -P ci -p tests --test cloud_engine --test cloud_engine_failpoints --test-threads=4`.
- The failing attempt rebuilds shard `1005` during restart and then panics in `rfstore::store::peer_fsm::PeerMsgHandler::on_prepared_change_set`.
- Recovery tries to prepare a change set whose local SST files are not all present yet, for example:
  - `read_local_file.open:466696540116746240: No such file or directory`
- The panic is emitted from `components/rfstore/src/store/peer_fsm.rs:2598` after `kvengine` returns a read-file failure for the prepared change set.

## Root cause

The test currently restarts the node as soon as it observes that rfengine compaction has started:

1. The test creates shared-lock traffic and commits one holder.
2. It writes more data to trigger rfengine compaction.
3. It waits only for the compaction failpoint counter to increase.
4. It restarts the node immediately.

That wait condition is too weak. The key shard can still be in the middle of the flush/change-set lifecycle when the restart happens:

- new local SST files for the shard have been referenced by shard metadata work,
- but the files are not all durable and available locally yet,
- and the shard can still have tracked `unapplied_pending_files`.

After restart, kvengine recovery replays the prepared change set for shard `1005`, tries to load those referenced local SSTs, and fails because some files are still missing locally. rfstore then panics on that prepare failure.

This is flaky because the race depends on timing. In other runs, the same test passes once the background flush and local file generation finish before the restart.

## Fix

Stabilize the test by waiting for the key shard to reach a durable post-flush state before restarting:

- explicitly flush the key shard's memtable after the compaction-triggering writes,
- wait for that shard's metadata sequence and local SST file set to advance,
- wait until all referenced local SST files exist locally,
- wait until `unapplied_pending_files` is empty.

This keeps the fix localized to the flaky test instead of changing product recovery behavior.

## Validation

- Issue filed: https://github.com/tidbcloud/cloud-storage-engine/issues/5260
- Targeted loop passed 20 consecutive times with:

  `cargo nextest run -P ci -p tests --test cloud_engine_failpoints --test-threads=4 test_shared_lock_logs_survive_compaction_and_restart`

- No additional failure modes were observed during the 20-run stability loop.
