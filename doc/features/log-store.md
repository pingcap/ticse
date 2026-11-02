# Heterogeneous Full / LogOnly Stores

This prototype keeps Full peers on data-capable nodes and LogOnly witness peers
on cheaper nodes without a user data Shard. A LogOnly Store still needs a small
data volume for process-local metadata and bounded logs. A LogOnly Store can
temporarily lead Raft for recovery, but never creates a user Shard or becomes a
Full peer.

## Configuration and metadata

Set the restart-only field on each participating node:

```toml
[raftstore]
store-capability = "full" # or "log-only" on the dedicated Log Store pool
```

The default `legacy` preserves existing deployments that host both peer types.
Explicit modes persist in rfengine under Store-owned peer 0 before registration.
Restart validates the mode and active peer metadata before KV recovery. Once an
explicit mode is persisted, changing it, omitting it, or going back to `legacy`
is rejected even after all Region peers have been removed. Drain and initialize
another Store identity to change node type; never clear a live Store directory.

TiKV generates the reserved Store metadata label `cse-store-capability` with value
`full-v1` or `log-only-v1`. This versioned declaration uses the existing Store
wire format and must match the local mode. It is separate from mutable placement
labels: modifying a label cannot grant a Log Store permission to host Full data.
With namespace GC, also enable the matching immutable DFS recovery protection
on all readers and collectors as described in `witness-immutable-gc.md`; this mode
does not replace that protocol. Use matching [PD draft #11370](https://github.com/tikv/pd/pull/11370) before
enabling automatic scheduling. Older PD
witness policies attempt role conversion and witness-first Full replacement.

Finite physical owner admission requires LogOnly protocol 3 on every retained
member, data learner and participating PD/Scheduling member. Protocol 2 does not
certify this path. Explicit Stores upgrade their durable fixed-role format
before registration. Local format 3 preserves owner-lifetime snapshot-generation
budgets across ACKs and restart; formats 1/2 upgrade without changing the role.
Finish any older-format owner through its ordinary retirement protocol before
upgrading; a retained owner claim blocks this format change.
An older binary rejects the upgraded format before loading peers.
The hardware role label remains `full-v1`/`log-only-v1`, independently of
the software protocol. PD preserves each Store's advertised protocol minimum
across upgrades, label changes and a return to 3F. Upgrade all participants before
activating new W groups; existing-group election and repair still require no PD
version lookup.

## Placement and repair

Configure placement rules for the applicable key range, replacing the old default
rule with a higher-priority override group rather than leaving overlapping
generic replica rules. Use `POST /pd/api/v1/config/placement-rule?partial` with
`group_override=true`; the companion PD document contains a complete example:

| count | role | is_witness | example placement label | required capability |
| --- | --- | --- | --- | --- |
| 2 | voter | false | store-class=full | full-v1 |
| 1 | voter | true | store-class=log | log-only-v1 |

`store-class` is an operator-chosen label. PD also validates Store capability in
placement, member operators and role conversion; capability cannot be changed or
deleted through Store label updates. Full and LogOnly learners retain the same
data capability when promoted to voters.

A failed Full is replaced by a new Full learner on a Full Store. A failed W is
replaced by a new LogOnly learner on a Log Store. Snapshot installation, log
catch-up and normal safe ConfChange complete before retiring the old peer. A
lack of compatible capacity leaves repair pending; it never authorizes changing
an existing W into Full or substituting another W for Full redundancy. Rollback
adds Full peers on data-capable nodes and restores 3F before removing W.

Explicit-mode leaders asynchronously fetch and cache immutable destination
capabilities before proposing member additions/promotions. Unknown declarations
fail closed and retry; existing-group election, replication and recovery transfer
do not consult PD. All participating Stores must explicitly declare their mode.

TiKV independently rejects incompatible peer creation, member changes,
Raft-message targets and snapshot metadata. A snapshot cannot change a running
peer's data capability. The local check remains authoritative during PD outages
or when an older/manual operator submits an incompatible request.

Log Store sizing must still cover complete Raft payloads, fsync, retained logs,
control metadata and recovery bursts. This change does not provide an optimized
minimal server runtime or production CPU/memory/RTO sizing. Existing prototype
limits on witness topology operations and peripheral compatibility still apply.
After a Full has persisted DFS files and the corresponding ChangeSet reaches W,
`ShardMeta.data_sequence` supplies the data checkpoint. W keeps the suffix after
`min(data_sequence, control_applied_index)` for recovery and may retain the older
checkpointed prefix to avoid an unnecessary Full snapshot. The default
`witness-raft-disk-gc-high-watermark = 90` triggers physical truncation of that
optional prefix; it never permits truncation beyond the checkpoint. A recovered
Full can therefore install the shared-DFS snapshot first and replay only the
remaining W suffix. Unknown/stale disk samples retain logs and apply pressure;
a temporary W leader, parent/dependent, merge or snapshot gate still pins them.
Store-wide pressure may remain high after one Region's checkpoint is reclaimed.
Its owner can hand off to another Region only after physical retirement, an
atomically prepaid complete next window and all-copy durable clear. An unavailable
physical sample or insufficient rollover capacity retains the original owner
and its recovery budget while allowing local elections to resume.
The isolated test profile requests a 5 GiB (`5Gi`) data PVC and keeps the Raft
PVC separate. Kubernetes startup accepts a LogOnly data mount with at least
4 GiB visible capacity so filesystem formatting does not reject that request.
This is only a mount sanity floor: a PVC request, reported capacity or successful
startup does not prove a provider-enforced quota, suitable IOPS, peak headroom or
a billable 5 GiB disk SKU. Production sizing must use measured peak usage and the
storage provider's actual minimum volume size.

## Validation

The normal integration test runs actual TiKV nodes with a mock PD and S3 service,
checks declarations, rejection of old in-place conversion and a new Full
learner on remote Log hardware before membership commit, force
restarts W and verifies replicated reads/writes without a local user Shard:

```sh
cargo test --package tests --test cloud_engine --features testexport test_log_store_fixed_capability_survives_restart
```

The cross-repository end-to-end test starts the matching PD binary itself, creates
three Full Stores and two Log Stores with real RPCs and shared mock S3, installs
placement rules and waits for PD to build 2F1W. It fails a Full and then a W,
verifies automatic replacement on compatible spare Stores, restarts the new W
and checks every acknowledged value. It is explicitly ignored in ordinary runs
because upstream PD master without the companion changes is incompatible:

```sh
CSE_LOG_STORE_PD_BINARY=/absolute/path/to/pd-server cargo test --package tests --test cloud_engine --features testexport test_log_store_real_pd_repairs_full_and_witness_failures -- --ignored
```

The existing `witness` integration tests separately cover retained-log repair and
truncated-log snapshot recovery with PD scheduling, metadata and TSO unavailable.
Neither recovery nor typed leader transfer requires PD to convert W or degrade
the Raft configuration. TSO-dependent SQL transactions still require PD.

The legacy `/unsafe_recover/clear` protocol rejects any selection containing a
witness Region before writing a recovery batch. A missing user Shard is normal
for W and must not be interpreted as evidence of isolation. PD's old unsafe
recovery is also unsupported for dedicated Log Store deployments. Ordinary
PD-free recovery of an existing group is separate from those destructive APIs;
new process startup still performs the normal PD Store registration.
