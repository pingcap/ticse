# Witness disk pressure

Full checks admission at proposal time, after request rewrites. Its own
current-term entry must be applied. A voter counted toward the Raft quorum
must have matched commit and be outside snapshot state. The local Full must
have persisted commit. A remote Full needs a recent reply. W needs a fresh
response bound to the current term, Region epoch, peer, session and request.

| Default trigger on W | Action |
| --- | --- |
| 85% used, at most 2 GiB free, or 64 MiB since checkpoint | Request a Full memtable flush once per pressure episode. |
| 90% used, at most 2 GiB free, or 64 MiB since checkpoint | Allow a follower GC tick to reclaim the optional checkpointed prefix. |
| 90% used or at most 1 GiB free | Defer new business Append batches on W. Control-only batches and heartbeats continue. |
| Critical disk pressure, 128 MiB since checkpoint or unknown evidence | Exclude W from the write quorum. Return ServerIsBusy if Full voters cannot form quorum alone. |

A missing or stale device sample also defers new business Appends. W never
acknowledges a skipped batch. Raft can retry after relief or install a newer
checkpoint. Critical pressure clears on a fresh normal sample showing real
relief without regressing persistence or truncation. After unknown evidence,
a valid normal sample suffices. Changing the online GC watermark alone cannot
clear pressure. Remaining voters still need current progress and membership.

The async read worker samples the worst Raft device and the per-Region
retained suffix. The GC tick never crosses the durable minimum of the data
checkpoint and ordered control cursor. Parent dependencies, merge, snapshot
installation and temporary leadership pin history. DFS references and
immutable-object collection follow the [existing protocol](witness-immutable-gc.md).

The uncommitted suffix and inflight Append limits constrain one Region.
Sampling is reactive. Concurrent Regions, control writes, WAL rotation and
delayed physical cleanup can consume space between observations. Leave
headroom and monitor the filesystem. Exhausted disks may require expansion
or replacement before recovery can progress. This prototype offers no hard
space guarantee or bounded recovery time.
