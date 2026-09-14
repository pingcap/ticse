# Memory control prototype

This standalone experiment implements the ordinary-request flow in the memory
control design: context → admission → reservation and owner → queue/execution/
cache/reader/send → final release. It also exercises pressure feedback and
separate control, reclaim and simulated commit capacity.

```mermaid
flowchart LR
    C[Context: keyspace / shared / staging] --> A[Admission: O, G, L and pressure]
    A --> R[Reservation before allocation]
    R --> B[Real buffer + owning reservation]
    B --> Q[Queue / execution / cache / reader / send]
    Q --> D[Last backing owner releases]
    D --> F[Free payload, update trace, refund bytes]
    B -->|Growth: charge old + new| A
    B -.-> T[MemoryTrace + independent live allocation records]
    P[Injected pressure] --> A
    X[Control / reclaim / commit reserves] --> R
```

M is the fixed total managed payload budget; O is its ordinary partition.
G protects each active keyspace's minimum capacity, and L caps its ordinary use.
The remaining partitions fund control, reclaim and simulated commit work.

It builds on PR #6261. The existing `tikv_util::memory_budget::MemoryBudget`
provides the fixed total hard ledger; one outer lock serializes experimental
policy checks, changes and underlying reservations. Experimental account and
pool attribution is kept in that policy layer. The backing ledger's
unclassified account is just an implementation detail, not a Shared-account
exception. The only library API addition is a reservation `split` that preserves
the existing total charge. Server and Worker admission behavior is unchanged.

## Run

Run from the repository root with its configured toolchain:

```bash
cargo run -p tikv_util --example memory_control_lab --features tikv_alloc/jemalloc -- --scenario all --output /tmp/memory-control-all.jsonl
```

All assertions must pass, the process must exit with status zero, and the last
record must have `"event":"passed"`. A failed assertion produces a `failed`
record and a nonzero exit. The example needs no TiKV cluster, Worker, S3, network
listener or credentials. Its first build still compiles `tikv_util` dependencies.

Run one deterministic scenario at a time:

```bash
cargo run -p tikv_util --example memory_control_lab --features tikv_alloc/jemalloc -- --scenario lifecycle
cargo run -p tikv_util --example memory_control_lab --features tikv_alloc/jemalloc -- --scenario guarantees
cargo run -p tikv_util --example memory_control_lab --features tikv_alloc/jemalloc -- --scenario pressure
cargo run -p tikv_util --example memory_control_lab --features tikv_alloc/jemalloc -- --scenario reserves
```

| Scenario | What it checks |
| --- | --- |
| `lifecycle` | Real input allocation and growth; queue admission; source/result overlap; unused reservation and split; trace reclassification; cache eviction and request completion while reader/send references still pin the allocation. |
| `guarantees` | An active tenant's unused G stays protected; another tenant can use its own G when ordinary commitments are full; activation fails without capacity; surviving objects keep the account active; staging transfers without charging the total twice. |
| `pressure` | High pressure blocks activation/above-G growth; critical pressure blocks ordinary growth even below G; control allocation still works; recovery needs a stable interval; lowering O/L preserves existing overage until actual release. |
| `reserves` | Ordinary requests cannot borrow reserves; reclaim obtains real temporary storage while O is full and then frees a cached object; a simulated committed unit retains debt after execution, leaves another complete window available and transfers existing debt to ordinary capacity only when it fits. |
| `mixed` | Concurrent seeded input/file producers, bounded queues, conversions, retained readers, output buffers, cancellation and injected pressure cycles. |

Run a longer mixed workload:

```bash
cargo run --release -p tikv_util --example memory_control_lab --features tikv_alloc/jemalloc -- --scenario mixed --workers 8 --iterations 10000 --seed 42 --delay-ms 1 --ordinary-mib 8 --guarantee-mib 1 --tenant-limit-mib 6 --output /tmp/memory-control-stress.jsonl
```

Iterations are **per worker**. Workers share two keyspaces; one worker uses one
keyspace. Each worker's queue is limited to eight items / 2 MiB of slice lengths,
with separately bounded cache, reader and send references. Buffers contain actual
written bytes, not just reserved address space. A seed fixes each worker's
operation choices, not the operating system's interleaving.

The size flags apply only to `mixed`. It uses fixed reserves of 64 KiB control,
2 MiB reclaim and 2 MiB commit, with a 512 KiB commit window. M is their sum plus
the initial O. G is not lent out. Choose G/L/O so `G <= L <= O` and all initially
active guarantees fit O. Lowering G to zero permits a useful comparison with
fixed-L-only policy; it does not disable pressure checks or owner accounting.

The sampler injects a repeating sequence of normal/high/critical/recovery
signals every 50 ms; this is **not** an automatic RSS governor. Very short mixed
runs may end before traversing every pressure state. The deterministic pressure
scenario always checks the transition boundaries. Set `--delay-ms 0` to remove
deliberate consumer delays; use release builds for timing comparisons.

## Test

```bash
cargo test -p tikv_util --lib memory_budget::tests -- --nocapture
cargo test -p tikv_util --example memory_control_lab --features tikv_alloc/jemalloc -- --nocapture
cargo test -p cloud_worker --lib coprocessor_input::tests -- --nocapture
```

The example includes deterministic rule tests, real allocation/owner tests,
two fixed-seed model sequences and executable scenario tests. The model predicts
admission from its own reservation list using wider arithmetic before invoking
the implementation. It does not use implementation counters as its expected
answer. Allocation failure injection is local to one observer, not a global
failpoint. Tests for the unchanged Worker input path remain a regression check.
A deliberate early-refund negative test checks that the independent live-backing
validator actually detects an object outliving its reservation.

## Read the results

Output is JSON Lines. `snapshot` records contain:

- `budget`: ordinary actual reservations and commitments including unused G;
  control/reclaim/commit use; retained commit debt; active accounts and leases;
  pressure state; the underlying PR ledger's total.
- `objects`: unique allocation IDs and actual capacities, live/peak live bytes,
  category trace values, and current account/pool attribution.
- `rss_bytes` and `allocator`: whole-process measurements. Explicitly enabling
  `tikv_alloc/jemalloc` makes allocator statistics available; without it the
  allocator field may be null.

Only `quiescent:true` records compare ledger/trace/live values as synchronized
invariants. Running mixed samples come from separate snapshots and may describe
different instants. Their transient differences are not proof of an accounting
error. Final quiescent checks require all payloads, reservations and unused G to
return to zero. Fixed M remains a hard upper bound; after O/L shrink, existing
ordinary commitments may temporarily exceed their **new** limits.

Reserved and live overlap; unused G is part of ordinary commitment, not another
allocation. Do not add these views together. RSS and allocator resident memory
include runtime, observer metadata and retained allocator pages; neither must
equal the ledger nor immediately drop after payload release. Observer metadata
is limited to eight categories and 4096 live/pending allocation records and is
outside the managed payload budget.

`workload_result` reports admitted allocations, completed sends, cancelled
queues, rejection reasons, operation throughput and operation p50/p99 upper
bounds from fixed-size logarithmic histograms. The histograms do not grow with
run length. Those latencies include the synthetic operation's copying and
tracking, exclude its deliberate delay, and are **not SQL latency**. Compare rejection rates and
completed work alongside throughput. The mixed workload does not provide an
untracked baseline or production performance benchmark.

Mixed-workload growth is optional: a rejected growth can retain the original,
smaller input. A rejected conversion drops that attempt's input. Neither path
waits indefinitely for ordinary capacity while retaining a large working set.
Report failures cancel the workload, join its threads and release owned buffers
before returning an error.

## CSE #5402: isolated baseline and controlled comparison

This optional scenario abstracts the cache/reader ownership gap documented in
[CSE #5402](https://github.com/tidbcloud/cloud-storage-engine/issues/5402).
Meta cache weight covers cached objects only. The old segment permit belongs to
the cache entry: eviction refunds it while readers can retain the shared Bytes.
Both kinds of backing are actually allocated and written. Cache hits share
backing without copying it. A finite reader count bounds concurrency but can
still permit more live bytes than the process memory limit.

The plan is synthetic and scaled, not a replay of the original TPCC/full-scan
SQL, file distribution or production cache policy. It uses FIFO cache churn,
12 MiB meta / 4 MiB segment payloads, 96 / 32 MiB caches, a 64 MiB old segment
permit budget, and at most 64 active readers. Eight warm requests complete first;
then a fixed plan offers 20 requests/s with eight-second reader lifetimes and
25% cache-hit opportunities. File loads run sequentially in an event loop;
reader lifetimes overlap. Arrival times are independent of request completion,
and the log records actual arrival lateness.

Baseline mode allocates ordinary `Vec`/`Bytes`. It constructs no prototype
controller, context, observer, trace or backing reservation, and has no unified
payload budget. Both modes retain the old segment limit using a semaphore,
whose permit belongs to the cache entry and is refunded on eviction. At event
boundaries, the same read-only sampling code sums distinct buffers held by
caches and readers in both modes, independently of admission. This baseline is
excluded from `--scenario all`.

Build the executable, generate a reusable plan, then run one isolated attempt:

```bash
cargo build -p tikv_util --example memory_control_lab --features tikv_alloc/jemalloc
target/debug/examples/memory_control_lab --scenario case-5402-plan --case-plan /tmp/case-5402-plan.json
sudo python3 components/tikv_util/examples/memory_control_lab/run_case_5402.py --binary "$PWD/target/debug/examples/memory_control_lab" --plan /tmp/case-5402-plan.json --output-dir /tmp/case-5402-run-1
```

The runner requires Linux cgroup v2 and systemd. Before starting the workload it
verifies the child has `memory.max=512 MiB`, swap disabled, and a 30-second
runtime limit. It never changes limits of existing services or slices. An
external monitor and a separate small anchor preserve OOM evidence after the
child exits; the anchor is outside the child's 512 MiB budget. Each run uses a
new output directory, copies and hashes the plan, and records the executable
hash. Temporary services are cleaned up after evidence is saved.

Read `summary.json`, `child.jsonl` and `samples.jsonl` together:

| Evidence | Meaning |
| --- | --- |
| `confirmed_oom` | Private parent cgroup `oom_kill` increased, target termination matches OOM/SIGKILL, and the separate anchor survived without OOM. |
| `no_oom` | The child exited cleanly without a matching OOM event; this does **not** reproduce the case. |
| `failure` | Setup, timeout, model assertion, other process failure or cleanup failed; inspect the error before another run. |
| `case_snapshot` | Cache/permit bytes stay within old limits; unique cache/reader buffers determine `live_bytes` and `pinned_outside_cache_bytes`. Controlled snapshots additionally cross-check prototype allocation records and reservations. Baseline budget/trace/reservation fields are `null`. |
| `case_event` | Request arrivals/admissions/completions, file allocations, cache hits and evictions, with request/file/allocation identities. |

A valid reproduction needs both confirmed OOM and the case mechanism: successful
warm work, cache/permit/count limits respected, and increasing backing held
outside the cache. A timeout, all requests rejected, or ledger-only growth is
not a successful reproduction. OOM can interrupt an allocation before its next
snapshot, so the last logged payload size can be below the measured cgroup
peak. Parent cgroup memory includes the anchor; it must not be called child RSS.

After establishing the baseline, enable the prototype on the **same plan**:

```bash
sudo python3 components/tikv_util/examples/memory_control_lab/run_case_5402.py --binary "$PWD/target/debug/examples/memory_control_lab" --plan /tmp/case-5402-plan.json --output-dir /tmp/case-5402-controlled-1 --control-mib 384
```

`--control-mib` selects prototype allocation with effective O/L limits.
The plan bytes, cache limits, reader lifetimes, arrival schedule and 512 MiB
cgroup limit stay unchanged. The plan's legacy `mode:baseline` field is retained
so the same artifact and hash can be reused; `case_start`, `case_complete` and
the runner's `effective_mode` identify the actual run. Direct binary invocation
uses `--case-control-mib 384`; the runner additionally checks that this payload
budget is below its external process limit.

`prototype_enabled` records the selected path in the start record and snapshots;
each `file_allocated` event labels its `allocation_path` as `legacy` or
`prototype`. `peak_live_bytes` is the peak recorded at event boundaries in both
modes; it excludes an interrupted allocation and is not the process-memory peak.

In controlled mode, every new backing must pass byte admission before
allocation, and its charge survives cache eviction until the final reader
releases it. The 384 MiB payload limit leaves 128 MiB for allocator/runtime
overhead in this experiment; this is an explicit test setting, not an
automatically derived whole-process budget.
The old segment permit remains enabled in both arms.

Exhausted byte admission rejects the request immediately. If meta loaded but
segment admission fails, the request removes its newly inserted meta cache
entry and drops its references; a pre-existing cache hit remains cached. It
never waits while retaining a partial load. Allocation, observation and output
errors remain experiment failures. Rejection events record the failed stage,
partial cache cleanup and remaining live bytes. A small unit test exercises
second-stage failure and admission reopening after final-owner release.

Do not accept `no_oom` alone. Check the same plan hash and cgroup settings,
zero OOM events, successful `case_complete`, all planned arrivals processed,
completed burst requests, explicit byte rejections, bounded peak live payload,
and final live/trace/reservations/legacy permits all zero. The default plan ends
its arrivals before the first burst readers release; it validates drain and
limited growth, but the small test supplies the recovery check. This comparison
exercises ordinary admission and object lifetime, not multi-keyspace fairness,
commit reserves or an automatic RSS pressure governor.

## CSE #5235: byte admission with correct request lifetimes

This scenario isolates the source-buffer risk remaining **after**
[the streaming fix #5584](https://github.com/tidbcloud/cloud-storage-engine/pull/5584)
and **before** [byte admission #5648](https://github.com/tidbcloud/cloud-storage-engine/pull/5648).
That historical `/dfs` path retained each complete file/range until its response
finished and held the request slot correctly, but limited requests to 64 without
bounding their aggregate bytes. The issue is already fixed in current code.
This model does not recreate the original Hyper full-response copy, HTTP/S3,
IMPORT workload, or the production fixes themselves.

Both paths own one real, page-touched buffer per request and drop it on response
completion. There is no cache, shared clone, slice, or detached work. Baseline
allocates plain `Vec` with no prototype state. Controlled allocation uses the
same public prototype `TrackedBuffer::new` as the other scenarios, keeping it
uniquely owned; its only additional admission condition is the byte budget.
Request ownership is already correct in both paths.

The default plan offers 64 requests 30 ms apart, alternating 1 MiB and 32 MiB,
each held for five seconds. The request limit stays 64. One further 32 MiB
request arrives at eight seconds to check admission after release. Run the
baseline first, then the same plan with the 384 MiB prototype budget:

```bash
target/debug/examples/memory_control_lab --scenario case-5235-plan --case-plan /tmp/case-5235-plan.json
sudo python3 components/tikv_util/examples/memory_control_lab/run_case_5402.py --scenario case-5235 --binary "$PWD/target/debug/examples/memory_control_lab" --plan /tmp/case-5235-plan.json --output-dir /tmp/case-5235-baseline
sudo python3 components/tikv_util/examples/memory_control_lab/run_case_5402.py --scenario case-5235 --binary "$PWD/target/debug/examples/memory_control_lab" --plan /tmp/case-5235-plan.json --output-dir /tmp/case-5235-controlled --control-mib 384
```

The existing runner keeps the same 512 MiB cgroup, disabled swap, external OOM
evidence and cleanup. An additional baseline run with every request changed to
1 MiB, while preserving IDs, arrivals, durations and count limit, distinguishes
request-count pressure from payload-size pressure. Save this as a separate plan.

`analyze_case_5235.py --baseline /tmp/case-5235-baseline --controlled
/tmp/case-5235-controlled --small-baseline /tmp/case-5235-small-baseline
--output-dir /tmp/case-5235-analysis` produces a readable report and JSON evidence.
It reconstructs active bytes independently from request events, checks matching
plans/binaries and kernel OOM evidence, and verifies byte rejection, subsequent
smaller-request admission, release and recovery. Rejected requests must have no
`allocation_completed` event; source inspection confirms reservation precedes
allocation. Baseline accounting fields must be null. Clean runs must finish all
offered requests through completion or rejection and end with zero live payload.
Snapshot peaks exclude interrupted allocations and are distinct from cgroup
memory peaks. This validates byte admission for admitted source buffers, not
arbitrary process allocations or the real HTTP transport.

## Boundaries

Activation fails immediately; there is no activation wait queue, waiter-priority
scheduler, guarantee lending or per-keyspace configuration service. Context
uses trusted experiment identities and does not intercept arbitrary allocations.
Queue bytes measure queued slice lengths; the separate owner ledger retains
each entire backing allocation.
Reclassification is allowed while the buffer is uniquely owned; shared readers
keep its one primary attribution.

Reserve pools have fixed sizes. Simulated commit work has one complete window
at a time; retained objects cannot consume the next minimum window. The driver
declares a unit committed. It does not implement proposal responsibility,
follower/replay, durable writes or real flush/apply dependencies. Passing this
experiment cannot establish the safety of gating those production paths.

Actual local/remote COP decoding and operators, transport buffers, SST/meta/IA,
old quota migration, cgroup discovery and automatic reclaim selection remain
production integration work. The result establishes properties of these
managed experiment objects, not unconditional whole-process OOM prevention.
