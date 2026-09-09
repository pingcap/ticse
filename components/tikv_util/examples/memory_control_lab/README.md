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
completed work alongside throughput. This experiment does not yet provide an
untracked baseline or production performance benchmark.

Mixed-workload growth is optional: a rejected growth can retain the original,
smaller input. A rejected conversion drops that attempt's input. Neither path
waits indefinitely for ordinary capacity while retaining a large working set.
Report failures cancel the workload, join its threads and release owned buffers
before returning an error.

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
