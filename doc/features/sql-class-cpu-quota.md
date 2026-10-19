# SQL class CPU quotas

`resource-control.cpu-throttle.sql-class-cpu-limits` restricts selected SQL
classes to a fraction of a tenant's **node-local foreground read CPU quota**.
For a tenant with 4 CPU cores and a class ratio of 0.8, all reads assigned to
that class share a sustainable limit of 3.2 cores. The tenant parent still caps
classified and unclassified reads together at 4 cores. The remaining 0.8 cores
are available to other classes; this does not guarantee their latency or reserve
physical cores for them.

For pressure-triggered discovery without predefined selectors, see
[automatic SQL CPU quotas](auto-sql-cpu-quota.md). Fixed policies described
here can coexist with that optional automatic limit.

## Configuration and classification

```toml
[readpool.storage]
use-unified-pool = true
[readpool.coprocessor]
use-unified-pool = true
[readpool.unified]
use-tokio = false
[readpool.unified.keyspace-fairness]
enabled = true
[storage]
use-separated-scheduler-pool = true
[resource-control]
enabled = true
dry-run = false
[resource-control.cpu-throttle]
enabled = true
enable-pd-service-limit = false
keyspace-cpu-quotas = "42:4000"
sql-class-cpu-limits = '[{"keyspace_id":42,"class_id":1,"name":"batch","max_ratio":0.8,"resource_groups":["batch"]}]'
```

The static quota is useful for testing. Production may use the existing PD
quota allocator or uniform `tenant-max-cpu-ratio` instead. A configured policy
requires a finite parent quota. Until that quota is available, reads for the
policy tenant wait; timeout cleanup remains runnable. Parent quota updates
immediately reconcile child refill rates without clearing outstanding debt,
including when no requests arrive between the update and a refill boundary.
With `pd-override-config = false`, each policy tenant that has a static quota
entry must have a finite, positive quota; PD cannot replace an unlimited entry.

Each rule has a nonzero `class_id`, a unique tenant-local `name`, a `max_ratio`
in `(0, 1]`, and at least one selector. `resource_groups` matches the resource
group name carried in the KV request context. `sql_digests` matches the raw
32-byte SQL fingerprint from its protobuf `ResourceGroupTag`, configured as
64 hexadecimal characters. SQL text is not parsed by CSE. The caller must
propagate those existing context fields consistently across requests and
retries. Resource-group matching takes precedence over digest matching;
duplicate selectors within a dimension are rejected. Missing, invalid, or
unmatched tags become class zero and still consume the parent budget.

Policies and class identities are startup-fixed; changing them requires a
restart. Configuration bounds the number of tenants/classes/selectors. SQL
digests are never metric labels. Multiple classes can have overlapping upper
bounds (their ratios need not sum to one), because the parent limits their
combined consumption. Unused parent capacity cannot let a child exceed its
own sustained cap.

## Scheduling and accounting

Admission checks the existing node-global gate, the tenant parent, and the
selected child. The outer fair queue remains keyed by keyspace, so adding
classes does not give a tenant extra scheduling weight. Inner queues select
eligible classes and preserve FIFO or multilevel ordering among eligible
tasks. They retain blocked work and return the earliest retry time only when
no task can run. Expired requests in policy tenants can run to deliver their
timeout even while the global, parent, and child budgets are exhausted. Only
expired tasks bypass the global gate; ordinary work still waits for CPU.
This uses the policy queues' deadline index and leaves the legacy queue path
for tenants without a policy unchanged. RPC cancellation alone does not remove
a blocked KV task: it can remain queued until its budget permits another poll.

Each dispatch receives a CPU permit carrying keyspace and class. Cooperative
checkpoints and the poll-tail guard charge measured thread CPU to both parent
and child, including the tail when a poll yields or completes. Exhausted work
returns to the scheduler; it does not sleep while occupying an executor
thread. Task metadata survives rescheduling. Get batching uses class as part
of its grouping key, and the storage batch entry rejects mixed classes.

The existing token-bucket `burst-window` bounds accumulated credits. CPU
already running between checkpoints can overshoot and is recorded as debt.
The ratio is therefore a sustained rate with bounded credits and cooperative
overshoot, not an instantaneous percentage of actual tenant utilization.
Refill quanta use microseconds; a positive child share below one microsecond
rounds up to one, with at most one microsecond of error per refill interval.
Choose a short burst window and suitable cooperative time slice when latency
is important. Dry-run records consumption and debt without throttling;
leaving dry-run clears simulated debt.

Metrics with the `tikv_cpu_throttle_sql_class_` prefix expose measured CPU,
admission waits, available credits, debt, capacity, and refill rate. Their
labels are `keyspace_id` and `class_id`; class zero reports the parent aggregate
and must not be summed with child CPU counters.

## Coverage and remaining boundaries

The gate covers the local unified read pool: KV reads, unary and streaming
coprocessor reads, and other coprocessor task types. For policy tenants,
coprocessor execution stays local rather than using HTTP workers whose CPU
budgets are independent. This can change latency and node sizing for tenants
that previously relied on offload. Tenants without a policy keep their
existing admission and routing behavior.

This feature does not cap SQL execution in TiDB, writes, compaction, other
background tasks, memory, I/O, or RU. It does not create a cluster-wide budget:
independently configuring 4 cores on N nodes permits up to 4N cores in total.
Supporting a tenant-wide cluster cap and remote execution requires distributing
parent and child budget leases across CSE nodes and workers, retaining class
identity, lease expiry, and debt through retries and node membership changes.

Deploy the same startup policy to all relevant CSE nodes, verify caller tags
and per-class counters in dry-run, then enable enforcement. A partial rollout
does not provide a complete tenant-wide cap. Removing the policy and restarting
restores the existing fair admission path and remote routing.

## Regression tests

The resource-control tests use a per-bucket test clock to check exact 70%/80%
boundaries, 100 refill periods, burst credits, overshoot repayment, quota changes
and removal during execution, idle intervals across quota changes, dry-run
reset, and concurrent charges and quota updates. Online configuration tests
check that rejected updates are neither dispatched nor persisted, and stale
updates cannot jointly remove both parent-quota sources. Selector
tests cover tenant scope, group precedence, malformed protobuf tags, digest
validation, conflicts, and policy size limits.

Queue tests check sibling and cross-tenant progress, FIFO/multilevel behavior,
bounded registry scans when many tenants are blocked, deadline wakeups even
while all three CPU gates are closed,
concurrent enqueue/dequeue, legacy metadata, and the unchanged queue path for
tenants without a policy. A separate CPU checkpoint/tail test
checks that their cumulative charge equals the exact dispatch sample.

In-process tests exercise actual read-pool dispatch and storage snapshots for
Get, BatchGet, Scan, ScanLock, and BatchGetCommand. They also exercise DAG, DB9,
Analyze, Checksum, streaming, and batch grouping. Scheduling barriers use one
physical worker and fixed queue levels; deadline tests have an independent
timeout shorter than the budget refill period. These tests cover routing,
accounting, cancellation during a poll, quota exhaustion and recovery. A yielding
stream handler verifies that timeout cleanup never resumes its suspended
business logic after the deadline.

A single-node `ServerCluster` integration test sends real unary gRPC Gets and
mixed `BatchCommands` streams. It verifies group/digest tags, measured class CPU,
sibling and cross-tenant progress, parent exhaustion, and original request IDs
resuming after quota increases. It seeds CPU debt to exercise admission
deterministically; it does not measure load or require the batch-coalescing
heuristic to activate. These tests do not replace a multi-node TiDB/CSE workload
test of TiDB tag propagation, throughput, or tail latency.

Run the focused suites with:

```sh
cargo test -p resource_control --lib sql_class
cargo test -p tikv_util --lib yatp_pool::tests
cargo test -p tikv_util --lib fairness::tests
cargo test -p tikv -p cloud_server --lib --no-default-features --features testexport sql_class
cargo test -p tests --test cloud_engine --no-default-features --features testexport test_grpc_sql_class_tags_isolate_tenants_and_resume_after_quota_increase
```
