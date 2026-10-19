# Automatic SQL CPU quotas

`resource-control.cpu-throttle.auto-sql-cpu` discovers a dominant SQL digest
when a tenant approaches its **node-local foreground read CPU quota**. It is
disabled by default. The existing [fixed SQL class policies](sql-class-cpu-quota.md)
remain available and apply alongside the automatic limit.

## Configuration

```toml
[resource-control.cpu-throttle.auto-sql-cpu]
enabled = true
window = "1s"
high-watermark = 0.9
low-watermark = 0.5
dominance-ratio = 0.6
max-ratio = 0.8
cooldown-windows = 5
min-cpu-time = "10ms"
max-digests = 64
max-tenants = 1024
idle-ttl = "10m"
```

These startup settings require restart. Enable resource control, CPU
throttling, and the unified keyspace-fair YATP read pool for both storage and
coprocessor requests. The tenant must have a positive, finite quota from static
configuration, PD allocation, or `tenant-max-cpu-ratio`. Parent quota updates
continue to apply online. Unknown, zero or unlimited quota values do not
provide a usable denominator, so automatic detection waits until a positive,
finite quota becomes known. Removing that quota releases automatic state;
fixed policies retain their existing requirement for a finite parent.

## Runtime behavior

Cold tenants retain aggregate measured CPU accounting. They do not maintain
per-digest CPU counters. Utilization compares actual thread CPU with the
tenant's available quota over the observation window, rather than with node
CPU or the global read quota. Queueing and I/O wait time do not count as CPU.

Reaching the high watermark or exhausting the tenant parent budget starts
observation. The following window aggregates CPU by the upstream 32-byte SQL
digest. A digest must account for at least `dominance-ratio` of **all** tenant
read CPU and meet the minimum CPU evidence threshold before it is selected.
Missing or malformed tags contribute to aggregate CPU but cannot become a
throttling target. The bounded candidate table must not turn many different
low-cost SQLs into a false dominant digest.

The selected digest receives a child budget of `max-ratio` times the current
parent quota. For example, a 4-core tenant and ratio 0.8 give that SQL a
sustainable 3.2-core ceiling. All concurrent requests for that digest share
the ceiling, including BatchGet and Cop DAG requests. The tenant parent still
limits all reads together. Fixed classes retain their independent caps, with
the parent charged only once.

Low utilization must persist for `cooldown-windows` windows before discovery
and the automatic child cap are removed. Recent child-budget throttling
prevents a limit-induced utilization drop from immediately disabling the
limit. The selected digest stays fixed until cooldown; throttling it does not
cause another digest to replace it merely because its observed share rises.
`low-watermark < max-ratio < high-watermark` provides hysteresis.
Maintenance also advances idle tenants without waiting for a new request.
After cooldown the digest counters are released; aggregate tracking remains
available to detect another hot period.

## Identity and scheduling

CSE does not parse SQL text. Clients must carry a consistent SQL digest in
`ResourceGroupTag` across requests and retries. Every automatic-mode read
retains its digest even while the tenant is cold, so queries already running
when observation starts can be accounted at their next CPU checkpoint or
poll tail. Get batches preserve `(keyspace, fixed class, digest)` identity.
Malformed or absent digests share the unclassified identity.

The outer fair queue remains keyed by tenant. Within each fixed class there
are at most two scheduling partitions: the automatically limited digest and
the remaining requests. A target change repartitions existing queued work
without changing its enqueue order or deadline. The normal scheduling cost
does not grow with the number of distinct SQL digests. A blocked digest
cannot hide eligible work in the same tenant.

CPU is charged at cooperative checkpoints and poll tails. A limit can
therefore overshoot between safe points, and that CPU remains debt. It is a
sustained CPU rate limit, not an instantaneous utilization percentage or a
latency reservation. Leaving dry-run clears simulated parent/child debt and
pressure flags while retaining actual CPU observations and the selected target.

## Scope and operational limits

Enabling automatic accounting retains all coprocessor execution locally;
remote workers do not share these budgets. Cold requests still pay the cost
of retaining their digest and preserving batch identity. Only detailed CPU
accounting and discovery are conditional on tenant pressure.

This feature does not cap TiDB CPU, writes, background tasks, memory, I/O,
or RU. Each node makes its own decision using its own tenant quota. No
cluster-wide classifier or shared budget is introduced.

Discovery and tenant state are bounded. `max-tenants` includes cold aggregate
ledgers, so size it for the number of active tenants on a node. When no state
slot is available, automatic-only
tenants with finite quotas must wait for a slot rather than bypass their
parent quota. Idle ledgers expire after `idle-ttl` without CPU or admission
activity, and only after their debt is repaid. Denied admission attempts count
as activity. The `tikv_cpu_throttle_auto_sql_events_total` counter reports
transitions, parent/child waits and capacity outcomes with bounded event labels.
Transition logs identify the tenant and selected SQL digest without adding
digest labels to Prometheus.
