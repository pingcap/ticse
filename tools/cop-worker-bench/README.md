# Local cop worker fairness experiment

This harness runs one real `CloudWorker` and sends HTTP `/coprocessor` requests
against two real keyspaces. It reuses `ServerCluster`, `DagSelect`, snapshot
export and the production remote-request encoder. There is no simulated executor
or production benchmark hook. A local TiKV and mock object store prepare the
data. Measured requests go directly to the worker, so they do not test the TiKV
offload decision, HPA, SQL plans, or SQL client E2E latency.

The harness can compile on P1 `9647b686cd302307f66c72247e1c3dcf597dcf55` and run
OFF. `configure_worker` is the only P2 configuration adapter. It checks whether
the serialized worker configuration has `coprocessor-fairness`. ON fails before
data loading if that field is absent. Once P2 is integrated, both arms use the
same binary and this field. A successful warmup verifies the actual response's
read-pool task details agree with the requested executor. P1 is never presented
as an ON result.

## Comparison contract

| Phase | Victim | Offender |
|---|---|---|
| steady | Fixed open-loop QPS and scan | Zero |
| burst | Same QPS and scan | Fixed calibrated burst QPS and scan |
| recovery | Same QPS and scan | Zero new arrivals, existing work may continue |

OFF uses the existing Tokio worker execution. ON uses P2's keyspace-fair worker
pool. Both have one shared worker, the same execution-thread count, unchanged
limiter configuration and no worker global token gate. OFF retains the production
3 ms cooperative slice. ON defaults to 1 ms. Setting `on_slice_us` to 3000 in a
separate profile permits a same-slice control without changing the OFF path.
The runner alternates OFF/ON then ON/OFF on repeated pairs.

Victim is keyspace 1 and offender is keyspace 2. Each has its own rows and
snapshot. COUNT scans return a small, validated result. Data is flushed to SSTs
and warmed through the actual worker, avoiding repeated large memtable decoding
as the intended source of CPU contention. Set `warm_ia: true` to use the real
worker IA cache (512 MiB memory, 1 GiB disk) and two warmup passes per tenant.
Check the collected IA hit/miss and IO counters before calling a run warm.
With `warm_ia` omitted or false, snapshot construction downloads whole SSTs for
every request. A warm COUNT does not cache these file buffers. This mode can
exercise substantial contention before the fair pool and is an explicit
preparation/DFS interference case, not a warm execution-only comparison.
The local TiKV fairness and CPU throttle are fixed OFF because it only prepares
snapshots. Random settings in the correctness fixture are frozen here.

The comparison follows the steady/burst/recovery method used by prior RC tests.
Unlike the TiKV read-pool combined-ON contract, this worker design has no global
gate. The historical PR #6054 numbers are not results for this harness.

## Build and run

Run from the repository root. Builds must remain sequential with other Cargo
users. Reuse an existing target directory if appropriate. The build helper
refuses to start while it observes another Cargo/compiler process. The caller
must still coordinate builds across sessions, since this check is not a lock.

```sh
export CARGO_TARGET_DIR=/path/to/existing/target
export CARGO_BUILD_JOBS=8
python3 tools/cop-worker-bench/run.py build --output /absolute/path/build-smoke
python3 tools/cop-worker-bench/run.py run \
  --build /absolute/path/build-smoke/build.json \
  --profile tools/cop-worker-bench/profiles/smoke.json \
  --arms off --repeats 1 --output /absolute/path/smoke-off
```

After P2, build the combined source and remove `--arms off`. The default is two
paired comparisons. Use a release build (`build --release`) for performance
claims. A debug-build smoke only validates the harness. Each run creates a new
directory and refuses to overwrite one.

```sh
python3 tools/cop-worker-bench/run.py run \
  --build /absolute/path/build-release/build.json \
  --profile /absolute/path/frozen-isolation.json \
  --output /absolute/path/isolation
python3 tools/cop-worker-bench/run.py summarize /absolute/path/isolation
python3 tools/cop-worker-bench/run.py render /absolute/path/isolation
```

`render` needs matplotlib. The build, driver, validation and JSON/Markdown
report use Python's standard library. The driver records process affinity and
machine CPU topology. Use `taskset -c <cpus>` around the runner to hold the same
CPU set across arms. The fixture and client share the process CPU set. Worker
CPU must be distinguished from fixture/client CPU by the recorded thread names.
This initial harness does not give the worker and client separate cgroups.

## Calibration before a pressure run

`smoke.json` has 3/3/3-second phases and verifies request routing and accounting.
It is not a fairness effectiveness test. The three `*-candidate.json` files are
unmeasured starting points, not accepted production reproduction profiles:

- `victim-alone-candidate.json` measures baseline scan latency, generator lag,
  CPU and outstanding requests with the proposed victim workload.
- `offender-alone-candidate.json` measures single-tenant throughput and whether
  the proposed burst can fill the worker threads. Its idle phases also expose
  idle CPU and residual backlog. Compare OFF and ON to assess work conservation.
- `isolation-candidate.json` combines those same workloads. Freeze a calibrated
  copy before running paired comparisons. Do not adjust it between arms.

Before an expensive run, record the following alongside that frozen copy:

- Production anchor: Surfin victim scans normally took about 0.6-1 s and took
  12.9-62.7 s during the noisy burst.
- Expected offender arrivals and concurrency, derived from its single-tenant
  measurements. QPS alone does not establish worker CPU pressure.
- Predicted mechanism: long, runnable offender scans occupy worker execution
  threads. OFF victim wait should grow during the burst. ON should reduce this
  additional victim wait while the offender receives less service.
- Falsification: if worker threads are not busy, preparation/IO dominates, or
  the victim is already delayed by the driver in steady, the proposed profile
  has not established that worker scheduling is the causal path.

The primary outcome is victim latency protection under demonstrated OFF-arm
degradation. Use each arm's own burst-minus-steady delta. No fixed 2x latency,
5% throughput, CPU-band, or recovery deadline is a pass/fail threshold. Completed
QPS decline, timeouts, queues and slow recovery are retained as observations.
If local latency remains far below the production anchor, label the result
mechanism-directional or partial severity. Do not call it production reproduction.

## Evidence and interpretation

`manifest.json` binds the source commit, uncommitted-source digest, actual binary
SHA-256, build command, toolchain, machine, CPU affinity and frozen profile.
Each arm records the effective startup switch, slice, limiter, CPU quota, worker
count/thread count, request sizes and independent keyspace warmup checks in
`fixture.json`. The runner verifies the binary hash before every arm.

`samples.jsonl` contains one result for every scheduled arrival, with due,
dispatch and completion time, outcome, HTTP status and returned pool CPU/wall/
queue/wake accounting when available. There are no retries or hidden client
concurrency caps. A 100000-arrival setup bound limits harness memory. The
summary rejects missing, duplicate or drifted primary request identities.

`report.md` and `comparison.json` contain P50/P99/P99.9 with sample counts,
offered/completed QPS, errors, timeouts and phase-end outstanding requests.
Latency cohorts use arrival time. Completed QPS uses completion time, including
burst requests that complete during recovery. HTTP latency starts at dispatch.
Offered latency also includes generator lag. Both are reported. Success
percentiles exclude errors and censored requests, which are explicitly counted
and retain age lower bounds. P99.9 with fewer than 1000 observations is only
descriptive. The report never automatically declares fairness protection.

`timeline.json` and optional `comparison.png` show the three phases, per-second
successful HTTP P99, offered/completed counts and outstanding requests. The
chart groups latency by completion time, so no-completion intervals remain gaps.
Use the arrival-cohort report for the arm comparison.

`metrics.jsonl` records worker, YATP, IA, DFS and strict file-memory Prometheus
families once per second.
Select `name="cop-worker"` before interpreting pool metrics. The local TiKV also
registers metrics in this process. Queue histograms sample enqueue events, not
instantaneous queue length. `cpu.jsonl` records process/thread CPU and RSS.
Process CPU includes TiKV, mock storage and the client. Worker thread CPU and
pool accounting provide the narrower attribution. The OFF executor has no
per-keyspace fair-pool CPU accounting, so absent OFF counters are unavailable,
not zero. Missing auxiliary observations qualify the analysis rather than
erasing valid primary samples.

Generation ends after recovery. `drain_secs` is a bounded collection period.
Unfinished clients are cancelled and recorded as censored. Server work may
continue until its original deadline, especially on the pre-P2 OFF path. Worker
shutdown occurs outside measurement and the fixture process owns all local
resources. A failed client/test or missing completion marker is a failed arm,
whose artifacts remain available for diagnosis.

## Targeted checks

```sh
python3 -m unittest discover -s tools/cop-worker-bench -p 'test_*.py' -v
cargo test --package tests --test cloud_engine --features testexport \
  test_cop_worker_fairness -- --ignored --test-threads=1
make format
make clippy
```

The ignored experiment needs `COP_WORKER_BENCH_CONFIG` and is normally launched
by the runner rather than directly by Cargo. Standard CI does not run pressure
profiles. Python tests cover cohort accounting, censoring, timeouts, generator
lag, sample completeness, quantiles and own-baseline subtraction.
