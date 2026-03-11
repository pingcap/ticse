# Repository Guidelines

## Project Structure

- `cmd/`: binary entry points (e.g. server/worker/ctl).
- `components/`: main Rust workspace crates (engine, server, cloud, native_br, test utilities).
- `src/`: top-level `tikv` crate sources.
- `tests/`: integration test harness crate and suites:
  - `tests/cloud_engine/`: cloud-engine integration tests.
  - `tests/cloud_engine_failpoints/`: cloud-engine failpoint integration tests.
  - `tests/random/`: random tests.
- `~/.cargo/registry/src`: depedencies source code path.

## Commands

- Build dev: `make build`
- Build release: `make release`
- Run integration tests: `cargo test --package tests --test cloud_engine --features testexport <test_name>`
  Note: `testexport` feature is important to make some tests work.
- Lint: `make clippy`
- Format: `make format`

## Workflow Principles

- When working with each components (e.g. components/kvengine), lookup and fully read `MAINTAINER_GUIDE.md` inside (if exists) first, e.g. `components/kvengine/MAINTAINER_GUIDE.md`.
  It helps you understand the whole codebase architecture.
  It is critical to learn design decisions and invariants of each component before you plan or start changes to ensure you are on the right track.
- Update the MAINTAINER_GUIDE.md after your changes if necessary.
- Don't run all tests in the workspace as it is extremely slow. Run targeted tests.
- Do not run multiple `cargo` commands concurrently; they contend on package cache locks and will block with `Blocking waiting for file lock on package cache`.
- Always ensure format and lint is ok (`make format` and `make clippy`) before you finish your work.
- **NEVER** use git to discard or revert any changes not made by you - they are proposely changed by user and you should live with that.

## Engineering Rules

This project requires extremely high code quality and maintainability. Best engineering practices must be followed at all times.

The rules below are some typical principles. They are not exhaustive, and you must always use your best judgment to **write the cleanest code possible**.

### Core Principles: Simplicity & Readability

- Boring Code - Obvious, self-explanatory > clever, minimize cognitive load
- Single Responsibility - One function, one job
- Explicit over Implicit - Clear is better than concise
- Meaningful Abstractions - Only when they reduce cognitive load
- Keep DRY - Only if it does not conflict with the above principles

### Better Maintainability

- Keep the public API surface minimal; prefer reusing existing methods
  - Prefer `pub` over `pub(crate)` unless there is a strong reason; avoid hacky visibility levels
- Don't treat "looks similar" as "equivalent"
- Abstractions must be meaningful
- Keep certainty, single source of truth - e.g. don't introduce "optional" unless absolutely necessary
- Always add clear, concise and explicit doc comments for public APIs, complex logic, and non-obvious code

For non-refactor tasks:

- Prefer minimal, necessary, localized changes (avoid drive-by refactors in `components/`)
- Follow existing code patterns, even if they are not ideal or party against our principles
  - Do your best to trade off between "ideal code", "consistent codebase", "only change what is necessary"
  - Point out any refactor chance you discovered after finishing your work, avoid changing them in the same work. Let human decides later.

### Naming Symbols

- Choosing the name that needs the least explanation, consider: verb clarity, noun specificity, context
- Name tests by behavior and expectation (e.g. `test_restore_keyspace_with_failed_store`).

### Performance Requirements

- This project (TiKV) is a high performance KV system. Typical workload expectations (1 node):
  - OLTP point get (Kv Get) QPS: > 10K QPS, < 30ms P99 latency
  - Vector search QPS: > 1K QPS, < 100ms P99 latency
  - FTS QPS: > 5K QPS, < 100ms P99 latency
  - Write: > 30MB/s throughput
  - Typical data size: 1TB+
- Reduce unnecessary allocations, copies, and data structure conversions.

### Performance Review Checklist (Hot Paths)

When updating or reviewing performance-sensitive code (e.g. RPC/read paths, search, scheduling, background workers), explicitly check the items below and keep the common-case fast path simple.

1. **RPC**
   - Avoid N+1 patterns; prefer batching (`batch_get`/range scans) and deduplicate keys.
   - Do not fetch metadata/values you won't use; minimize keys/bytes transferred.
   - If behavior changes, include a before/after note based on metrics, logs, or a focused benchmark.

2. **IO**
   - Avoid large scans; ensure tight bounds, correct limits, and early exits.
   - Prefer cache-friendly access patterns; avoid re-reading the same data in a single request.

3. **CPU**
   - Hoist invariant computations out of inner loops; reduce branches on hot loops.
   - Consider SIMD/vectorized libraries where it meaningfully reduces latency.

4. **Memory usage**
   - Avoid per-item allocations; pre-allocate and reuse scratch buffers where possible.
   - Do not clone large vectors/byte buffers unless required; prefer borrowing or zero-copy representations.

5. **Async & concurrency**
   - Parallelize independent async work only when it reduces tail latency, and always cap concurrency (semaphore/budget) to avoid overload.
   - Never hold locks across `.await`; avoid blocking calls on async runtimes.

6. **Locks & contention**
   - Minimize lock scope and frequency; avoid global/shared locks on hot paths.
   - Use deterministic lock ordering for multi-key operations; avoid introducing new deadlock edges.

7. **Memory copies**
   - Reduce encode/decode churn and unnecessary conversions; prefer reuse and zero-copy when safe.

8. **Cache friendliness**
   - Keep hot data contiguous; separate hot/cold fields; avoid pointer chasing.
   - Ensure caches have explicit budgets and predictable invalidation behavior.

9. **False sharing**
   - Avoid frequent writes to shared cache lines (atomics/mutex-protected counters) in hot loops; batch/shard when possible.
   - Consider padding or per-thread structures for highly contended fields.

Other angles to consider when relevant: backpressure/limits, retry/backoff behavior, observability (cheap metrics), and failure-mode performance (timeouts, partial results).

## Tips

- Many integration tests spin up in-process clusters and an object-store mock; keep files/ports under temp dirs.
- For panic debugging, set `LOG_FILE=/tmp/test.log` to capture logs (panic hook may exit via `_exit(1)`).
