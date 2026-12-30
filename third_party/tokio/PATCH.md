# Tokio 1.51.6 with one more option

This is the `tokio` 1.51.6 package from crates.io, without its tests, plus one option of the
multi-thread scheduler: `Builder::wake_for_queued_work_only`. It is off by default, and only the
shared workers (`server.shared-worker-count`) use it. Every other runtime works as with the released
Tokio. Remove this copy and the `[patch.crates-io]` entry when a Tokio release has something like it.

When a worker that was looking for work finds a task and no other worker is looking, Tokio always
wakes another worker. If nothing else is queued, that worker finds nothing and sleeps again. With
shared workers that wasted wake-up happened for most point reads. With the option, another worker is
woken only if a task is waiting in a queue.

**What the option costs:** the woken worker would have waited for network messages and timers.
Without it, while a long task holds the only running worker, nobody waits for them until something
wakes a worker. The shared workers therefore wake one every 10 ms, see `keep_watching` in
`components/cloud_server/src/service/kv/shared.rs`.

The change is in `src/runtime/scheduler/multi_thread/worker.rs`
(`Handle::transition_worker_from_searching`), `src/runtime/builder.rs` and `src/runtime/config.rs`.
