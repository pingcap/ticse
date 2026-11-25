// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Copyright 2026 PingCAP, Inc.

use std::{
    cell::RefCell,
    future::{Future, poll_fn},
    pin::pin,
    sync::Arc,
    time::{Duration, Instant},
};

use parking_lot::Mutex;

thread_local! {
    static WORKER_EXECUTION: RefCell<Option<WorkerExecution>> = const { RefCell::new(None) };
}

#[derive(Default)]
struct ExecutionTime {
    completed: Duration,
    started: Option<Instant>,
}

#[derive(Default)]
struct PoolExecution {
    retired: Duration,
    workers: Vec<Arc<Mutex<ExecutionTime>>>,
}

/// Poll wall time, including polls still executing when sampled. Each worker
/// has its own lock; the pool lock is used only for thread lifecycle and
/// sampling.
#[derive(Clone, Default)]
pub struct PoolExecutionStats(Arc<Mutex<PoolExecution>>);

impl PoolExecutionStats {
    /// Registers a worker before it starts polling tasks. Its completed time
    /// remains in the pool total after the thread exits.
    pub fn register_current_thread(&self) {
        WORKER_EXECUTION.with_borrow_mut(|slot| {
            assert!(slot.is_none(), "worker execution already registered");
            let time = Arc::new(Mutex::new(ExecutionTime::default()));
            self.0.lock().workers.push(time.clone());
            *slot = Some(WorkerExecution {
                pool: self.clone(),
                time,
            });
        });
    }

    /// Returns cumulative occupied worker seconds. Sampling and poll completion
    /// use the same worker lock, so an ongoing interval is never counted twice.
    pub fn seconds(&self) -> f64 {
        let pool = self.0.lock();
        let mut total = pool.retired;
        for worker in &pool.workers {
            let time = worker.lock();
            total += time.completed + time.started.map_or(Duration::ZERO, |start| start.elapsed());
        }
        total.as_secs_f64()
    }
}

struct WorkerExecution {
    pool: PoolExecutionStats,
    time: Arc<Mutex<ExecutionTime>>,
}

impl Drop for WorkerExecution {
    fn drop(&mut self) {
        let mut pool = self.pool.0.lock();
        pool.retired += self.time.lock().completed;
        pool.workers
            .retain(|worker| !Arc::ptr_eq(worker, &self.time));
    }
}

struct ExecutionGuard<'a>(&'a Mutex<ExecutionTime>);

impl Drop for ExecutionGuard<'_> {
    fn drop(&mut self) {
        let mut time = self.0.lock();
        let elapsed = time.started.take().unwrap().elapsed();
        time.completed += elapsed;
    }
}

/// Measures one dispatch on a registered worker, including synchronous
/// blocking. Nested calls share the outer interval; no lock is held while work
/// executes.
pub fn track_pool_execution<R>(f: impl FnOnce() -> R) -> R {
    WORKER_EXECUTION.with_borrow(|worker| {
        let worker = worker.as_ref().expect("worker execution not registered");
        let mut time = worker.time.lock();
        if time.started.is_some() {
            drop(time);
            return f();
        }
        time.started = Some(Instant::now());
        drop(time);
        let _guard = ExecutionGuard(&worker.time);
        f()
    })
}

/// Tracks individual polls on registered workers, excluding suspension between
/// polls. Unwrapped runtime tasks, including scaling pausers, are not charged.
pub async fn track_pool_future<F: Future>(future: F) -> F::Output {
    let mut future = pin!(future);
    poll_fn(|cx| track_pool_execution(|| future.as_mut().poll(cx))).await
}
