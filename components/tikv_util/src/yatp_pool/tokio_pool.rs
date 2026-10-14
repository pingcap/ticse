// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::{
    future::Future,
    sync::{Arc, Condvar, Mutex},
};

use tokio::{
    runtime::{Handle, Runtime},
    task::JoinHandle,
};

type BeforePause = Arc<dyn Fn() + Send + Sync>;

#[derive(Default)]
// A (bool, Condvar) pair used to pause/resume a worker thread.
// the bool means pause state, the default value is false because
// the thread is running by default when it's created.
struct ThreadPauser(Arc<(Mutex<bool>, Condvar)>);

impl ThreadPauser {
    fn pause(
        &self,
        before_pause: Option<BeforePause>,
    ) -> impl Future<Output = ()> + Send + Sync + 'static {
        {
            let mut paused = self.0.0.lock().unwrap();
            assert_eq!(*paused, false);
            *paused = true;
        }

        let pair = self.0.clone();
        async move {
            if let Some(before_pause) = before_pause {
                before_pause();
            }
            let (lock, cvar) = &*pair;
            let mut is_paused = lock.lock().unwrap();
            while *is_paused {
                is_paused = cvar.wait(is_paused).unwrap();
            }
        }
    }

    fn resume(&self) {
        let mut is_paused = self.0.0.lock().unwrap();
        assert_eq!(*is_paused, true);
        *is_paused = false;
        self.0.1.notify_one();
    }
}

pub struct ScalableTokioRuntime {
    // use Option to support shutdown runtime.
    runtime: Option<Runtime>,
    // we use Mutex to ensure the thread pool scaling is always running sequentially.
    active_thread_count: Arc<Mutex<usize>>,
    thread_pausers: Arc<[ThreadPauser]>,
    before_pause: Option<BeforePause>,
}

impl ScalableTokioRuntime {
    pub fn new(runtime: Runtime, max_thread_count: usize, active_thread_count: usize) -> Self {
        Self::new_inner(runtime, max_thread_count, active_thread_count, None)
    }

    /// Builds a scalable Tokio runtime with a hook invoked by a worker thread
    /// before a scale-down pauser blocks that worker.
    pub fn new_with_before_pause<F>(
        runtime: Runtime,
        max_thread_count: usize,
        active_thread_count: usize,
        before_pause: F,
    ) -> Self
    where
        F: Fn() + Send + Sync + 'static,
    {
        Self::new_inner(
            runtime,
            max_thread_count,
            active_thread_count,
            Some(Arc::new(before_pause)),
        )
    }

    fn new_inner(
        runtime: Runtime,
        max_thread_count: usize,
        active_thread_count: usize,
        before_pause: Option<BeforePause>,
    ) -> Self {
        assert!(active_thread_count > 0 && active_thread_count <= max_thread_count);
        let mut thread_pausers = Vec::with_capacity(max_thread_count);
        for _i in 0..max_thread_count {
            thread_pausers.push(ThreadPauser::default());
        }

        // spawn some blocking tasks to pause the extra threads.
        for i in active_thread_count..max_thread_count {
            let fut = thread_pausers[i].pause(before_pause.clone());
            runtime.spawn(fut);
        }

        Self {
            runtime: Some(runtime),
            active_thread_count: Arc::new(Mutex::new(active_thread_count)),
            thread_pausers: Arc::from(thread_pausers),
            before_pause,
        }
    }

    pub fn handle(&self) -> Option<ScalableTokioHandle> {
        self.runtime.as_ref().map(|r| ScalableTokioHandle {
            handle: r.handle().clone(),
            active_thread_count: self.active_thread_count.clone(),
            thread_pausers: self.thread_pausers.clone(),
            before_pause: self.before_pause.clone(),
        })
    }

    pub fn shutdown(&mut self) {
        if let Some(handle) = self.handle() {
            // try to release all blocking tasks.
            handle.scale_pool_size(self.thread_pausers.len());
        }
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

impl Drop for ScalableTokioRuntime {
    fn drop(&mut self) {
        self.shutdown();
    }
}

#[derive(Clone)]
pub struct ScalableTokioHandle {
    handle: Handle,
    active_thread_count: Arc<Mutex<usize>>,
    thread_pausers: Arc<[ThreadPauser]>,
    before_pause: Option<BeforePause>,
}

impl ScalableTokioHandle {
    pub fn scale_pool_size(&self, new_count: usize) {
        if new_count == 0 || new_count > self.thread_pausers.len() {
            crate::warn!(
                "scaling tokio thread pool out of bound, skipped. valid range: [1, {}], got: {}",
                self.thread_pausers.len(),
                new_count
            );
            return;
        }
        let mut current_count = self.active_thread_count.lock().unwrap();
        if new_count > *current_count {
            for i in *current_count..new_count {
                self.thread_pausers[i].resume();
            }
        } else {
            for i in new_count..*current_count {
                let wait_fut = self.thread_pausers[i].pause(self.before_pause.clone());
                self.handle.spawn(wait_fut);
            }
        }
        *current_count = new_count;
    }

    pub fn get_pool_size(&self) -> usize {
        *self.active_thread_count.lock().unwrap()
    }

    #[track_caller]
    pub fn spawn<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.handle.spawn(future)
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        thread,
        time::{Duration, Instant},
    };

    use super::*;

    #[test]
    fn test_scale_tokio_pool_size() {
        const TEST_THREAD_COUNT: usize = 4;
        let raw_runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(TEST_THREAD_COUNT)
            .enable_all()
            .build()
            .unwrap();
        let (paused_tx, paused_rx) = crate::mpsc::unbounded();
        let runtime = ScalableTokioRuntime::new_with_before_pause(
            raw_runtime,
            TEST_THREAD_COUNT,
            2,
            move || paused_tx.send(()).unwrap(),
        );
        let handle = runtime.handle().unwrap();
        for _ in 2..TEST_THREAD_COUNT {
            paused_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        }

        fn check_pool_size(handle: &ScalableTokioHandle, pool_size: usize) {
            // Wait for every blocking task to occupy a worker before submitting
            // the probe; Tokio does not guarantee execution in submission order.
            let (started_tx, started_rx) = crate::mpsc::bounded(pool_size);
            let (finished_tx, finished_rx) = crate::mpsc::bounded(pool_size);
            let mut senders = vec![];
            for _i in 0..pool_size {
                let (tx, rx) = crate::mpsc::bounded(1);
                let started_tx = started_tx.clone();
                let finished_tx = finished_tx.clone();
                handle.spawn(async move {
                    started_tx.send(()).unwrap();
                    rx.recv_timeout(Duration::from_secs(5)).unwrap();
                    finished_tx.send(()).unwrap();
                });
                senders.push(tx);
            }
            for _ in 0..pool_size {
                started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            }

            // spawn another task, it should be block due to no available running threads.
            let (tx, rx) = crate::mpsc::bounded(1);
            handle.spawn(async move {
                tx.send(()).unwrap();
            });
            assert_eq!(
                rx.recv_timeout(Duration::from_millis(500)),
                Err(crossbeam::channel::RecvTimeoutError::Timeout)
            );
            // release a blocking tasks.
            senders[0].send(()).unwrap();
            // the test task should execute now.
            rx.recv_timeout(Duration::from_secs(5)).unwrap();

            // clean up.
            for i in 1..pool_size {
                senders[i].send(()).unwrap();
            }
            for _ in 0..pool_size {
                finished_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            }
        }

        check_pool_size(&handle, 2);

        for size in [4, 1, 2, 3, 4, 2, 1] {
            let previous_size = handle.get_pool_size();
            handle.scale_pool_size(size);
            for _ in size..previous_size {
                paused_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            }
            check_pool_size(&handle, size);
        }
    }

    #[test]
    fn test_scale_tokio_pool_size_calls_before_pause() {
        const TEST_THREAD_COUNT: usize = 2;
        let before_pause_count = Arc::new(AtomicUsize::new(0));
        let raw_runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(TEST_THREAD_COUNT)
            .enable_all()
            .build()
            .unwrap();
        let runtime = ScalableTokioRuntime::new_with_before_pause(
            raw_runtime,
            TEST_THREAD_COUNT,
            TEST_THREAD_COUNT,
            {
                let before_pause_count = before_pause_count.clone();
                move || {
                    before_pause_count.fetch_add(1, Ordering::SeqCst);
                }
            },
        );
        let handle = runtime.handle().unwrap();

        handle.scale_pool_size(1);

        let deadline = Instant::now() + Duration::from_secs(3);
        while before_pause_count.load(Ordering::SeqCst) == 0 && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }

        assert_eq!(before_pause_count.load(Ordering::SeqCst), 1);
    }
}
