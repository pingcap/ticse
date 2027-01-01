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

//! Runs an HTTP/2 connection and its streams as one task.
//!
//! Hyper starts a task for each stream. A short request then wakes the
//! stream's task and its response wakes the connection's task, and each of
//! these can also wake a sleeping worker thread. In one task, both are function
//! calls.

use std::{
    future::Future,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU8, Ordering::SeqCst},
    },
    task::{Context, Poll, Wake, Waker},
};

use futures::{Stream, future::BoxFuture, stream::FuturesUnordered, task::AtomicWaker};
use hyper1::rt::Executor;
use tikv_util::init_task_local;

/// How often one poll looks again for work that it made itself, before the
/// worker's other tasks get a turn.
const MAX_ROUNDS: usize = 8;

/// Takes the streams of one connection.
#[derive(Clone, Default)]
pub(super) struct Streams(Arc<Mutex<Vec<BoxFuture<'static, ()>>>>);

impl<F: Future<Output = ()> + Send + 'static> Executor<F> for Streams {
    fn execute(&self, stream: F) {
        // Hyper calls this only from the connection's poll, which looks here
        // next. Reads record their region for the panic report.
        self.0
            .lock()
            .unwrap()
            .push(Box::pin(init_task_local(stream)));
    }
}

const IDLE: u8 = 0;
const POLLING: u8 = 1;
const WOKEN: u8 = 2;

/// Wakes the task, unless the task itself is running and will look again.
struct ConnWaker {
    state: AtomicU8,
    task: AtomicWaker,
}

impl Wake for ConnWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref()
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if self.state.swap(WOKEN, SeqCst) == IDLE {
            self.task.wake();
        }
    }
}

/// A connection and the streams it gave to [`Streams`]. Ends when all of them
/// have ended.
pub(super) struct ConnTask<C> {
    connection: Option<Pin<Box<C>>>,
    new: Streams,
    streams: FuturesUnordered<BoxFuture<'static, ()>>,
    state: Arc<ConnWaker>,
    waker: Waker,
}

impl<C: Future<Output = ()>> ConnTask<C> {
    pub(super) fn new(connection: C, new: Streams) -> Self {
        let state = Arc::new(ConnWaker {
            state: AtomicU8::new(IDLE),
            task: AtomicWaker::new(),
        });
        Self {
            connection: Some(Box::pin(connection)),
            new,
            streams: FuturesUnordered::new(),
            waker: state.clone().into(),
            state,
        }
    }

    /// Returns whether all is done.
    fn poll_once(&mut self) -> bool {
        let cx = &mut Context::from_waker(&self.waker);
        if let Some(connection) = &mut self.connection {
            if connection.as_mut().poll(cx).is_ready() {
                self.connection = None;
            }
        }
        self.streams.extend(self.new.0.lock().unwrap().drain(..));
        while let Poll::Ready(Some(())) = Pin::new(&mut self.streams).poll_next(cx) {}
        self.connection.is_none() && self.streams.is_empty()
    }
}

impl<C: Future<Output = ()>> Future for ConnTask<C> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        this.state.task.register(cx.waker());
        for _ in 0..MAX_ROUNDS {
            this.state.state.store(POLLING, SeqCst);
            if this.poll_once() {
                return Poll::Ready(());
            }
            if this
                .state
                .state
                .compare_exchange(POLLING, IDLE, SeqCst, SeqCst)
                .is_ok()
            {
                return Poll::Pending;
            }
        }
        // The state stays WOKEN, so later wakes know that this one is enough.
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}

#[cfg(test)]
mod tests {
    use std::{future::poll_fn, sync::atomic::AtomicUsize};

    use futures::channel::mpsc;

    use super::*;

    #[derive(Default)]
    struct Wakes(AtomicUsize);

    impl Wake for Wakes {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, SeqCst);
        }
    }

    #[test]
    fn test_request_and_response_need_one_poll() {
        // The connection passes numbers to its stream, which answers each.
        let (request, mut requests) = mpsc::unbounded::<u32>();
        let (to_stream, mut stream_in) = mpsc::unbounded::<u32>();
        let (answer, mut answers) = mpsc::unbounded::<u32>();
        let sent = Arc::new(Mutex::new(vec![]));
        let streams = Streams::default();
        let (executor, out) = (streams.clone(), sent.clone());
        let mut to_stream = Some(to_stream);
        let mut stream = Some(async move {
            while let Some(n) = futures::StreamExt::next(&mut stream_in).await {
                answer.unbounded_send(n + 1).unwrap();
            }
        });
        let connection = poll_fn(move |cx| {
            if let Some(stream) = stream.take() {
                executor.execute(stream);
            }
            while let Poll::Ready(Some(n)) = Pin::new(&mut answers).poll_next(cx) {
                out.lock().unwrap().push(n);
            }
            while let Poll::Ready(n) = Pin::new(&mut requests).poll_next(cx) {
                match n {
                    Some(n) => to_stream.as_ref().unwrap().unbounded_send(n).unwrap(),
                    None => {
                        to_stream.take();
                        return Poll::Ready(());
                    }
                }
            }
            Poll::Pending
        });
        let mut task = ConnTask::new(connection, streams);
        let wakes = Arc::new(Wakes::default());
        let waker = wakes.clone().into();
        let mut poll = || Pin::new(&mut task).poll(&mut Context::from_waker(&waker));

        assert!(poll().is_pending());
        assert_eq!(wakes.0.load(SeqCst), 0);
        for i in 0..3 {
            // Two requests at once need one wake.
            request.unbounded_send(10 * i).unwrap();
            request.unbounded_send(10 * i + 1).unwrap();
            assert_eq!(wakes.0.load(SeqCst), i as usize + 1);
            assert!(poll().is_pending());
            assert_eq!(wakes.0.load(SeqCst), i as usize + 1);
            assert_eq!(*sent.lock().unwrap(), [10 * i + 1, 10 * i + 2]);
            sent.lock().unwrap().clear();
        }
        drop(request);
        assert!(poll().is_ready());
    }

    #[test]
    fn test_busy_connection_lets_others_run() {
        let rounds = Arc::new(AtomicUsize::new(0));
        let count = rounds.clone();
        let connection = poll_fn(move |cx| {
            count.fetch_add(1, SeqCst);
            cx.waker().wake_by_ref();
            Poll::Pending
        });
        let mut task = ConnTask::new(connection, Streams::default());
        let wakes = Arc::new(Wakes::default());
        let waker = wakes.clone().into();
        for i in 1..=2 {
            assert!(
                Pin::new(&mut task)
                    .poll(&mut Context::from_waker(&waker))
                    .is_pending()
            );
            assert_eq!(rounds.load(SeqCst), i * MAX_ROUNDS);
            assert_eq!(wakes.0.load(SeqCst), i);
        }
    }

    #[test]
    fn test_streams_outlive_their_connection() {
        let streams = Streams::default();
        let (finish, finished) = futures::channel::oneshot::channel::<()>();
        streams.execute(async move {
            let _ = finished.await;
        });
        let task = ConnTask::new(async {}, streams);
        let task = std::thread::spawn(move || futures::executor::block_on(task));
        finish.send(()).unwrap();
        task.join().unwrap();
    }
}
