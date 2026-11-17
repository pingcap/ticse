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

//! Cancellation at synchronous columnar/FFI boundaries. A scope owns its token;
//! no C++ pointers are retained by futures or background workers. After a read
//! is interrupted its reader must be dropped, rather than reused.

use std::{cell::RefCell, future::Future, marker::PhantomData, rc::Rc};

use tokio::runtime::Handle;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Default)]
/// An owned cancellation signal, safe to clone into detached Rust work.
pub struct Cancellation(CancellationToken);

thread_local! {
    static CURRENT: RefCell<Cancellation> = RefCell::new(Cancellation::default());
}

impl Cancellation {
    /// Cancellation of a child does not cancel its parent or sibling readers.
    pub fn child(&self) -> Self {
        Self(self.0.child_token())
    }

    /// Idempotently interrupt all waits using this token.
    pub fn cancel(&self) {
        self.0.cancel();
    }

    /// Fail if the query was cancelled.
    pub fn check(&self) -> crate::Result<()> {
        if self.0.is_cancelled() {
            Err(cancelled_error())
        } else {
            Ok(())
        }
    }

    /// Clone the token installed at the synchronous calling boundary.
    pub fn current() -> Self {
        CURRENT.with(|current| current.borrow().clone())
    }

    /// Installs a token on this thread until the returned scope is dropped.
    pub fn enter(&self) -> Scope {
        Scope {
            previous: CURRENT.with(|current| current.replace(self.clone())),
            _thread_bound: PhantomData,
        }
    }
}

/// Restores a thread's previous token; must be dropped on the entering thread.
pub struct Scope {
    previous: Cancellation,
    _thread_bound: PhantomData<Rc<()>>,
}

impl Drop for Scope {
    fn drop(&mut self) {
        CURRENT.with(|current| current.replace(self.previous.clone()));
    }
}

fn cancelled_error() -> crate::Error {
    crate::Error::Other("columnar query cancelled".into())
}

/// Capture the current scope before moving the future onto a runtime.
/// Cancellation wakes the waiter even when the read future never wakes up.
pub fn cancellable<F: Future>(future: F) -> impl Future<Output = crate::Result<F::Output>> {
    let cancellation = Cancellation::current();
    async move {
        cancellation.check()?;
        tokio::select! {
            biased;
            _ = cancellation.0.cancelled() => Err(cancelled_error()),
            result = future => {
                cancellation.check()?;
                Ok(result)
            }
        }
    }
}

/// Drive a fallible read on its runtime, dropping its future on cancellation.
pub fn block_on<T, E: Into<crate::Error>>(
    runtime: &Handle,
    future: impl Future<Output = Result<T, E>>,
) -> crate::Result<T> {
    runtime.block_on(cancellable(future))?.map_err(Into::into)
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        time::Duration,
    };

    use super::*;

    #[test]
    fn cancelled_pending_read_drops_future_and_restores_scope() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let token = Cancellation::default();
        let child = token.child();
        let sibling = token.child();
        sibling.cancel();
        token.check().unwrap();
        child.check().unwrap();
        let scope = child.enter();
        let (tx, rx) = std::sync::mpsc::channel();
        let canceller = std::thread::spawn(move || {
            rx.recv().unwrap();
            token.cancel();
        });
        struct Dropped(Arc<AtomicBool>);
        impl Drop for Dropped {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Release);
            }
        }
        let dropped = Arc::new(AtomicBool::new(false));
        let guard = Dropped(dropped.clone());
        let read = cancellable(async move {
            let _guard = guard;
            tx.send(()).unwrap();
            std::future::pending::<()>().await;
        });
        let result = runtime
            .block_on(async { tokio::time::timeout(Duration::from_secs(3), read).await })
            .expect("cancellation must interrupt the pending read");
        canceller.join().unwrap();
        assert!(result.is_err());
        assert!(dropped.load(Ordering::Acquire));
        assert!(Cancellation::current().check().is_err());
        drop(scope);
        Cancellation::current().check().unwrap();
    }
}
