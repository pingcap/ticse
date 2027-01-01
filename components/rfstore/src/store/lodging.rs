// Copyright 2026 PingCAP, Inc.

//! Runs a store's Raft loop and apply tasks on threads that belong to someone
//! else, next to the network tasks and commands that feed them, so that a
//! write needs no hand-off to a thread between its steps.

use std::{
    future::poll_fn,
    sync::{Arc, Mutex},
    thread,
    time::{Duration, Instant},
};

use arc_swap::ArcSwapOption;
use futures::{future::BoxFuture, task::AtomicWaker};

use super::{
    ApplyContext,
    peer_worker::{ApplyFuture, LODGED_SLICE},
};

/// Starts a task on threads that belong to someone else.
pub type StoreTaskSpawner = Arc<dyn Fn(BoxFuture<'static, ()>) + Send + Sync>;

type NewApplyContext = Box<dyn Fn() -> ApplyContext + Send>;

/// The borrowed threads of one store, if any.
#[derive(Default)]
pub struct StoreLodging {
    raft: ArcSwapOption<StoreTaskSpawner>,
    apply: ArcSwapOption<StoreTaskSpawner>,
    /// Wakes the Raft loop while it waits on a borrowed thread.
    raft_waker: AtomicWaker,
    guests: Mutex<Guests>,
}

#[derive(Default)]
struct Guests {
    /// The borrowed threads the Raft loop is on.
    raft: Option<Arc<StoreTaskSpawner>>,
    /// Apply tasks on borrowed threads.
    apply: usize,
    create: Option<NewApplyContext>,
    /// Apply contexts that no running task holds. A borrowed thread serves
    /// many kinds of tasks, so a context belongs to a task's poll, not to
    /// the thread.
    idle: Vec<ApplyContext>,
}

impl StoreLodging {
    pub(crate) fn set_apply_context(&self, create: NewApplyContext) {
        self.guests.lock().unwrap().create = Some(create);
    }

    /// Forgets the apply contexts at the end of the store. They refer to the
    /// store's router, which refers to this.
    pub(crate) fn clear_apply_context(&self) {
        let mut guests = self.guests.lock().unwrap();
        guests.create = None;
        guests.idle.clear();
    }

    /// Moves the Raft loop to other threads, or back with `None`. Returns
    /// once the loop has left the threads it was on.
    pub fn lodge_raft(&self, spawner: Option<StoreTaskSpawner>) {
        self.raft.store(spawner.map(Arc::new));
        self.raft_waker.wake();
        loop {
            let on = self.guests.lock().unwrap().raft.clone();
            if on.is_none_or(|on| self.raft_stays(&on)) {
                return;
            }
            thread::sleep(Duration::from_millis(1));
        }
    }

    /// Moves the apply tasks to other threads, or back with `None`. Returns
    /// once no task is left on the threads given back.
    pub fn lodge_apply(&self, spawner: Option<StoreTaskSpawner>) {
        let lodged = spawner.is_some();
        self.apply.store(spawner.map(Arc::new));
        if lodged {
            return;
        }
        loop {
            let mut guests = self.guests.lock().unwrap();
            if guests.apply == 0 {
                guests.idle.clear();
                return;
            }
            drop(guests);
            thread::sleep(Duration::from_millis(1));
        }
    }

    /// Checks the Raft loop out to borrowed threads, if there are any.
    pub(crate) fn raft_leaves(&self) -> Option<Arc<StoreTaskSpawner>> {
        // Under the lock, so that `lodge_raft` can't miss the loop.
        let mut guests = self.guests.lock().unwrap();
        guests.raft = self.raft.load_full();
        guests.raft.clone()
    }

    pub(crate) fn raft_returned(&self) {
        self.guests.lock().unwrap().raft = None;
    }

    /// Whether the Raft loop, now on the threads of `on`, still belongs
    /// there.
    pub(crate) fn raft_stays(&self, on: &Arc<StoreTaskSpawner>) -> bool {
        self.raft
            .load()
            .as_ref()
            .is_some_and(|to| Arc::ptr_eq(to, on))
    }

    pub(crate) fn raft_waker(&self) -> &AtomicWaker {
        &self.raft_waker
    }

    /// Runs an apply task on the borrowed threads, or gives it back.
    pub(crate) fn spawn_apply(self: &Arc<Self>, apply: ApplyFuture) -> Result<(), ApplyFuture> {
        if self.apply.load().is_none() {
            return Err(apply);
        }
        // Under the lock, so that `lodge_apply(None)` can't miss this task.
        let mut guests = self.guests.lock().unwrap();
        let Some(spawn) = self.apply.load_full() else {
            return Err(apply);
        };
        guests.apply += 1;
        drop(guests);
        let task = Task(self.clone());
        spawn(Box::pin(tikv_util::init_task_local(async move {
            let task = task;
            poll_fn(|cx| {
                let mut ctx = task.0.context();
                let start = Instant::now();
                let res = apply.run(&mut ctx, || start.elapsed() >= LODGED_SLICE);
                task.0.guests.lock().unwrap().idle.push(ctx);
                if res.is_pending() {
                    // More messages wait; let the thread's other tasks run.
                    cx.waker().wake_by_ref();
                }
                res
            })
            .await
        })));
        Ok(())
    }

    fn context(&self) -> ApplyContext {
        let mut guests = self.guests.lock().unwrap();
        guests
            .idle
            .pop()
            .unwrap_or_else(|| guests.create.as_ref().unwrap()())
    }
}

struct Task(Arc<StoreLodging>);

impl Drop for Task {
    fn drop(&mut self) {
        self.0.guests.lock().unwrap().apply -= 1;
    }
}
