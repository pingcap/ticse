// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use core::fmt;
use std::borrow::Cow;

use tikv_util::worker::Runnable;

use crate::store::PeerTag;

pub struct Task {
    tag: PeerTag,
    description: Cow<'static, str>,
    cb: Box<dyn FnOnce() + Send>,
}

impl Task {
    pub fn new<F>(tag: PeerTag, description: Cow<'static, str>, cb: F) -> Self
    where
        F: FnOnce() + Send + 'static,
    {
        Task {
            tag,
            description,
            cb: Box::new(cb),
        }
    }

    pub(crate) fn run(self) {
        (self.cb)();
    }
}

impl fmt::Display for Task {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ApplyAuxTask {} {}", self.tag, self.description)
    }
}

pub struct Runner;

impl Runnable for Runner {
    type Task = Task;

    fn run(&mut self, task: Task) {
        task.run();
    }
}
