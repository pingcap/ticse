// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    cell::RefCell,
    sync::{Arc, Mutex, atomic::AtomicBool},
    time::Duration,
};

use collections::HashMap;
use crossbeam::atomic::AtomicCell;
use tikv_util::{
    poll_watch::{Stopwatch, WORKS, Work},
    shared_cpu::PollTimes,
    sys::thread::Pid,
};

use crate::{MAX_SUMMARY_RECORDS_LEN, SummaryTagKey, TagInfos, model::SummaryRecord};

thread_local! {
    /// `STORAGE` is a thread-localized instance of [LocalStorage].
    pub static STORAGE: RefCell<LocalStorage> = RefCell::new(LocalStorage::default());
}

/// `LocalStorage` is a thread-local structure that contains all necessary data
/// of submodules.
///
/// In order to facilitate mutual reference, the thread-local data of all
/// sub-modules need to be stored centrally in `LocalStorage`.
#[derive(Clone, Default)]
pub struct LocalStorage {
    pub registered: bool,
    pub register_failed_times: u32,
    pub is_set: bool,
    pub attached_tag: SharedTagInfos,
    /// Set on a thread that several kinds of work share.
    pub shared: Option<SharedUse>,
    pub summary_enable: Arc<AtomicBool>,
    pub summary_cur_record: Arc<SummaryRecord>,
    pub(crate) summary_records: Arc<Mutex<HashMap<SummaryTagKey, SummaryRecord>>>,
}

/// Tells which tags the polls on a shared thread worked for.
///
/// Its polls are short and of all kinds, so the tag that is attached when the
/// recorder looks doesn't stand for the time since it last looked.
#[derive(Clone)]
pub struct SharedUse {
    pub(crate) polls: Arc<PollTimes>,
    /// Steps of attached time by tag and kind of work.
    pub(crate) steps: Arc<Mutex<StepsByTag>>,
    /// Runs while a tag is attached.
    watch: Option<Stopwatch>,
    /// Attached time that doesn't fill a step yet, by kind of work.
    rest: [Duration; WORKS.len()],
}

pub(crate) type StepsByTag = HashMap<(Arc<TagInfos>, Work), u32>;

impl SharedUse {
    /// Only the tag that completes a step is charged, with all of it. Over
    /// many steps that gives each tag its share, for one entry per step
    /// instead of one per request.
    pub(crate) const STEP: Duration = Duration::from_millis(5);

    pub(crate) fn new(polls: Arc<PollTimes>) -> Self {
        Self {
            polls,
            steps: Default::default(),
            watch: None,
            rest: Default::default(),
        }
    }

    pub(crate) fn attached(&mut self) {
        self.watch = Stopwatch::start();
    }

    pub(crate) fn detached(&mut self, tag: &Arc<TagInfos>) {
        if let Some((work, time)) = self.watch.take().map(Stopwatch::stop) {
            self.charge(tag, work, time);
        }
    }

    pub(crate) fn charge(&mut self, tag: &Arc<TagInfos>, work: Work, time: Duration) {
        let rest = &mut self.rest[work as usize];
        *rest += time;
        if *rest < Self::STEP {
            return;
        }
        let steps = rest.as_nanos() / Self::STEP.as_nanos();
        *rest -= Self::STEP * steps as u32;
        let mut by_tag = self.steps.lock().unwrap();
        // The recorder may be gone.
        if by_tag.len() < MAX_SUMMARY_RECORDS_LEN {
            *by_tag.entry((tag.clone(), work)).or_default() += steps as u32;
        }
    }
}

/// This structure is transmitted as a event in [Scheduler] of [Recorder].
///
/// See [ResourceTagFactory::register_local_storage] for more information.
#[derive(Clone)]
pub struct LocalStorageRef {
    pub id: Pid,
    pub storage: LocalStorage,
}

#[derive(Clone, Default)]
pub struct SharedTagInfos {
    tag: Arc<AtomicCell<Option<Arc<TagInfos>>>>,
}

impl SharedTagInfos {
    pub fn new(tag: Arc<TagInfos>) -> Self {
        Self {
            tag: Arc::new(AtomicCell::new(Some(tag))),
        }
    }

    pub fn swap(&self, tag: Option<Arc<TagInfos>>) -> Option<Arc<TagInfos>> {
        self.tag.swap(tag)
    }

    pub fn load_full(&self) -> Option<Arc<TagInfos>> {
        self.tag.swap(None).map(|t| {
            let r = t.clone();
            assert!(self.tag.swap(Some(t)).is_none());
            r
        })
    }
}
