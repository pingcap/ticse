// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{sync::Arc, time::Duration};

use super::{KeyspaceGroupKey, YatpDispatchContext};
use crate::fairness::FairnessRecorder;

/// Keyspace accounting behind [`KeyspaceFairnessRecorder`].
///
/// Virtual time is charged to scheduling groups, while usage reports and
/// routing are keyed by keyspace.
pub trait KeyspaceFairnessLedger: FairnessRecorder<KeyspaceGroupKey> {
    /// Returns the group that currently schedules `keyspace_id`.
    fn route(&self, keyspace_id: u32) -> KeyspaceGroupKey;

    /// Records the measured usage of one poll of `keyspace_id`, independent
    /// of virtual time.
    fn record_usage(&self, keyspace_id: u32, used_us: u64);
}

/// Charges one keyspace for synchronous future polls, independently of request
/// metrics and CPU admission. Suspended time between polls is never charged.
pub struct KeyspaceFairnessRecorder {
    keyspace_id: u32,
    ledger: Arc<dyn KeyspaceFairnessLedger>,
    use_wall_time: bool,
    slice_precharge_us: u64,
    max_time_slice: Duration,
}

impl KeyspaceFairnessRecorder {
    /// Snapshots the accounting policy and cooperative time slice for one task.
    pub fn new(
        keyspace_id: u32,
        ledger: Arc<dyn KeyspaceFairnessLedger>,
        use_wall_time: bool,
        slice_precharge_us: u64,
        max_time_slice: Duration,
    ) -> Self {
        Self {
            keyspace_id,
            ledger,
            use_wall_time,
            slice_precharge_us,
            max_time_slice,
        }
    }

    /// Returns the task's wall-time slice, installed separately for each poll.
    pub fn max_time_slice(&self) -> Duration {
        self.max_time_slice
    }

    /// Starts accounting one poll and reserves virtual time before it, so
    /// concurrent workers can see the keyspace's in-progress work before the
    /// actual poll duration is known.
    ///
    /// The poll is charged to the group the current dispatch popped the task
    /// from, so a membership change during or after queuing cannot move the
    /// charge to a group that did not schedule it. Outside a keyspace
    /// fair-queue dispatch, the keyspace's current group is charged.
    #[inline]
    pub fn precharge(&self) -> PollCharge<'_> {
        let group = YatpDispatchContext::with_tls(|ctx| ctx.and_then(|ctx| ctx.fair_queue_group()))
            .unwrap_or_else(|| self.ledger.route(self.keyspace_id));
        if self.slice_precharge_us > 0 {
            self.ledger.increase_vt(group, self.slice_precharge_us);
        }
        PollCharge {
            recorder: self,
            group,
        }
    }
}

/// The virtual-time reservation of one poll.
///
/// Complete it once with the poll's measured time, including polls that return
/// `Pending`. A poll that unwinds drops its charge without completing it, so
/// the precharge stays as that poll's cost and no usage is reported.
#[must_use = "complete the charge with the poll's measured time"]
pub struct PollCharge<'a> {
    recorder: &'a KeyspaceFairnessRecorder,
    /// Group charged for this poll.
    group: KeyspaceGroupKey,
}

impl PollCharge<'_> {
    /// Reconciles the reservation with the CPU or wall time of this poll only,
    /// and reports the same measured usage to the ledger.
    #[inline]
    pub fn complete(self, cpu_time: Duration, wall_time: Duration) {
        let recorder = self.recorder;
        let used_us = if recorder.use_wall_time {
            wall_time
        } else {
            cpu_time
        }
        .as_micros() as u64;
        recorder.ledger.record_usage(recorder.keyspace_id, used_us);
        let precharge_us = recorder.slice_precharge_us;
        if used_us >= precharge_us {
            let extra_used_us = used_us - precharge_us;
            if extra_used_us > 0 {
                recorder.ledger.increase_vt(self.group, extra_used_us);
            }
        } else {
            recorder
                .ledger
                .decrease_vt(self.group, precharge_us - used_us);
        }
    }
}
