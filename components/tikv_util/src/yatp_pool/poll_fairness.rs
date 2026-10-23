// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{sync::Arc, time::Duration};

use crate::fairness::FairnessRecorder;

/// Charges one keyspace for synchronous future polls, independently of request
/// metrics and CPU admission. Suspended time between polls is never charged.
pub struct KeyspaceFairnessRecorder {
    keyspace_id: u32,
    recorder: Arc<dyn FairnessRecorder<u32>>,
    use_wall_time: bool,
    slice_precharge_us: u64,
    max_time_slice: Duration,
}

impl KeyspaceFairnessRecorder {
    /// Snapshots the accounting policy and cooperative time slice for one task.
    pub fn new(
        keyspace_id: u32,
        recorder: Arc<dyn FairnessRecorder<u32>>,
        use_wall_time: bool,
        slice_precharge_us: u64,
        max_time_slice: Duration,
    ) -> Self {
        Self {
            keyspace_id,
            recorder,
            use_wall_time,
            slice_precharge_us,
            max_time_slice,
        }
    }

    /// Returns the task's wall-time slice, installed separately for each poll.
    pub fn max_time_slice(&self) -> Duration {
        self.max_time_slice
    }

    /// Reserves virtual time before polling so concurrent workers can see the
    /// keyspace's in-progress work before the actual poll duration is known.
    #[inline]
    pub fn precharge(&self) {
        if self.slice_precharge_us > 0 {
            self.recorder
                .increase_vt(self.keyspace_id, self.slice_precharge_us);
        }
    }

    /// Reconciles the reservation with the CPU or wall time of this poll only,
    /// and reports the same measured usage to the recorder.
    #[inline]
    pub fn observe_poll(&self, cpu_time: Duration, wall_time: Duration) {
        let used_us = if self.use_wall_time {
            wall_time
        } else {
            cpu_time
        }
        .as_micros() as u64;
        self.recorder.record_usage(self.keyspace_id, used_us);
        if used_us >= self.slice_precharge_us {
            let extra_used_us = used_us - self.slice_precharge_us;
            if extra_used_us > 0 {
                self.recorder.increase_vt(self.keyspace_id, extra_used_us);
            }
        } else {
            self.recorder
                .decrease_vt(self.keyspace_id, self.slice_precharge_us - used_us);
        }
    }
}
