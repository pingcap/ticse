// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ScanPriority {
    Low,
    High,
}

impl ScanPriority {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            ScanPriority::Low => "low",
            ScanPriority::High => "high",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ScanSlotKind {
    Normal,
    EmergencyHigh,
}

impl ScanSlotKind {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            ScanSlotKind::Normal => "normal",
            ScanSlotKind::EmergencyHigh => "emergency_high",
        }
    }
}

pub(crate) struct ScanJob<T> {
    pub(crate) priority: ScanPriority,
    pub(crate) region_id: u64,
    pub(crate) request_id: u64,
    enqueue_at: Instant,
    pub(crate) payload: T,
}

impl<T> ScanJob<T> {
    pub(crate) fn new(
        priority: ScanPriority,
        region_id: u64,
        request_id: u64,
        payload: T,
    ) -> ScanJob<T> {
        ScanJob {
            priority,
            region_id,
            request_id,
            enqueue_at: Instant::now(),
            payload,
        }
    }

    pub(crate) fn dispatch_latency(&self) -> Duration {
        self.enqueue_at.elapsed()
    }

    pub(crate) fn into_parts(self) -> (ScanPriority, u64, u64, T, Duration) {
        let latency = self.dispatch_latency();
        (
            self.priority,
            self.region_id,
            self.request_id,
            self.payload,
            latency,
        )
    }
}

pub(crate) struct DispatchedScanJob<T> {
    pub(crate) job: ScanJob<T>,
    pub(crate) slot_kind: ScanSlotKind,
}

pub(crate) struct ScanScheduler<T> {
    high_queue: VecDeque<ScanJob<T>>,
    low_queue: VecDeque<ScanJob<T>>,
    normal_running: usize,
    emergency_high_running: usize,
    normal_slots: usize,
    emergency_high_slots: usize,
}

impl<T> ScanScheduler<T> {
    pub(crate) fn new(normal_slots: usize, emergency_high_slots: usize) -> ScanScheduler<T> {
        ScanScheduler {
            high_queue: VecDeque::new(),
            low_queue: VecDeque::new(),
            normal_running: 0,
            emergency_high_running: 0,
            normal_slots,
            emergency_high_slots,
        }
    }

    pub(crate) fn update_limits(&mut self, normal_slots: usize, emergency_high_slots: usize) {
        self.normal_slots = normal_slots;
        self.emergency_high_slots = emergency_high_slots;
    }

    pub(crate) fn submit(&mut self, job: ScanJob<T>) {
        match job.priority {
            ScanPriority::High => self.high_queue.push_back(job),
            ScanPriority::Low => self.low_queue.push_back(job),
        }
    }

    pub(crate) fn remove_queued<F>(&mut self, mut should_remove: F) -> Vec<ScanJob<T>>
    where
        F: FnMut(&ScanJob<T>) -> bool,
    {
        let mut removed = Vec::new();
        Self::remove_queued_from(&mut self.high_queue, &mut should_remove, &mut removed);
        Self::remove_queued_from(&mut self.low_queue, &mut should_remove, &mut removed);
        removed
    }

    fn remove_queued_from<F>(
        queue: &mut VecDeque<ScanJob<T>>,
        should_remove: &mut F,
        removed: &mut Vec<ScanJob<T>>,
    ) where
        F: FnMut(&ScanJob<T>) -> bool,
    {
        for _ in 0..queue.len() {
            let job = queue.pop_front().unwrap();
            if should_remove(&job) {
                removed.push(job);
            } else {
                queue.push_back(job);
            }
        }
    }

    pub(crate) fn dispatch_ready(&mut self) -> Vec<DispatchedScanJob<T>> {
        let mut jobs = Vec::new();
        while self.normal_running < self.normal_slots {
            if let Some(job) = self.high_queue.pop_front() {
                self.normal_running += 1;
                jobs.push(DispatchedScanJob {
                    job,
                    slot_kind: ScanSlotKind::Normal,
                });
                continue;
            }
            if let Some(job) = self.low_queue.pop_front() {
                self.normal_running += 1;
                jobs.push(DispatchedScanJob {
                    job,
                    slot_kind: ScanSlotKind::Normal,
                });
                continue;
            }
            break;
        }

        while self.emergency_high_running < self.emergency_high_slots {
            // After a config shrink, normal running jobs can temporarily exceed
            // the new limit. Do not add emergency work until the normal count
            // drains back to the configured saturation point.
            if self.normal_running != self.normal_slots {
                break;
            }
            if let Some(job) = self.high_queue.pop_front() {
                self.emergency_high_running += 1;
                jobs.push(DispatchedScanJob {
                    job,
                    slot_kind: ScanSlotKind::EmergencyHigh,
                });
                continue;
            }
            break;
        }
        jobs
    }

    pub(crate) fn finish(&mut self, slot_kind: ScanSlotKind) {
        match slot_kind {
            ScanSlotKind::Normal => {
                debug_assert!(self.normal_running > 0);
                self.normal_running = self.normal_running.saturating_sub(1);
            }
            ScanSlotKind::EmergencyHigh => {
                debug_assert!(self.emergency_high_running > 0);
                self.emergency_high_running = self.emergency_high_running.saturating_sub(1);
            }
        }
    }

    pub(crate) fn queued_len(&self, priority: ScanPriority) -> usize {
        match priority {
            ScanPriority::Low => self.low_queue.len(),
            ScanPriority::High => self.high_queue.len(),
        }
    }

    pub(crate) fn running(&self, slot_kind: ScanSlotKind) -> usize {
        match slot_kind {
            ScanSlotKind::Normal => self.normal_running,
            ScanSlotKind::EmergencyHigh => self.emergency_high_running,
        }
    }

    #[cfg(test)]
    pub(crate) fn normal_slots(&self) -> usize {
        self.normal_slots
    }

    #[cfg(test)]
    pub(crate) fn emergency_high_slots(&self) -> usize {
        self.emergency_high_slots
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn job(priority: ScanPriority, request_id: u64) -> ScanJob<u64> {
        ScanJob::new(priority, request_id, request_id, request_id)
    }

    fn dispatch_payloads(scheduler: &mut ScanScheduler<u64>) -> Vec<(u64, ScanSlotKind)> {
        scheduler
            .dispatch_ready()
            .into_iter()
            .map(|dispatched| (dispatched.job.payload, dispatched.slot_kind))
            .collect()
    }

    #[test]
    fn test_low_jobs_fill_normal_slots() {
        let mut scheduler = ScanScheduler::new(2, 1);
        scheduler.submit(job(ScanPriority::Low, 1));
        scheduler.submit(job(ScanPriority::Low, 2));
        scheduler.submit(job(ScanPriority::Low, 3));

        assert_eq!(
            dispatch_payloads(&mut scheduler),
            vec![(1, ScanSlotKind::Normal), (2, ScanSlotKind::Normal)]
        );
        assert_eq!(scheduler.running(ScanSlotKind::Normal), 2);
        assert_eq!(scheduler.queued_len(ScanPriority::Low), 1);
    }

    #[test]
    fn test_high_job_uses_normal_slot_when_available() {
        let mut scheduler = ScanScheduler::new(2, 1);
        scheduler.submit(job(ScanPriority::High, 1));

        assert_eq!(
            dispatch_payloads(&mut scheduler),
            vec![(1, ScanSlotKind::Normal)]
        );
        assert_eq!(scheduler.running(ScanSlotKind::EmergencyHigh), 0);
    }

    #[test]
    fn test_high_job_dispatches_before_queued_low_job() {
        let mut scheduler = ScanScheduler::new(1, 0);
        scheduler.submit(job(ScanPriority::Low, 1));
        assert_eq!(
            dispatch_payloads(&mut scheduler),
            vec![(1, ScanSlotKind::Normal)]
        );

        scheduler.submit(job(ScanPriority::Low, 2));
        scheduler.submit(job(ScanPriority::High, 3));
        scheduler.finish(ScanSlotKind::Normal);

        assert_eq!(
            dispatch_payloads(&mut scheduler),
            vec![(3, ScanSlotKind::Normal)]
        );
        assert_eq!(scheduler.queued_len(ScanPriority::Low), 1);
    }

    #[test]
    fn test_high_job_uses_emergency_slot_when_normal_slots_are_full() {
        let mut scheduler = ScanScheduler::new(2, 1);
        scheduler.submit(job(ScanPriority::Low, 1));
        scheduler.submit(job(ScanPriority::Low, 2));
        assert_eq!(dispatch_payloads(&mut scheduler).len(), 2);

        scheduler.submit(job(ScanPriority::High, 3));

        assert_eq!(
            dispatch_payloads(&mut scheduler),
            vec![(3, ScanSlotKind::EmergencyHigh)]
        );
        assert_eq!(scheduler.running(ScanSlotKind::Normal), 2);
        assert_eq!(scheduler.running(ScanSlotKind::EmergencyHigh), 1);
    }

    #[test]
    fn test_emergency_slot_never_runs_low_job() {
        let mut scheduler = ScanScheduler::new(1, 1);
        scheduler.submit(job(ScanPriority::Low, 1));
        assert_eq!(dispatch_payloads(&mut scheduler).len(), 1);

        scheduler.submit(job(ScanPriority::Low, 2));

        assert!(dispatch_payloads(&mut scheduler).is_empty());
        assert_eq!(scheduler.queued_len(ScanPriority::Low), 1);
    }

    #[test]
    fn test_remove_queued_jobs_preserves_priority_order() {
        let mut scheduler = ScanScheduler::new(0, 0);
        scheduler.submit(job(ScanPriority::Low, 1));
        scheduler.submit(job(ScanPriority::Low, 2));
        scheduler.submit(job(ScanPriority::High, 3));
        scheduler.submit(job(ScanPriority::High, 4));

        let removed = scheduler
            .remove_queued(|job| job.request_id % 2 == 0)
            .into_iter()
            .map(|job| job.request_id)
            .collect::<Vec<_>>();
        assert_eq!(removed, vec![4, 2]);

        scheduler.update_limits(2, 0);
        assert_eq!(
            dispatch_payloads(&mut scheduler),
            vec![(3, ScanSlotKind::Normal), (1, ScanSlotKind::Normal)]
        );
    }

    #[test]
    fn test_zero_emergency_slots_disable_active_scan_expansion() {
        let mut scheduler = ScanScheduler::new(1, 0);
        scheduler.submit(job(ScanPriority::Low, 1));
        assert_eq!(dispatch_payloads(&mut scheduler).len(), 1);

        scheduler.submit(job(ScanPriority::High, 2));

        assert!(dispatch_payloads(&mut scheduler).is_empty());
        scheduler.finish(ScanSlotKind::Normal);
        assert_eq!(
            dispatch_payloads(&mut scheduler),
            vec![(2, ScanSlotKind::Normal)]
        );
    }

    #[test]
    fn test_shrinking_limits_does_not_panic_when_running_exceeds_limit() {
        let mut scheduler = ScanScheduler::new(2, 1);
        scheduler.submit(job(ScanPriority::Low, 1));
        scheduler.submit(job(ScanPriority::Low, 2));
        assert_eq!(dispatch_payloads(&mut scheduler).len(), 2);
        scheduler.submit(job(ScanPriority::High, 3));
        assert_eq!(
            dispatch_payloads(&mut scheduler),
            vec![(3, ScanSlotKind::EmergencyHigh)]
        );

        scheduler.update_limits(1, 0);
        scheduler.submit(job(ScanPriority::High, 4));

        assert!(dispatch_payloads(&mut scheduler).is_empty());
        scheduler.finish(ScanSlotKind::EmergencyHigh);
        scheduler.finish(ScanSlotKind::Normal);
        assert!(dispatch_payloads(&mut scheduler).is_empty());
        scheduler.finish(ScanSlotKind::Normal);
        assert_eq!(
            dispatch_payloads(&mut scheduler),
            vec![(4, ScanSlotKind::Normal)]
        );
    }

    #[test]
    fn test_emergency_slot_waits_when_normal_running_exceeds_shrunk_limit() {
        let mut scheduler = ScanScheduler::new(2, 0);
        scheduler.submit(job(ScanPriority::Low, 1));
        scheduler.submit(job(ScanPriority::Low, 2));
        assert_eq!(dispatch_payloads(&mut scheduler).len(), 2);

        scheduler.update_limits(1, 1);
        scheduler.submit(job(ScanPriority::High, 3));

        assert!(dispatch_payloads(&mut scheduler).is_empty());
        scheduler.finish(ScanSlotKind::Normal);
        assert_eq!(
            dispatch_payloads(&mut scheduler),
            vec![(3, ScanSlotKind::EmergencyHigh)]
        );
    }
}
