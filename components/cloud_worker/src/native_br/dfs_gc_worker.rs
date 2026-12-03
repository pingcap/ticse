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

use std::{sync::Arc, thread, time::Duration};

use chrono::{DateTime, TimeDelta, Utc};
use dfs_gc::{DFS_GC_MIN_START_TIME_SAFE_INTERVAL, GcOptions, run_gc};
use serde::{Deserialize, Serialize};
use tikv_util::{config::ReadableDuration, info, sys::thread::StdThreadBuildWrapper, warn};

use super::BrContext;
use crate::worker_limiter::WorkerLifecycle;

const UTC_RECHECK_INTERVAL: Duration = Duration::from_secs(30);

/// Startup configuration for the designated worker's DFS garbage collector.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default, rename_all = "kebab-case")]
pub struct DfsGcConfig {
    /// Minutes between passes, anchored at 00:15 UTC on the startup date.
    /// Zero disables the worker.
    pub interval_minutes: u32,
    /// Protect files modified within this window before each pass.
    pub start_time_safe_interval: ReadableDuration,
}

impl Default for DfsGcConfig {
    fn default() -> Self {
        Self {
            interval_minutes: 0,
            start_time_safe_interval: ReadableDuration::days(1),
        }
    }
}

impl DfsGcConfig {
    pub(crate) fn validate(&self) -> Result<(), &'static str> {
        if self.start_time_safe_interval.0 < DFS_GC_MIN_START_TIME_SAFE_INTERVAL {
            return Err("dfsgc.start-time-safe-interval must be at least 30m");
        }
        TimeDelta::from_std(self.start_time_safe_interval.0)
            .ok()
            .and_then(|window| Utc::now().checked_sub_signed(window))
            .ok_or("dfsgc.start-time-safe-interval is out of range")?;
        Ok(())
    }
}

/// First cadence slot strictly after an execution, skipping missed slots.
fn next_slot(slot: DateTime<Utc>, interval: TimeDelta, now: DateTime<Utc>) -> DateTime<Utc> {
    let elapsed = (now - slot).num_seconds().max(0);
    slot + TimeDelta::seconds((elapsed / interval.num_seconds() + 1) * interval.num_seconds())
}

fn first_slot(startup: DateTime<Utc>, interval: TimeDelta) -> DateTime<Utc> {
    let anchor = startup
        .date_naive()
        .and_hms_opt(0, 15, 0)
        .unwrap()
        .and_utc();
    if startup <= anchor {
        return anchor;
    }
    let elapsed = (startup - anchor).num_seconds();
    let remainder = elapsed % interval.num_seconds();
    let slot = anchor + TimeDelta::seconds(elapsed - remainder);
    if slot == startup {
        slot
    } else {
        slot + interval
    }
}

pub(crate) fn start_dfs_gc_worker(
    context: Arc<BrContext>,
    config: DfsGcConfig,
    lifecycle: WorkerLifecycle,
) {
    if config.interval_minutes == 0 {
        return;
    }
    let interval = TimeDelta::minutes(i64::from(config.interval_minutes));
    let due = first_slot(Utc::now(), interval);
    thread::Builder::new()
        .name("dfs-gc-worker".into())
        .spawn_wrapper(move || {
            run(
                &context,
                &lifecycle,
                due,
                interval,
                config.start_time_safe_interval,
            )
        })
        .unwrap();
}

/// Bound the monotonic wait so a wall-clock adjustment is noticed promptly.
fn wait_duration(due: DateTime<Utc>, now: DateTime<Utc>) -> Duration {
    (due - now)
        .to_std()
        .unwrap_or_default()
        .min(UTC_RECHECK_INTERVAL)
}

fn run(
    context: &BrContext,
    lifecycle: &WorkerLifecycle,
    mut due: DateTime<Utc>,
    interval: TimeDelta,
    safe_interval: ReadableDuration,
) {
    loop {
        let wait = wait_duration(due, Utc::now());
        if !wait.is_zero() {
            if lifecycle.wait_closed_timeout(wait) {
                return;
            }
            continue;
        }
        // A closing worker abandons a queued pass. An admitted pass holds
        // both guards until all of its blocking DFS work has finished.
        let guard = futures::executor::block_on(async {
            tokio::select! {
                _ = lifecycle.closed() => None,
                guard = context.online_pack_gc_lock.write() => Some(guard),
            }
        });
        let Some(_guard) = guard else { return };
        let Some(_work) = lifecycle.try_admit() else {
            return;
        };
        info!("scheduled DFS GC started"; "scheduled_at" => %due,
            "start_time_safe_interval" => %safe_interval);
        match run_gc(
            context.pd_client.clone(),
            context.dfs.clone(),
            context.data_dir.join("dfsgc.progress"),
            GcOptions::scheduled(safe_interval.0),
        ) {
            Ok(()) => info!("scheduled DFS GC completed"; "scheduled_at" => %due),
            Err(err) => {
                warn!("scheduled DFS GC failed"; "scheduled_at" => %due, "err" => ?err)
            }
        }
        due = next_slot(due, interval, Utc::now());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_gc_wait_tracks_adjusted_utc_deadline() {
        let due = "2026-12-03T00:15:00Z".parse().unwrap();
        assert_eq!(
            wait_duration(due, due - TimeDelta::hours(1)),
            Duration::from_secs(30)
        );
        assert_eq!(
            wait_duration(due, due - TimeDelta::milliseconds(250)),
            Duration::from_millis(250)
        );
        assert_eq!(wait_duration(due, due), Duration::ZERO);
        assert_eq!(
            wait_duration(due, due + TimeDelta::minutes(10)),
            Duration::ZERO
        );
    }

    #[test]
    fn test_gc_slots_follow_startup_day_anchor_across_midnight() {
        let interval = TimeDelta::minutes(100);
        let time = |text: &str| text.parse::<DateTime<Utc>>().unwrap();
        for (startup, expected) in [
            ("2026-12-02T00:10:00Z", "2026-12-02T00:15:00Z"),
            ("2026-12-02T00:15:00Z", "2026-12-02T00:15:00Z"),
            ("2026-12-02T01:55:00Z", "2026-12-02T01:55:00Z"),
            ("2026-12-02T01:55:00.001Z", "2026-12-02T03:35:00Z"),
            ("2026-12-02T23:59:00Z", "2026-12-03T01:15:00Z"),
        ] {
            assert_eq!(first_slot(time(startup), interval), time(expected));
        }
        assert_eq!(
            next_slot(
                time("2026-12-02T00:15:00Z"),
                interval,
                time("2026-12-03T01:15:30Z")
            ),
            time("2026-12-03T02:55:00Z"),
        );
    }

    #[test]
    fn test_gc_waits_for_pack_and_holds_exclusive_lock_during_inventory() {
        use std::{
            sync::mpsc,
            time::{Duration, Instant},
        };

        struct Inventory {
            pack_lock: Arc<tokio::sync::RwLock<()>>,
            observed: mpsc::Sender<bool>,
        }
        impl security::GetSecurityManager for Inventory {}
        impl pd_client::PdClient for Inventory {
            fn get_all_stores_async(
                &self,
                _: bool,
            ) -> pd_client::PdFuture<Vec<kvproto::metapb::Store>> {
                self.observed
                    .send(self.pack_lock.try_read().is_err())
                    .unwrap();
                Box::pin(std::future::ready(Err(pd_client::Error::Other(
                    tikv_util::box_err!("inventory unavailable"),
                ))))
            }
        }

        let (mut br, _dir) = super::super::tests::new_test_br_manager("1h");
        let pack_lock = br.context.online_pack_gc_lock.clone();
        let (observed, result) = mpsc::channel();
        Arc::get_mut(&mut br.context).unwrap().pd_client = Arc::new(Inventory {
            pack_lock: pack_lock.clone(),
            observed,
        });
        let lifecycle = WorkerLifecycle::default();
        let pack = pack_lock.blocking_read();
        thread::scope(|scope| {
            let _shutdown = lifecycle.close_on_drop();
            let gc = scope.spawn(|| {
                run(
                    &br.context,
                    &lifecycle,
                    Utc::now(),
                    TimeDelta::days(1),
                    ReadableDuration::days(1),
                )
            });
            let deadline = Instant::now() + Duration::from_secs(5);
            while pack_lock.try_read().is_ok() {
                assert!(
                    Instant::now() < deadline,
                    "GC did not queue for the pack lock"
                );
                thread::yield_now();
            }
            assert_eq!(result.try_recv(), Err(mpsc::TryRecvError::Empty));
            drop(pack);
            assert!(result.recv_timeout(Duration::from_secs(5)).unwrap());
            lifecycle.close();
            gc.join().unwrap();
        });
        drop(pack_lock.try_read().unwrap());
    }

    #[test]
    fn test_gc_config_defaults_and_validates_protection_window() {
        let config: crate::Config = toml::from_str("[dfsgc]\ninterval-minutes = 7").unwrap();
        assert_eq!(config.dfsgc.interval_minutes, 7);
        assert_eq!(
            config.dfsgc.start_time_safe_interval,
            ReadableDuration::days(1)
        );
        assert_eq!(DfsGcConfig::default().interval_minutes, 0);
        for (window, valid) in [
            ("29m", false),
            ("30m", true),
            ("2d", true),
            ("1000000000d", false),
        ] {
            let mut config = config.clone();
            config.dfsgc.start_time_safe_interval = window.parse().unwrap();
            assert_eq!(config.validate().is_ok(), valid);
        }
    }
}
