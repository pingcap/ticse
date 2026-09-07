// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};

use aliyun::{AliyunIoCapacityProvider, DiskIoExceededEvent};
use chrono::Utc;
use cloud::metrics::{
    IO_CAPACITY_ALIYUN_EXCEEDED_PROBE_TOTAL, IO_CAPACITY_ALIYUN_EXCEEDED_SIGNAL_TOTAL,
    IO_CAPACITY_EXCEEDED_PROBE_TOTAL, IO_CAPACITY_EXCEEDED_SIGNAL_TOTAL,
};
use file_system::IoRateLimiter;
use hyper::{
    Uri,
    client::{Client, HttpConnector},
};

const METRICS_URI: &str = "http://ebs-csi-node.kube-system.svc:3302/metrics";
// Each CSI scrape runs lsblk and one NVMe ioctl per managed EBS device. Keep
// this loop separate from the 200 ms sysfs sampler and well below the driver's
// five-requests-per-second handler limit.
const SAMPLE_INTERVAL: Duration = Duration::from_secs(2);
const SAMPLE_TIMEOUT: Duration = Duration::from_secs(3);
const SIGNAL_TTL: Duration = Duration::from_secs(6);
const FAILURE_RETRY_INTERVAL: Duration = Duration::from_secs(15);

const EXCEEDED_IOPS_METRIC: &str = "aws_ebs_csi_exceeded_iops_seconds_total";
const EXCEEDED_BANDWIDTH_METRIC: &str = "aws_ebs_csi_exceeded_tp_seconds_total";

// CloudLens is a delayed cloud API, not a node-local cumulative counter.
const ALIYUN_SAMPLE_INTERVAL: Duration = Duration::from_secs(60);
const ALIYUN_SAMPLE_TIMEOUT: Duration = Duration::from_secs(30);
const ALIYUN_EVENT_LOOKBACK: chrono::Duration = chrono::Duration::minutes(10);

#[derive(Debug, Default, Eq, PartialEq)]
pub(super) struct Targets {
    pub provider: &'static str,
    pub volumes: HashMap<String, u64>,
}

pub(super) type SamplerState = Arc<Targets>;

enum Sample {
    Aws(HashMap<String, ExceededCounters>),
    Aliyun(HashMap<String, Vec<DiskIoExceededEvent>>),
}

impl Sample {
    fn len(&self) -> usize {
        match self {
            Self::Aws(counters) => counters.len(),
            Self::Aliyun(events) => events.len(),
        }
    }
}

type ExceededCounters = [f64; 2];

#[derive(Debug, Default)]
struct ExceededTracker {
    volumes: HashMap<String, ExceededCounters>,
    events: HashMap<String, HashSet<DiskIoExceededEvent>>,
}

impl ExceededTracker {
    fn reset(&mut self) {
        self.volumes.clear();
        self.events.clear();
    }

    fn observe(
        &mut self,
        targets: &HashMap<String, u64>,
        current: &HashMap<String, ExceededCounters>,
    ) -> Vec<(u64, [bool; 2])> {
        self.volumes.retain(|volume_id, _| {
            targets.contains_key(volume_id) && current.contains_key(volume_id)
        });
        let mut updates = Vec::new();
        for (volume_id, st_dev) in targets {
            let Some(counters) = current.get(volume_id).copied() else {
                continue;
            };
            let Some(previous) = self.volumes.insert(volume_id.clone(), counters) else {
                // Absolute cumulative values only establish a baseline.
                continue;
            };
            if counters[0] < previous[0] || counters[1] < previous[1] {
                // Counter reset is unknown; the inserted value is the new
                // baseline and any active exceed evidence expires by TTL.
                continue;
            }
            updates.push((
                *st_dev,
                [counters[0] > previous[0], counters[1] > previous[1]],
            ));
        }
        updates
    }

    fn observe_events(
        &mut self,
        targets: &HashMap<String, u64>,
        current: HashMap<String, Vec<DiskIoExceededEvent>>,
        now_millis: i64,
    ) -> Vec<(u64, [bool; 2])> {
        let earliest = now_millis - ALIYUN_EVENT_LOOKBACK.num_milliseconds();
        let mut updates = Vec::new();
        for (volume, events) in current {
            let Some(st_dev) = targets.get(&volume) else {
                continue;
            };
            let events = events.into_iter().filter(|event| {
                event.started_at_millis >= earliest && event.started_at_millis <= now_millis
            });
            let Some(seen) = self.events.get_mut(&volume) else {
                // Establish history on startup/remapping instead of replaying
                // old notifications. Failed polls never clear this baseline.
                self.events.insert(volume, events.collect());
                continue;
            };
            seen.retain(|event| event.started_at_millis >= earliest);
            let mut exceeded = [false; 2];
            for event in events {
                if seen.insert(event) {
                    exceeded[usize::from(event.dimension == "bandwidth")] = true;
                }
            }
            // An empty or repeated event list is not a fresh clear signal.
            // Keep the evidence lifetime; never renew it for duplicates.
            if exceeded.iter().any(|exceeded| *exceeded) {
                updates.push((*st_dev, exceeded));
            }
        }
        updates
    }
}

pub(super) fn spawn(
    runtime: &tokio::runtime::Runtime,
    io_rate_limiter: Arc<IoRateLimiter>,
    mut state_rx: tokio::sync::watch::Receiver<SamplerState>,
) {
    runtime.spawn(async move {
        let client = Client::new();
        let uri = Uri::from_static(METRICS_URI);
        let mut interval = tokio::time::interval(SAMPLE_INTERVAL);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut active = SamplerState::default();
        let mut tracker = ExceededTracker::default();
        let mut aliyun_provider = None;

        loop {
            let state = state_rx.borrow_and_update().clone();
            if state != active {
                for st_dev in active.volumes.values() {
                    io_rate_limiter.set_device_io_exceeded(*st_dev, [false; 2], SIGNAL_TTL);
                }
                active = Arc::clone(&state);
                tracker.reset();
                interval = tokio::time::interval(if state.provider == "aliyun" {
                    ALIYUN_SAMPLE_INTERVAL
                } else {
                    SAMPLE_INTERVAL
                });
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            }
            if state.volumes.is_empty() {
                if state_rx.changed().await.is_err() {
                    return;
                }
                continue;
            }

            tokio::select! {
                biased;
                changed = state_rx.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    continue;
                }
                _ = interval.tick() => {}
            }
            if state_rx.has_changed().unwrap_or(true) {
                continue;
            }

            let (probe_total, signal_total) = if state.provider == "aliyun" {
                (
                    &*IO_CAPACITY_ALIYUN_EXCEEDED_PROBE_TOTAL,
                    &*IO_CAPACITY_ALIYUN_EXCEEDED_SIGNAL_TOTAL,
                )
            } else {
                (
                    &*IO_CAPACITY_EXCEEDED_PROBE_TOTAL,
                    &*IO_CAPACITY_EXCEEDED_SIGNAL_TOTAL,
                )
            };
            let sample = async {
                if state.provider == "aliyun" {
                    sample_aliyun_events(&mut aliyun_provider, &state.volumes)
                        .await
                        .map(Sample::Aliyun)
                } else {
                    sample_metrics(&client, uri.clone(), &state.volumes)
                        .await
                        .map(Sample::Aws)
                }
            };
            tokio::pin!(sample);
            let result = tokio::select! {
                biased;
                changed = state_rx.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    continue;
                }
                result = &mut sample => result,
            };
            if state_rx.has_changed().unwrap_or(true) {
                continue;
            }

            let current = match result {
                Ok(current) => current,
                Err((result, error)) => {
                    tracker.volumes.clear();
                    debug!("failed to sample cloud disk exceeded signals";
                        "provider" => state.provider,
                        "result" => result,
                        "error" => error.as_str());
                    probe_total.with_label_values(&[result]).inc();
                    if !wait_after_failure(&mut state_rx, state.provider).await {
                        return;
                    }
                    interval.reset_immediately();
                    continue;
                }
            };
            let complete = current.len() == state.volumes.len();
            probe_total
                .with_label_values(&[if complete { "success" } else { "incomplete" }])
                .inc();

            if current.len() == 0 {
                // A successful HTTP response can still mean the NVMe
                // collector recognized no target volume. Avoid repeatedly
                // invoking its lsblk/ioctl path at the normal cadence.
                tracker.reset();
                if !wait_after_failure(&mut state_rx, state.provider).await {
                    return;
                }
                interval.reset_immediately();
                continue;
            }

            let updates = match current {
                Sample::Aws(counters) => tracker.observe(&state.volumes, &counters),
                Sample::Aliyun(events) => {
                    tracker.observe_events(&state.volumes, events, Utc::now().timestamp_millis())
                }
            };
            for (st_dev, exceeded) in updates {
                if exceeded[0] {
                    signal_total.with_label_values(&["iops"]).inc();
                }
                if exceeded[1] {
                    signal_total.with_label_values(&["bandwidth"]).inc();
                }
                io_rate_limiter.set_device_io_exceeded(st_dev, exceeded, SIGNAL_TTL);
            }
        }
    });
}

async fn wait_after_failure(
    state_rx: &mut tokio::sync::watch::Receiver<SamplerState>,
    provider: &str,
) -> bool {
    // A failed cloud API query should not poll faster than a successful one.
    let retry_interval = if provider == "aliyun" {
        ALIYUN_SAMPLE_INTERVAL
    } else {
        FAILURE_RETRY_INTERVAL
    };
    tokio::select! {
        changed = state_rx.changed() => changed.is_ok(),
        _ = tokio::time::sleep(retry_interval) => true,
    }
}

async fn sample_aliyun_events(
    provider: &mut Option<AliyunIoCapacityProvider>,
    targets: &HashMap<String, u64>,
) -> Result<HashMap<String, Vec<DiskIoExceededEvent>>, (&'static str, String)> {
    tokio::time::timeout(ALIYUN_SAMPLE_TIMEOUT, async {
        if provider.is_none() {
            *provider = Some(AliyunIoCapacityProvider::new().await?);
        }
        let provider = provider.as_ref().unwrap();
        let now = Utc::now();
        let mut events = HashMap::new();
        for volume in targets.keys() {
            events.insert(
                volume.clone(),
                provider
                    .disk_io_exceeded_events(volume, now - ALIYUN_EVENT_LOOKBACK, now)
                    .await?,
            );
        }
        cloud::Result::Ok(events)
    })
    .await
    .map_err(|_| ("timeout", format!("exceeded {ALIYUN_SAMPLE_TIMEOUT:?}")))?
    .map_err(|error| ("error", error.to_string()))
}

async fn sample_metrics(
    client: &Client<HttpConnector>,
    uri: Uri,
    targets: &HashMap<String, u64>,
) -> Result<HashMap<String, ExceededCounters>, (&'static str, String)> {
    let body = tokio::time::timeout(SAMPLE_TIMEOUT, fetch_metrics(client, uri))
        .await
        .map_err(|_| ("timeout", format!("exceeded {SAMPLE_TIMEOUT:?}")))?
        .map_err(|error| ("error", error))?;
    parse_metrics(&body, targets).map_err(|error| ("error", error))
}

async fn fetch_metrics(client: &Client<HttpConnector>, uri: Uri) -> Result<String, String> {
    let response = client.get(uri).await.map_err(|error| error.to_string())?;
    if !response.status().is_success() {
        return Err(format!(
            "metrics endpoint returned HTTP {}",
            response.status()
        ));
    }
    let body = hyper::body::to_bytes(response.into_body())
        .await
        .map_err(|error| error.to_string())?;
    String::from_utf8(body.to_vec()).map_err(|error| error.to_string())
}

fn parse_metrics(
    body: &str,
    targets: &HashMap<String, u64>,
) -> Result<HashMap<String, ExceededCounters>, String> {
    let mut counters = HashMap::<String, [Option<f64>; 2]>::new();
    for line in body.lines() {
        let line = line.trim();
        let (dimension, metric, sample) =
            if let Some(sample) = line.strip_prefix(EXCEEDED_IOPS_METRIC) {
                (0, EXCEEDED_IOPS_METRIC, sample)
            } else if let Some(sample) = line.strip_prefix(EXCEEDED_BANDWIDTH_METRIC) {
                (1, EXCEEDED_BANDWIDTH_METRIC, sample)
            } else {
                continue;
            };
        if !sample.starts_with('{') {
            continue;
        }
        let labels_end = sample[1..]
            .find('}')
            .map(|position| position + 1)
            .ok_or_else(|| format!("{metric} has unterminated labels"))?;
        let labels = &sample[1..labels_end];
        let Some(volume_id) = labels
            .split(',')
            .find_map(|label| label.trim().strip_prefix("volume_id=\"")?.strip_suffix('"'))
        else {
            continue;
        };
        if !targets.contains_key(volume_id) {
            continue;
        }
        let value = sample[labels_end + 1..]
            .split_ascii_whitespace()
            .next()
            .ok_or_else(|| format!("{metric} has no value"))?
            .parse::<f64>()
            .map_err(|error| format!("{metric} has an invalid value: {error}"))?;
        if !value.is_finite() || value < 0.0 {
            return Err(format!("{metric} has a non-counter value {value}"));
        }
        if counters.entry(volume_id.to_owned()).or_default()[dimension]
            .replace(value)
            .is_some()
        {
            return Err(format!("{metric} has duplicate series for {volume_id}"));
        }
    }

    // One successful CSI collector pass emits both counters for a volume.
    // Keeping a partial pair unknown prevents a missing dimension from being
    // interpreted as a clear signal.
    Ok(counters
        .into_iter()
        .filter_map(|(volume_id, counters)| Some((volume_id, [counters[0]?, counters[1]?])))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cloudlens_baseline_deduplicates_late_events_without_renewing_feedback() {
        let now = Utc::now().timestamp_millis();
        let event = |age, dimension| DiskIoExceededEvent {
            started_at_millis: now - age,
            dimension,
        };
        let targets = HashMap::from([("d-1".to_owned(), 7)]);
        let sample = |events| HashMap::from([("d-1".to_owned(), events)]);
        let mut tracker = ExceededTracker::default();
        let old = event(200_000, "iops");
        let late = event(300_000, "bandwidth");
        assert!(
            tracker
                .observe_events(&targets, sample(vec![old]), now)
                .is_empty()
        );
        // Late publication can be older than the newest event already seen.
        assert_eq!(
            tracker.observe_events(&targets, sample(vec![old, late, late]), now),
            vec![(7, [false, true])]
        );
        assert!(
            tracker
                .observe_events(&targets, sample(vec![]), now)
                .is_empty()
        );
        // The error path clears cumulative-counter baselines only.
        tracker.volumes.clear();
        assert!(
            tracker
                .observe_events(&targets, sample(vec![old, late]), now)
                .is_empty()
        );
        assert!(
            tracker
                .observe_events(
                    &targets,
                    sample(vec![event(600_001, "iops"), event(-1, "iops")]),
                    now
                )
                .is_empty()
        );
        assert!(
            tracker
                .observe_events(
                    &targets,
                    HashMap::from([("d-other".to_owned(), vec![late])]),
                    now
                )
                .is_empty()
        );
        let fresh = vec![event(0, "iops"), event(0, "bandwidth")];
        assert_eq!(
            tracker.observe_events(&targets, sample(fresh.clone()), now),
            vec![(7, [true, true])]
        );
        tracker.reset();
        assert!(
            tracker
                .observe_events(&targets, sample(fresh), now)
                .is_empty()
        );
        tracker.observe_events(&targets, sample(vec![]), now + 600_001);
        assert!(tracker.events["d-1"].is_empty());
    }

    fn targets() -> HashMap<String, u64> {
        HashMap::from([("vol-0123".to_owned(), 7)])
    }

    #[test]
    fn parses_only_complete_target_volume_counters() {
        let body = r#"
# HELP aws_ebs_csi_exceeded_iops_seconds_total help
aws_ebs_csi_exceeded_iops_seconds_total{volume_id="vol-other",instance_id="i-1"} invalid
aws_ebs_csi_ec2_exceeded_iops_seconds_total{volume_id="vol-0123",instance_id="i-1"} 99
aws_ebs_csi_exceeded_tp_seconds_total{instance_id="i-1",volume_id="vol-0123"} 2.5e1
aws_ebs_csi_exceeded_iops_seconds_total{instance_id="i-1",volume_id="vol-0123"} 1.25
aws_ebs_csi_exceeded_iops_seconds_total{volume_id="vol-incomplete"} 3
"#;

        assert_eq!(
            parse_metrics(body, &targets()).unwrap(),
            HashMap::from([("vol-0123".to_owned(), [1.25, 25.0])])
        );
        let iops_only = "aws_ebs_csi_exceeded_iops_seconds_total{volume_id=\"vol-0123\"} 1";
        assert!(parse_metrics(iops_only, &targets()).unwrap().is_empty());
    }

    #[test]
    fn tracker_uses_deltas_and_treats_reset_as_new_baseline() {
        let targets = targets();
        let mut tracker = ExceededTracker::default();
        let sample = |iops, bandwidth| HashMap::from([("vol-0123".to_owned(), [iops, bandwidth])]);

        assert!(tracker.observe(&targets, &sample(10.0, 20.0)).is_empty());
        assert_eq!(
            tracker.observe(&targets, &sample(10.5, 20.0))[0].1,
            [true, false]
        );
        assert_eq!(
            tracker.observe(&targets, &sample(10.5, 21.0))[0].1,
            [false, true]
        );
        assert!(tracker.observe(&targets, &sample(1.0, 2.0)).is_empty());
        assert_eq!(
            tracker.observe(&targets, &sample(1.0, 2.0))[0].1,
            [false; 2]
        );
        assert!(tracker.observe(&targets, &HashMap::new()).is_empty());
        assert!(tracker.observe(&targets, &sample(11.0, 21.0)).is_empty());
        assert_eq!(
            tracker.observe(&targets, &sample(11.0, 21.0))[0].1,
            [false; 2]
        );
    }
}
