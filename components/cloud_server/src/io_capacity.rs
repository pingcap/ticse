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

use std::{
    collections::{HashMap, hash_map::Entry},
    future::Future,
    path::PathBuf,
    pin::Pin,
    sync::Arc,
    time::{Duration, UNIX_EPOCH},
};

use cloud::{
    CapacityModification, IoCapacity, IoCapacityProvider, IoCapacitySnapshot, LocalDevice,
    LocalDeviceRole, discover_local_device,
    metrics::{
        IO_CAPACITY_BYTES_PER_SECOND, IO_CAPACITY_DEVICE_INFO, IO_CAPACITY_IOPS,
        IO_CAPACITY_LAST_SUCCESS_TIMESTAMP_SECONDS, IO_CAPACITY_MODIFICATION_INFO,
        IO_CAPACITY_PROBE_TOTAL, IO_CAPACITY_SNAPSHOT_STATE,
    },
};
use futures::{StreamExt, stream::FuturesUnordered};
use rand::Rng;

const PROBE_TIMEOUT: Duration = Duration::from_secs(30);
const PROVIDER_CANDIDATE_TIMEOUT: Duration = Duration::from_secs(10);
const HEALTHY_INTERVAL: Duration = Duration::from_secs(30 * 60);
const MODIFYING_INTERVAL: Duration = Duration::from_secs(60);
const INITIAL_FAILURE_INTERVAL: Duration = Duration::from_secs(60);
const MAX_FAILURE_INTERVAL: Duration = Duration::from_secs(15 * 60);
const SNAPSHOT_STATES: [&str; 3] = ["complete", "partial", "error"];

type CreateProviderFuture =
    Pin<Box<dyn Future<Output = cloud::Result<Arc<dyn IoCapacityProvider>>> + Send + 'static>>;

#[derive(Clone, Copy)]
struct ProviderFactory {
    name: &'static str,
    // Construction starts with provider-specific metadata verification, so
    // unrelated factories fail without issuing capacity API requests.
    create: fn() -> CreateProviderFuture,
}

fn create_aws_provider() -> CreateProviderFuture {
    Box::pin(async {
        let provider: Arc<dyn IoCapacityProvider> =
            Arc::new(aws::AwsIoCapacityProvider::new().await?);
        Ok(provider)
    })
}

fn create_aliyun_provider() -> CreateProviderFuture {
    Box::pin(async {
        let provider: Arc<dyn IoCapacityProvider> =
            Arc::new(aliyun::AliyunIoCapacityProvider::new().await?);
        Ok(provider)
    })
}

const PROVIDER_REGISTRY: &[ProviderFactory] = &[
    ProviderFactory {
        name: "aws",
        create: create_aws_provider,
    },
    ProviderFactory {
        name: "aliyun",
        create: create_aliyun_provider,
    },
];

async fn initialize_provider() -> cloud::Result<(&'static str, Arc<dyn IoCapacityProvider>)> {
    let mut candidates = PROVIDER_REGISTRY
        .iter()
        .copied()
        .map(|factory| async move {
            let result = tokio::time::timeout(PROVIDER_CANDIDATE_TIMEOUT, (factory.create)()).await;
            (factory, result)
        })
        .collect::<FuturesUnordered<_>>();
    let mut failures = Vec::new();
    while let Some((factory, result)) = candidates.next().await {
        match result {
            Ok(Ok(provider)) => return Ok((factory.name, provider)),
            Ok(Err(error)) => {
                warn!("failed to initialize I/O capacity provider candidate";
                    "provider" => factory.name, "error" => ?error);
                failures.push(format!("{}: {error}", factory.name));
            }
            Err(_) => {
                warn!("I/O capacity provider candidate initialization timed out";
                    "provider" => factory.name);
                failures.push(format!("{}: timeout", factory.name));
            }
        }
    }
    Err(cloud::Error::Other(
        format!(
            "no I/O capacity provider initialized: {}",
            failures.join(", ")
        )
        .into(),
    ))
}

/// Starts the shared disk-capacity observer unless disabled or no paths are
/// supplied. Abort the returned task when its owner stops before the runtime
/// does.
pub fn spawn(
    runtime: &tokio::runtime::Runtime,
    enabled: bool,
    data_paths: Vec<PathBuf>,
    raft_paths: Vec<PathBuf>,
) -> Option<tokio::task::JoinHandle<()>> {
    if !enabled || (data_paths.is_empty() && raft_paths.is_empty()) {
        return None;
    }
    Some(runtime.spawn(async move {
        let mut provider: Option<(&'static str, Arc<dyn IoCapacityProvider>)> = None;
        let mut failure_interval = INITIAL_FAILURE_INTERVAL;
        loop {
            if provider.is_none() {
                match tokio::time::timeout(PROBE_TIMEOUT, initialize_provider()).await {
                    Ok(Ok(created)) => {
                        for state in SNAPSHOT_STATES {
                            let _ =
                                IO_CAPACITY_SNAPSHOT_STATE.remove_label_values(&["auto", state]);
                        }
                        provider = Some(created);
                    }
                    Ok(Err(error)) => {
                        warn!("failed to initialize I/O capacity provider";
                            "provider" => "auto", "error" => ?error);
                        record_probe_outcome("auto", "error");
                        wait_after_failure(&mut failure_interval).await;
                        continue;
                    }
                    Err(_) => {
                        record_probe_outcome("auto", "timeout");
                        wait_after_failure(&mut failure_interval).await;
                        continue;
                    }
                }
            }

            let (provider_name, capacity_provider) = provider.as_ref().unwrap();
            let provider_name = *provider_name;

            let detected = tokio::time::timeout(PROBE_TIMEOUT, async {
                let devices = discover_devices(&data_paths, &raft_paths)?;
                let snapshot = capacity_provider.detect(&devices).await?;
                Ok::<_, cloud::Error>((snapshot, devices))
            })
            .await;
            let (result, modifying) = match detected {
                Ok(Ok((snapshot, devices))) => {
                    debug!("I/O capacity discovery details";
                        "snapshot" => ?snapshot, "devices" => ?devices);
                    record_snapshot(&snapshot, &devices);
                    record_probe_issues(&snapshot);
                    let result = if snapshot.issues.is_empty() {
                        "success"
                    } else {
                        "partial"
                    };
                    (result, snapshot.modification_in_progress())
                }
                Ok(Err(error)) => {
                    warn!("I/O capacity discovery failed";
                        "provider" => provider_name, "error" => ?error);
                    ("error", false)
                }
                Err(error) => {
                    warn!("I/O capacity discovery timed out";
                        "provider" => provider_name, "error" => ?error);
                    ("timeout", false)
                }
            };
            record_probe_outcome(provider_name, result);
            if result == "success" {
                failure_interval = INITIAL_FAILURE_INTERVAL;
                let (interval, jitter) = if modifying {
                    (MODIFYING_INTERVAL, Duration::from_secs(5))
                } else {
                    (HEALTHY_INTERVAL, Duration::from_secs(60))
                };
                wait_for_next_round(interval, jitter).await;
            } else {
                wait_after_failure(&mut failure_interval).await;
            }
        }
    }))
}

fn discover_devices(
    data_paths: &[PathBuf],
    raft_paths: &[PathBuf],
) -> cloud::Result<Vec<LocalDevice>> {
    merge_devices(
        data_paths
            .iter()
            .map(|path| discover_local_device(path, LocalDeviceRole::Data))
            .chain(
                raft_paths
                    .iter()
                    .map(|path| discover_local_device(path, LocalDeviceRole::Raft)),
            ),
    )
}

/// Query each whole disk once, retaining a representative filesystem identity.
fn merge_devices(
    discovered: impl Iterator<Item = cloud::Result<LocalDevice>>,
) -> cloud::Result<Vec<LocalDevice>> {
    let mut devices = Vec::new();
    let mut positions = HashMap::new();
    for device in discovered {
        let device = device?;
        match positions.entry(device.disk_dev) {
            Entry::Vacant(entry) => {
                entry.insert(devices.len());
                devices.push(device);
            }
            Entry::Occupied(entry) => {
                let existing = &mut devices[*entry.get()];
                existing.role = existing.role.merge(device.role);
            }
        }
    }
    Ok(devices)
}

async fn wait_for_next_round(base: Duration, maximum_jitter: Duration) {
    let jitter_millis = maximum_jitter.as_millis() as u64;
    let jitter = if jitter_millis == 0 {
        Duration::ZERO
    } else {
        Duration::from_millis(rand::thread_rng().gen_range(0..=jitter_millis))
    };
    tokio::time::sleep(base + jitter).await;
}

async fn wait_after_failure(failure_interval: &mut Duration) {
    let current = *failure_interval;
    wait_for_next_round(current, Duration::ZERO).await;
    *failure_interval = (*failure_interval * 2).min(MAX_FAILURE_INTERVAL);
}

fn clear_current_snapshot() {
    IO_CAPACITY_BYTES_PER_SECOND.reset();
    IO_CAPACITY_IOPS.reset();
    IO_CAPACITY_DEVICE_INFO.reset();
    IO_CAPACITY_MODIFICATION_INFO.reset();
}

fn snapshot_timestamp(snapshot: &IoCapacitySnapshot) -> i64 {
    snapshot
        .observed_at
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

fn record_snapshot_state(provider: &str, state: &str) {
    for candidate in SNAPSHOT_STATES {
        IO_CAPACITY_SNAPSHOT_STATE
            .with_label_values(&[provider, candidate])
            .set(i64::from(candidate == state));
    }
}

fn record_probe_outcome(provider: &str, result: &str) {
    IO_CAPACITY_PROBE_TOTAL
        .with_label_values(&[provider, result])
        .inc();
    let state = match result {
        "success" => "complete",
        "partial" => "partial",
        _ => "error",
    };
    record_snapshot_state(provider, state);
}

fn record_probe_issues(snapshot: &IoCapacitySnapshot) {
    for issue in &snapshot.issues {
        warn!("I/O capacity discovery subprobe failed";
            "provider" => snapshot.provider.as_str(),
            "issue" => ?issue);
    }
}

fn record_snapshot(snapshot: &IoCapacitySnapshot, devices: &[LocalDevice]) {
    if !snapshot.capacity_complete() {
        return;
    }
    clear_current_snapshot();
    let provider = snapshot.provider.as_str();
    for volume in &snapshot.volumes {
        for (tier, capacity) in [
            ("baseline", &volume.baseline),
            ("sustained", &volume.sustained),
            ("burst", &volume.burst),
        ] {
            record_capacity(provider, &volume.volume_id, tier, capacity);
        }
        // Never retain old transition endpoints or mistake failed queries for
        // an absence of modifications. Capacity remains independently useful.
        let modification = if snapshot.modifications_complete() {
            volume.modification.as_ref()
        } else {
            IO_CAPACITY_MODIFICATION_INFO
                .with_label_values(&[provider, &volume.volume_id, "unknown", "state_only"])
                .set(1);
            None
        };
        match modification {
            Some(CapacityModification::WithCapacities {
                state,
                original,
                target,
            }) => {
                IO_CAPACITY_MODIFICATION_INFO
                    .with_label_values(&[
                        provider,
                        &volume.volume_id,
                        state.as_str(),
                        "with_capacities",
                    ])
                    .set(1);
                record_capacity(
                    provider,
                    &volume.volume_id,
                    "modification_original",
                    original,
                );
                record_capacity(provider, &volume.volume_id, "modification_target", target);
            }
            Some(CapacityModification::StateOnly { state }) => {
                IO_CAPACITY_MODIFICATION_INFO
                    .with_label_values(&[provider, &volume.volume_id, state.as_str(), "state_only"])
                    .set(1);
            }
            None => {}
        }
        if let Some(device) = devices.iter().find(|device| device.st_dev == volume.st_dev) {
            IO_CAPACITY_DEVICE_INFO
                .with_label_values(&[
                    provider,
                    &volume.volume_id,
                    device.kernel_device.as_deref().unwrap_or("unknown"),
                    device.role.as_str(),
                    volume.storage_kind.as_str(),
                ])
                .set(1);
        }
    }
    if snapshot.issues.is_empty() {
        IO_CAPACITY_LAST_SUCCESS_TIMESTAMP_SECONDS
            .with_label_values(&[provider])
            .set(snapshot_timestamp(snapshot));
    }
}

fn record_capacity(provider: &str, resource: &str, tier: &str, capacity: &IoCapacity) {
    for (direction, value) in [
        ("aggregate", capacity.bytes_per_sec.aggregate),
        ("read", capacity.bytes_per_sec.read),
        ("write", capacity.bytes_per_sec.write),
    ] {
        if let Some(value) = value {
            IO_CAPACITY_BYTES_PER_SECOND
                .with_label_values(&[provider, resource, tier, direction])
                .set(value as i64);
        }
    }
    for (direction, value) in [
        ("aggregate", capacity.iops.aggregate),
        ("read", capacity.iops.read),
        ("write", capacity.iops.write),
    ] {
        if let Some(value) = value {
            IO_CAPACITY_IOPS
                .with_label_values(&[provider, resource, tier, direction])
                .set(value as i64);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{fs, time::Duration};

    use cloud::{
        CapacityModificationState, CapacityProbeIssue, IoDimension, VolumeCapacity,
        VolumeStorageKind,
    };
    use tempfile::TempDir;

    use super::*;

    #[test]
    fn observer_skips_disabled_or_empty_paths() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        assert!(spawn(&runtime, false, vec![PathBuf::from("/data")], vec![]).is_none());
        assert!(spawn(&runtime, true, vec![], vec![]).is_none());
    }

    #[test]
    fn provider_registry_has_unique_names() {
        let mut names = PROVIDER_REGISTRY
            .iter()
            .map(|factory| factory.name)
            .collect::<Vec<_>>();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), PROVIDER_REGISTRY.len());
    }

    #[test]
    fn publishes_capacity_independently_of_modifications_and_rejects_bad_mapping() {
        let provider = "test-provider";
        let volume = "volume";
        let capacity = |iops| IoCapacity {
            iops: IoDimension {
                aggregate: Some(iops),
                ..Default::default()
            },
            ..Default::default()
        };
        let iops = |tier| {
            IO_CAPACITY_IOPS
                .with_label_values(&[provider, volume, tier, "aggregate"])
                .get()
        };
        let modification = |state, detail| {
            IO_CAPACITY_MODIFICATION_INFO
                .with_label_values(&[provider, volume, state, detail])
                .get()
        };
        let state = |value| {
            IO_CAPACITY_SNAPSHOT_STATE
                .with_label_values(&[provider, value])
                .get()
        };
        let last_success = || {
            IO_CAPACITY_LAST_SUCCESS_TIMESTAMP_SECONDS
                .with_label_values(&[provider])
                .get()
        };
        let mut snapshot = IoCapacitySnapshot {
            provider: provider.to_owned(),
            observed_at: UNIX_EPOCH + Duration::from_secs(100),
            volumes: vec![VolumeCapacity {
                st_dev: 1,
                volume_id: volume.to_owned(),
                storage_kind: VolumeStorageKind::CloudBlock,
                baseline: IoCapacity::default(),
                sustained: capacity(8_000),
                burst: IoCapacity::default(),
                modification: Some(CapacityModification::WithCapacities {
                    state: CapacityModificationState::Modifying,
                    original: capacity(8_000),
                    target: capacity(4_000),
                }),
            }],
            issues: Vec::new(),
        };

        // A complete AWS observation includes both transition endpoints.
        record_snapshot(&snapshot, &[]);
        record_probe_outcome(provider, "success");
        assert_eq!(iops("sustained"), 8_000);
        assert_eq!(iops("modification_original"), 8_000);
        assert_eq!(iops("modification_target"), 4_000);
        assert_eq!(modification("modifying", "with_capacities"), 1);

        // Failed modification queries must not retain old transition facts.
        snapshot.observed_at = UNIX_EPOCH + Duration::from_secs(200);
        snapshot.volumes[0].sustained = capacity(4_000);
        snapshot
            .issues
            .push(CapacityProbeIssue::Modification("unavailable".into()));
        record_snapshot(&snapshot, &[]);
        record_probe_outcome(provider, "partial");
        assert_eq!(iops("sustained"), 4_000);
        assert_eq!(iops("modification_original"), 0);
        assert_eq!(iops("modification_target"), 0);
        assert_eq!(modification("modifying", "with_capacities"), 0);
        assert_eq!(modification("unknown", "state_only"), 1);
        assert_eq!(last_success(), 100);
        assert_eq!(state("partial"), 1);
        assert_eq!(state("complete"), 0);

        // Invalid mappings cannot overwrite the validated capacity.
        snapshot
            .issues
            .push(CapacityProbeIssue::DeviceMapping("ambiguous".into()));
        snapshot.volumes[0].sustained = capacity(1);
        record_snapshot(&snapshot, &[]);
        assert_eq!(iops("sustained"), 4_000);
        assert_eq!(last_success(), 100);

        // Aliyun's state-only recovery clears unknown without inventing endpoints.
        snapshot.issues.clear();
        snapshot.observed_at = UNIX_EPOCH + Duration::from_secs(300);
        snapshot.volumes[0].modification = Some(CapacityModification::StateOnly {
            state: CapacityModificationState::Modifying,
        });
        record_snapshot(&snapshot, &[]);
        record_probe_outcome(provider, "success");
        assert_eq!(modification("unknown", "state_only"), 0);
        assert_eq!(modification("modifying", "state_only"), 1);
        assert_eq!(iops("modification_original"), 0);
        assert_eq!(iops("modification_target"), 0);
        assert_eq!(last_success(), 300);
        assert_eq!(state("complete"), 1);
        assert_eq!(state("partial"), 0);

        snapshot.volumes[0].modification = None;
        record_snapshot(&snapshot, &[]);
        assert_eq!(modification("modifying", "state_only"), 0);
        assert_eq!(modification("unknown", "state_only"), 0);
    }

    #[test]
    fn shared_data_and_raft_device_keeps_both_roles() {
        let temp = TempDir::new().unwrap();
        let data = temp.path().join("data");
        let extra = temp.path().join("extra");
        let raft = temp.path().join("raft");
        for path in [&data, &extra, &raft] {
            fs::create_dir(path).unwrap();
        }

        let devices = discover_devices(&[data, extra], &[raft]).unwrap();

        assert_eq!(devices.len(), 1);
        assert_eq!(devices[0].role, LocalDeviceRole::DataAndRaft);
    }

    #[test]
    fn partitions_merge_by_disk_number_not_serial() {
        let device = |st_dev, disk_dev, role| LocalDevice {
            path: "/data".into(),
            role,
            st_dev,
            disk_dev,
            serial: Some("same-serial".into()),
            identity_error: None,
            kernel_device: None,
        };
        let devices = merge_devices(
            vec![
                device(11, 10, LocalDeviceRole::Data),
                device(12, 10, LocalDeviceRole::Raft),
                device(21, 20, LocalDeviceRole::Data),
            ]
            .into_iter()
            .map(Ok),
        )
        .unwrap();
        assert_eq!(devices.len(), 2);
        assert_eq!(devices[0].st_dev, 11);
        assert_eq!(devices[0].disk_dev, 10);
        assert_eq!(devices[0].role, LocalDeviceRole::DataAndRaft);
        assert_eq!(devices[1].disk_dev, 20);
        assert_eq!(devices[1].role, LocalDeviceRole::Data);
    }

    #[test]
    fn multiple_raft_paths_are_deduplicated() {
        let temp = TempDir::new().unwrap();
        let data = temp.path().join("data");
        let raft = temp.path().join("raft");
        let wal_sync = temp.path().join("wal-sync");
        let wal_secondary = temp.path().join("wal-secondary");
        for path in [&data, &raft, &wal_sync, &wal_secondary] {
            fs::create_dir(path).unwrap();
        }

        let devices = discover_devices(&[data], &[raft, wal_sync, wal_secondary]).unwrap();

        assert_eq!(devices.len(), 1);
        assert_eq!(devices[0].role, LocalDeviceRole::DataAndRaft);
    }
}
