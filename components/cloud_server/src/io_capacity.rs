// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{
    collections::{HashMap, hash_map::Entry},
    future::Future,
    path::PathBuf,
    pin::Pin,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use cloud::{
    CapacityModification, IoCapacity, IoCapacityProvider, IoCapacitySnapshot, LocalDevice,
    LocalDeviceRole, discover_local_device,
    metrics::{
        IO_CAPACITY_BYTES_PER_SECOND, IO_CAPACITY_DEVICE_INFO, IO_CAPACITY_IOPS,
        IO_CAPACITY_LAST_ATTEMPT_TIMESTAMP_SECONDS, IO_CAPACITY_LAST_OBSERVED_TIMESTAMP_SECONDS,
        IO_CAPACITY_MODIFICATION_INFO, IO_CAPACITY_OBSERVE_ENABLED, IO_CAPACITY_PROBE_TOTAL,
        IO_CAPACITY_SNAPSHOT_COMPLETE,
    },
};
use futures::{StreamExt, stream::FuturesUnordered};
use rand::Rng;

const PROBE_TIMEOUT: Duration = Duration::from_secs(30);
const PROVIDER_CANDIDATE_TIMEOUT: Duration = Duration::from_secs(10);
const HEALTHY_INTERVAL: Duration = Duration::from_secs(5 * 60);
const MODIFYING_INTERVAL: Duration = Duration::from_secs(30);
const INITIAL_FAILURE_INTERVAL: Duration = Duration::from_secs(60);
const MAX_FAILURE_INTERVAL: Duration = Duration::from_secs(15 * 60);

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
                IO_CAPACITY_PROBE_TOTAL
                    .with_label_values(&[factory.name, "error", "initialize"])
                    .inc();
                failures.push(format!("{}: {error}", factory.name));
            }
            Err(_) => {
                warn!("I/O capacity provider candidate initialization timed out";
                    "provider" => factory.name);
                IO_CAPACITY_PROBE_TOTAL
                    .with_label_values(&[factory.name, "timeout", "initialize"])
                    .inc();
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

pub fn spawn(
    runtime: &tokio::runtime::Runtime,
    enabled: bool,
    data_paths: Vec<PathBuf>,
    raft_paths: Vec<PathBuf>,
) {
    IO_CAPACITY_OBSERVE_ENABLED.set(i64::from(enabled));
    if !enabled {
        return;
    }
    runtime.spawn(async move {
        let mut provider: Option<(&'static str, Arc<dyn IoCapacityProvider>)> = None;
        let mut failure_interval = INITIAL_FAILURE_INTERVAL;
        loop {
            if provider.is_none() {
                match tokio::time::timeout(PROBE_TIMEOUT, initialize_provider()).await {
                    Ok(Ok(created)) => provider = Some(created),
                    Ok(Err(error)) => {
                        warn!("failed to initialize I/O capacity provider";
                            "provider" => "auto", "error" => ?error);
                        IO_CAPACITY_PROBE_TOTAL
                            .with_label_values(&["auto", "error", "initialize_exhausted"])
                            .inc();
                        wait_after_failure(&mut failure_interval).await;
                        continue;
                    }
                    Err(_) => {
                        IO_CAPACITY_PROBE_TOTAL
                            .with_label_values(&["auto", "timeout", "initialize_exhausted"])
                            .inc();
                        wait_after_failure(&mut failure_interval).await;
                        continue;
                    }
                }
            }

            let (provider_name, capacity_provider) = provider.as_ref().unwrap();
            let provider_name = *provider_name;

            let devices = match discover_devices(&data_paths, &raft_paths) {
                Ok(devices) => devices,
                Err(error) => {
                    warn!("failed to resolve local I/O devices"; "error" => ?error);
                    record_probe_failure(provider_name);
                    IO_CAPACITY_PROBE_TOTAL
                        .with_label_values(&[provider_name, "error", "device"])
                        .inc();
                    wait_after_failure(&mut failure_interval).await;
                    continue;
                }
            };
            let detected =
                tokio::time::timeout(PROBE_TIMEOUT, capacity_provider.detect(&devices)).await;
            match detected {
                Ok(Ok(snapshot)) => {
                    let modifying = snapshot.modification_in_progress();
                    debug!("I/O capacity discovery details";
                        "snapshot" => ?snapshot, "devices" => ?devices);
                    if snapshot.issues.is_empty() {
                        info!("I/O capacity discovery completed";
                            "provider" => snapshot.provider.as_str(),
                            "modification_in_progress" => modifying,
                            "volume_count" => snapshot.volumes.len(),
                            "device_count" => devices.len(),
                            "issue_count" => snapshot.issues.len());
                        record_snapshot(&snapshot, &devices);
                        IO_CAPACITY_PROBE_TOTAL
                            .with_label_values(&[snapshot.provider.as_str(), "success", "round"])
                            .inc();
                        failure_interval = INITIAL_FAILURE_INTERVAL;
                        if modifying {
                            wait_for_next_round(MODIFYING_INTERVAL, Duration::from_secs(5)).await;
                        } else {
                            wait_for_next_round(HEALTHY_INTERVAL, Duration::from_secs(60)).await;
                        }
                    } else {
                        warn!("I/O capacity discovery completed with issues";
                            "provider" => snapshot.provider.as_str(),
                            "modification_in_progress" => modifying,
                            "volume_count" => snapshot.volumes.len(),
                            "device_count" => devices.len(),
                            "issue_count" => snapshot.issues.len());
                        record_probe_issues(&snapshot);
                        record_partial_snapshot(&snapshot);
                        IO_CAPACITY_PROBE_TOTAL
                            .with_label_values(&[snapshot.provider.as_str(), "partial", "round"])
                            .inc();
                        wait_after_failure(&mut failure_interval).await;
                    }
                }
                Ok(Err(error)) => {
                    warn!("I/O capacity discovery failed";
                        "provider" => provider_name, "error" => ?error);
                    record_probe_failure(provider_name);
                    IO_CAPACITY_PROBE_TOTAL
                        .with_label_values(&[provider_name, "error", "round"])
                        .inc();
                    wait_after_failure(&mut failure_interval).await;
                }
                Err(_) => {
                    record_probe_failure(provider_name);
                    IO_CAPACITY_PROBE_TOTAL
                        .with_label_values(&[provider_name, "timeout", "round"])
                        .inc();
                    wait_after_failure(&mut failure_interval).await;
                }
            }
        }
    });
}

fn discover_devices(
    data_paths: &[PathBuf],
    raft_paths: &[PathBuf],
) -> cloud::Result<Vec<LocalDevice>> {
    let mut devices = Vec::new();
    let mut positions = HashMap::new();
    for path in data_paths {
        let device = discover_local_device(path, LocalDeviceRole::Data)?;
        if let Entry::Vacant(entry) = positions.entry(device.st_dev) {
            entry.insert(devices.len());
            devices.push(device);
        }
    }
    for path in raft_paths {
        let raft = discover_local_device(path, LocalDeviceRole::Raft)?;
        if let Some(position) = positions.get(&raft.st_dev).copied() {
            devices[position].role = devices[position].role.merge(LocalDeviceRole::Raft);
        } else {
            positions.insert(raft.st_dev, devices.len());
            devices.push(raft);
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

fn record_probe_failure(provider: &str) {
    IO_CAPACITY_SNAPSHOT_COMPLETE
        .with_label_values(&[provider])
        .set(0);
    IO_CAPACITY_LAST_ATTEMPT_TIMESTAMP_SECONDS
        .with_label_values(&[provider])
        .set(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs() as i64,
        );
}

fn record_partial_snapshot(snapshot: &IoCapacitySnapshot) {
    let provider = snapshot.provider.as_str();
    IO_CAPACITY_SNAPSHOT_COMPLETE
        .with_label_values(&[provider])
        .set(0);
    IO_CAPACITY_LAST_ATTEMPT_TIMESTAMP_SECONDS
        .with_label_values(&[provider])
        .set(snapshot_timestamp(snapshot));
}

fn record_probe_issues(snapshot: &IoCapacitySnapshot) {
    for issue in &snapshot.issues {
        warn!("I/O capacity discovery subprobe failed";
            "provider" => snapshot.provider.as_str(),
            "stage" => issue.stage.as_str(),
            "error" => issue.error.as_str());
        IO_CAPACITY_PROBE_TOTAL
            .with_label_values(&[snapshot.provider.as_str(), "error", issue.stage.as_str()])
            .inc();
    }
}

fn record_snapshot(snapshot: &IoCapacitySnapshot, devices: &[LocalDevice]) {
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
        match volume.modification.as_ref() {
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
    let timestamp = snapshot_timestamp(snapshot);
    IO_CAPACITY_SNAPSHOT_COMPLETE
        .with_label_values(&[provider])
        .set(1);
    IO_CAPACITY_LAST_ATTEMPT_TIMESTAMP_SECONDS
        .with_label_values(&[provider])
        .set(timestamp);
    IO_CAPACITY_LAST_OBSERVED_TIMESTAMP_SECONDS
        .with_label_values(&[provider])
        .set(timestamp);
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
    use std::{
        fs,
        time::{Duration, SystemTime},
    };

    use cloud::{
        CapacityModificationState, CapacityProbeIssue, IoDimension, VolumeCapacity,
        VolumeStorageKind,
    };
    use tempfile::TempDir;

    use super::*;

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
    fn records_provider_reported_modification_facts() {
        let capacity = |iops, bytes_per_sec| IoCapacity {
            bytes_per_sec: IoDimension {
                aggregate: Some(bytes_per_sec),
                ..Default::default()
            },
            iops: IoDimension {
                aggregate: Some(iops),
                ..Default::default()
            },
        };
        let snapshot = IoCapacitySnapshot {
            provider: "test-provider".to_owned(),
            observed_at: SystemTime::now(),
            volumes: vec![
                VolumeCapacity {
                    st_dev: 1,
                    volume_id: "volume-with-capacities".to_owned(),
                    storage_kind: VolumeStorageKind::CloudBlock,
                    baseline: IoCapacity::default(),
                    sustained: capacity(8_000, 500_000_000),
                    burst: IoCapacity::default(),
                    modification: Some(CapacityModification::WithCapacities {
                        state: CapacityModificationState::Modifying,
                        original: capacity(8_000, 500_000_000),
                        target: capacity(4_000, 250_000_000),
                    }),
                },
                VolumeCapacity {
                    st_dev: 2,
                    volume_id: "volume-state-only".to_owned(),
                    storage_kind: VolumeStorageKind::CloudBlock,
                    baseline: IoCapacity::default(),
                    sustained: capacity(4_000, 300_000_000),
                    burst: IoCapacity::default(),
                    modification: Some(CapacityModification::StateOnly {
                        state: CapacityModificationState::Modifying,
                    }),
                },
            ],
            issues: Vec::new(),
        };

        record_snapshot(&snapshot, &[]);

        assert_eq!(
            IO_CAPACITY_MODIFICATION_INFO
                .with_label_values(&[
                    "test-provider",
                    "volume-with-capacities",
                    "modifying",
                    "with_capacities",
                ])
                .get(),
            1
        );
        assert_eq!(
            IO_CAPACITY_IOPS
                .with_label_values(&[
                    "test-provider",
                    "volume-with-capacities",
                    "modification_original",
                    "aggregate",
                ])
                .get(),
            8_000
        );
        assert_eq!(
            IO_CAPACITY_IOPS
                .with_label_values(&[
                    "test-provider",
                    "volume-with-capacities",
                    "modification_target",
                    "aggregate",
                ])
                .get(),
            4_000
        );
        assert_eq!(
            IO_CAPACITY_MODIFICATION_INFO
                .with_label_values(&[
                    "test-provider",
                    "volume-state-only",
                    "modifying",
                    "state_only",
                ])
                .get(),
            1
        );
    }

    #[test]
    fn partial_snapshot_preserves_last_complete_values() {
        let provider = "test-provider-partial";
        let complete = IoCapacitySnapshot {
            provider: provider.to_owned(),
            observed_at: UNIX_EPOCH + Duration::from_secs(100),
            volumes: vec![VolumeCapacity {
                st_dev: 1,
                volume_id: "volume".to_owned(),
                storage_kind: VolumeStorageKind::CloudBlock,
                baseline: IoCapacity::default(),
                sustained: IoCapacity {
                    iops: IoDimension {
                        aggregate: Some(8_000),
                        ..Default::default()
                    },
                    ..Default::default()
                },
                burst: IoCapacity::default(),
                modification: None,
            }],
            issues: Vec::new(),
        };
        record_snapshot(&complete, &[]);

        let partial = IoCapacitySnapshot {
            provider: provider.to_owned(),
            observed_at: UNIX_EPOCH + Duration::from_secs(200),
            volumes: Vec::new(),
            issues: vec![CapacityProbeIssue::new("modification", "unavailable")],
        };
        record_partial_snapshot(&partial);

        assert_eq!(
            IO_CAPACITY_IOPS
                .with_label_values(&[provider, "volume", "sustained", "aggregate"])
                .get(),
            8_000
        );
        assert_eq!(
            IO_CAPACITY_LAST_OBSERVED_TIMESTAMP_SECONDS
                .with_label_values(&[provider])
                .get(),
            100
        );
        assert_eq!(
            IO_CAPACITY_LAST_ATTEMPT_TIMESTAMP_SECONDS
                .with_label_values(&[provider])
                .get(),
            200
        );
        assert_eq!(
            IO_CAPACITY_SNAPSHOT_COMPLETE
                .with_label_values(&[provider])
                .get(),
            0
        );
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
