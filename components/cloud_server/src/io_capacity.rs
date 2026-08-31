// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{
    collections::{HashMap, HashSet, hash_map::Entry},
    future::Future,
    path::PathBuf,
    pin::Pin,
    sync::Arc,
    time::{Duration, Instant, UNIX_EPOCH},
};

use cloud::{
    IoCapacity, IoCapacityProvider, IoCapacitySnapshot, LocalDevice, LocalDeviceRole,
    VolumeStorageKind, discover_local_device,
    metrics::{
        IO_CAPACITY_BYTES_PER_SECOND, IO_CAPACITY_DEVICE_INFO, IO_CAPACITY_IOPS,
        IO_CAPACITY_LAST_OBSERVED_TIMESTAMP_SECONDS, IO_CAPACITY_OBSERVE_ENABLED,
        IO_CAPACITY_PROBE_TOTAL,
    },
};
use file_system::{IoBudget, IoRateLimiter};
use futures::{StreamExt, stream::FuturesUnordered};
use rand::Rng;

const PROBE_TIMEOUT: Duration = Duration::from_secs(30);
const PROVIDER_CANDIDATE_TIMEOUT: Duration = Duration::from_secs(10);
const HEALTHY_INTERVAL: Duration = Duration::from_secs(5 * 60);
const MODIFYING_INTERVAL: Duration = Duration::from_secs(30);
const INITIAL_FAILURE_INTERVAL: Duration = Duration::from_secs(60);
const MAX_FAILURE_INTERVAL: Duration = Duration::from_secs(15 * 60);
const LAST_KNOWN_GOOD_TTL: Duration = Duration::from_secs(30 * 60);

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
    io_rate_limiter: Arc<IoRateLimiter>,
) {
    IO_CAPACITY_OBSERVE_ENABLED.set(i64::from(enabled));
    if !enabled {
        return;
    }
    runtime.spawn(async move {
        let mut budget_controller = DeviceBudgetController::new(io_rate_limiter);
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
                        wait_after_failure(&mut failure_interval, &mut budget_controller).await;
                        continue;
                    }
                    Err(_) => {
                        IO_CAPACITY_PROBE_TOTAL
                            .with_label_values(&["auto", "timeout", "initialize_exhausted"])
                            .inc();
                        wait_after_failure(&mut failure_interval, &mut budget_controller).await;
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
                    IO_CAPACITY_PROBE_TOTAL
                        .with_label_values(&[provider_name, "error", "device"])
                        .inc();
                    wait_after_failure(&mut failure_interval, &mut budget_controller).await;
                    continue;
                }
            };
            let detected =
                tokio::time::timeout(PROBE_TIMEOUT, capacity_provider.detect(&devices)).await;
            match detected {
                Ok(Ok(snapshot)) => {
                    let modifying = snapshot.modification_in_progress();
                    info!("I/O capacity discovery completed";
                        "provider" => snapshot.provider.as_str(),
                        "modification_in_progress" => modifying,
                        "volume_count" => snapshot.volumes.len(),
                        "device_count" => devices.len(),
                        "issue_count" => snapshot.issues.len());
                    debug!("I/O capacity discovery details";
                        "snapshot" => ?snapshot, "devices" => ?devices);
                    record_probe_issues(&snapshot);
                    record_snapshot(&snapshot, &devices);
                    let budgets = (!modifying)
                        .then(|| derive_complete_device_budgets(&snapshot, &devices))
                        .flatten();
                    if let Some(budgets) = budgets {
                        if !budget_controller.apply_complete(&budgets, Instant::now()) {
                            warn!("failed to install complete automatic I/O budgets";
                                "provider" => snapshot.provider.as_str());
                            budget_controller.expire_if_needed(Instant::now());
                        }
                    } else {
                        warn!("I/O capacity snapshot cannot refresh automatic budgets";
                            "provider" => snapshot.provider.as_str(),
                            "modification_in_progress" => modifying);
                        budget_controller.expire_if_needed(Instant::now());
                    }
                    IO_CAPACITY_PROBE_TOTAL
                        .with_label_values(&[snapshot.provider.as_str(), "success", "round"])
                        .inc();
                    failure_interval = INITIAL_FAILURE_INTERVAL;
                    if modifying {
                        wait_for_next_round(
                            MODIFYING_INTERVAL,
                            Duration::from_secs(5),
                            &mut budget_controller,
                        )
                        .await;
                    } else {
                        wait_for_next_round(
                            HEALTHY_INTERVAL,
                            Duration::from_secs(60),
                            &mut budget_controller,
                        )
                        .await;
                    }
                }
                Ok(Err(error)) => {
                    warn!("I/O capacity discovery failed";
                        "provider" => provider_name, "error" => ?error);
                    IO_CAPACITY_PROBE_TOTAL
                        .with_label_values(&[provider_name, "error", "round"])
                        .inc();
                    wait_after_failure(&mut failure_interval, &mut budget_controller).await;
                }
                Err(_) => {
                    IO_CAPACITY_PROBE_TOTAL
                        .with_label_values(&[provider_name, "timeout", "round"])
                        .inc();
                    wait_after_failure(&mut failure_interval, &mut budget_controller).await;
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

async fn wait_for_next_round(
    base: Duration,
    maximum_jitter: Duration,
    controller: &mut DeviceBudgetController,
) {
    let jitter_millis = maximum_jitter.as_millis() as u64;
    let jitter = if jitter_millis == 0 {
        Duration::ZERO
    } else {
        Duration::from_millis(rand::thread_rng().gen_range(0..=jitter_millis))
    };
    let wait = controller.cap_wait_until_expiry(Instant::now(), base + jitter);
    tokio::time::sleep(wait).await;
    controller.expire_if_needed(Instant::now());
}

async fn wait_after_failure(
    failure_interval: &mut Duration,
    controller: &mut DeviceBudgetController,
) {
    let current = *failure_interval;
    wait_for_next_round(current, Duration::ZERO, controller).await;
    *failure_interval = (*failure_interval * 2).min(MAX_FAILURE_INTERVAL);
}

fn clear_current_snapshot() {
    IO_CAPACITY_BYTES_PER_SECOND.reset();
    IO_CAPACITY_IOPS.reset();
    IO_CAPACITY_DEVICE_INFO.reset();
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
    debug!("derived complete per-device I/O budgets";
        "budgets" => ?derive_device_budgets(snapshot));
    clear_current_snapshot();
    let provider = snapshot.provider.as_str();
    record_capacity(
        provider,
        "instance",
        &snapshot.instance.instance_id,
        "baseline",
        &snapshot.instance.baseline,
    );
    record_capacity(
        provider,
        "instance",
        &snapshot.instance.instance_id,
        "sustained",
        &snapshot.instance.sustained,
    );
    record_capacity(
        provider,
        "instance",
        &snapshot.instance.instance_id,
        "burst",
        &snapshot.instance.burst,
    );
    for volume in &snapshot.volumes {
        for (tier, capacity) in [
            ("baseline", &volume.baseline),
            ("sustained", &volume.sustained),
            ("burst", &volume.burst),
        ] {
            record_capacity(provider, "volume", &volume.volume_id, tier, capacity);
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
    let timestamp = snapshot
        .observed_at
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64;
    IO_CAPACITY_LAST_OBSERVED_TIMESTAMP_SECONDS
        .with_label_values(&[provider])
        .set(timestamp);
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct DeviceIoBudget {
    st_dev: u64,
    iops_per_sec: u64,
    bytes_per_sec: u64,
}

struct DeviceBudgetController {
    io_rate_limiter: Arc<IoRateLimiter>,
    last_complete_at: Option<Instant>,
    active_devices: HashSet<u64>,
}

impl DeviceBudgetController {
    fn new(io_rate_limiter: Arc<IoRateLimiter>) -> Self {
        Self {
            io_rate_limiter,
            last_complete_at: None,
            active_devices: HashSet::new(),
        }
    }

    fn apply_complete(&mut self, budgets: &[DeviceIoBudget], now: Instant) -> bool {
        let Some(budgets) = budgets
            .iter()
            .map(|budget| {
                Some((
                    budget.st_dev,
                    IoBudget::new(budget.iops_per_sec, budget.bytes_per_sec)?,
                ))
            })
            .collect::<Option<Vec<_>>>()
        else {
            return false;
        };
        if budgets
            .iter()
            .any(|(_, budget)| budget.iops_per_sec.get() < 2 || budget.bytes_per_sec.get() < 2)
        {
            return false;
        }

        let next_devices = budgets
            .iter()
            .map(|(st_dev, _)| *st_dev)
            .collect::<HashSet<_>>();
        for (st_dev, budget) in budgets {
            if !self.io_rate_limiter.set_device_io_budget(st_dev, budget) {
                return false;
            }
        }
        for st_dev in self.active_devices.difference(&next_devices) {
            self.io_rate_limiter.clear_device_io_budget(*st_dev);
        }
        self.active_devices = next_devices;
        self.last_complete_at = Some(now);
        info!("automatic per-device I/O budgets refreshed";
            "device_count" => self.active_devices.len(),
            "lkg_ttl_seconds" => LAST_KNOWN_GOOD_TTL.as_secs());
        true
    }

    fn expire_if_needed(&mut self, now: Instant) -> bool {
        let Some(last_complete_at) = self.last_complete_at else {
            return false;
        };
        let age = now
            .checked_duration_since(last_complete_at)
            .unwrap_or_default();
        if age < LAST_KNOWN_GOOD_TTL {
            return false;
        }

        for st_dev in self.active_devices.drain() {
            self.io_rate_limiter.clear_device_io_budget(st_dev);
        }
        self.last_complete_at = None;
        warn!("automatic per-device I/O budgets expired; using manual limiter configuration";
            "last_known_good_age_seconds" => age.as_secs());
        true
    }

    fn cap_wait_until_expiry(&self, now: Instant, requested: Duration) -> Duration {
        let Some(last_complete_at) = self.last_complete_at else {
            return requested;
        };
        let age = now
            .checked_duration_since(last_complete_at)
            .unwrap_or_default();
        requested.min(LAST_KNOWN_GOOD_TTL.saturating_sub(age))
    }
}

fn derive_complete_device_budgets(
    snapshot: &IoCapacitySnapshot,
    devices: &[LocalDevice],
) -> Option<Vec<DeviceIoBudget>> {
    let observed_devices = snapshot
        .volumes
        .iter()
        .map(|volume| volume.st_dev)
        .collect::<HashSet<_>>();
    if devices
        .iter()
        .any(|device| !observed_devices.contains(&device.st_dev))
    {
        return None;
    }
    let expected = snapshot
        .volumes
        .iter()
        .filter(|volume| volume.storage_kind == VolumeStorageKind::CloudBlock)
        .count();
    let budgets = derive_device_budgets(snapshot);
    (budgets.len() == expected
        && budgets
            .iter()
            .all(|budget| budget.iops_per_sec > 1 && budget.bytes_per_sec > 1))
    .then_some(budgets)
}

/// Derives complete per-device sustained budgets without creating an extra
/// instance-level limiter. Each dimension is scaled only when the sum of
/// cloud-block device budgets exceeds the corresponding instance capacity.
/// Devices missing either dimension are omitted so a controller can retain its
/// last-known-good or explicit manual budget instead of overwriting it.
fn derive_device_budgets(snapshot: &IoCapacitySnapshot) -> Vec<DeviceIoBudget> {
    let mut budgets = snapshot
        .volumes
        .iter()
        .filter(|volume| volume.storage_kind == VolumeStorageKind::CloudBlock)
        .filter_map(|volume| {
            let iops_per_sec = volume.sustained.iops.aggregate?;
            let bytes_per_sec = volume.sustained.bytes_per_sec.aggregate?;
            (iops_per_sec > 0 && bytes_per_sec > 0).then_some(DeviceIoBudget {
                st_dev: volume.st_dev,
                iops_per_sec,
                bytes_per_sec,
            })
        })
        .collect::<Vec<_>>();
    let total_iops = budgets.iter().fold(0u64, |total, budget| {
        total.saturating_add(budget.iops_per_sec)
    });
    let total_bytes = budgets.iter().fold(0u64, |total, budget| {
        total.saturating_add(budget.bytes_per_sec)
    });
    let instance_iops = snapshot.instance.sustained.iops.aggregate;
    let instance_bytes = snapshot.instance.sustained.bytes_per_sec.aggregate;
    for budget in &mut budgets {
        budget.iops_per_sec = scale_dimension(budget.iops_per_sec, total_iops, instance_iops);
        budget.bytes_per_sec = scale_dimension(budget.bytes_per_sec, total_bytes, instance_bytes);
    }
    budgets.sort_unstable_by_key(|budget| budget.st_dev);
    budgets
}

fn scale_dimension(value: u64, total: u64, instance_capacity: Option<u64>) -> u64 {
    let Some(instance_capacity) = instance_capacity.filter(|capacity| *capacity > 0) else {
        return value;
    };
    if total <= instance_capacity {
        return value;
    }
    ((value as u128 * instance_capacity as u128) / total as u128) as u64
}

fn record_capacity(provider: &str, scope: &str, resource: &str, tier: &str, capacity: &IoCapacity) {
    for (direction, value) in [
        ("aggregate", capacity.bytes_per_sec.aggregate),
        ("read", capacity.bytes_per_sec.read),
        ("write", capacity.bytes_per_sec.write),
    ] {
        if let Some(value) = value {
            IO_CAPACITY_BYTES_PER_SECOND
                .with_label_values(&[provider, scope, resource, tier, direction])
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
                .with_label_values(&[provider, scope, resource, tier, direction])
                .set(value as i64);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{fs, time::SystemTime};

    use cloud::{InstanceCapacity, IoDimension, VolumeCapacity};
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

    #[test]
    fn scales_only_the_dimension_over_instance_capacity() {
        let snapshot = capacity_snapshot(
            Some(250),
            Some(150),
            vec![
                volume(1, Some(100), Some(100)),
                volume(2, Some(100), Some(100)),
            ],
        );

        assert_eq!(
            derive_device_budgets(&snapshot),
            vec![
                DeviceIoBudget {
                    st_dev: 1,
                    iops_per_sec: 100,
                    bytes_per_sec: 75,
                },
                DeviceIoBudget {
                    st_dev: 2,
                    iops_per_sec: 100,
                    bytes_per_sec: 75,
                },
            ]
        );
    }

    #[test]
    fn incomplete_device_budget_is_not_refreshed() {
        let snapshot = capacity_snapshot(
            Some(250),
            Some(250),
            vec![volume(1, Some(100), None), volume(2, Some(100), Some(100))],
        );

        assert_eq!(
            derive_device_budgets(&snapshot),
            vec![DeviceIoBudget {
                st_dev: 2,
                iops_per_sec: 100,
                bytes_per_sec: 100,
            }]
        );
        assert!(
            derive_complete_device_budgets(&snapshot, &[local_device(1), local_device(2)])
                .is_none()
        );
    }

    #[test]
    fn complete_budget_refresh_uses_lkg_then_falls_back_after_thirty_minutes() {
        let limiter = Arc::new(IoRateLimiter::new_for_test());
        let mut controller = DeviceBudgetController::new(limiter);
        let now = Instant::now();
        let budgets = vec![DeviceIoBudget {
            st_dev: 7,
            iops_per_sec: 3_000,
            bytes_per_sec: 125 * 1024 * 1024,
        }];

        assert!(controller.apply_complete(&budgets, now));
        assert_eq!(controller.active_devices, HashSet::from([7]));
        assert!(!controller.expire_if_needed(now + LAST_KNOWN_GOOD_TTL - Duration::from_secs(1)));
        assert_eq!(
            controller.cap_wait_until_expiry(now, Duration::from_secs(60)),
            Duration::from_secs(60)
        );

        assert!(controller.expire_if_needed(now + LAST_KNOWN_GOOD_TTL));
        assert!(controller.active_devices.is_empty());
        assert!(controller.last_complete_at.is_none());

        assert!(controller.apply_complete(&budgets, now + LAST_KNOWN_GOOD_TTL));
        assert_eq!(controller.active_devices, HashSet::from([7]));
    }

    #[test]
    fn retry_wait_is_capped_at_lkg_expiry() {
        let limiter = Arc::new(IoRateLimiter::new_for_test());
        let mut controller = DeviceBudgetController::new(limiter);
        let now = Instant::now();
        assert!(controller.apply_complete(
            &[DeviceIoBudget {
                st_dev: 7,
                iops_per_sec: 3_000,
                bytes_per_sec: 125 * 1024 * 1024,
            }],
            now,
        ));

        assert_eq!(
            controller.cap_wait_until_expiry(
                now + LAST_KNOWN_GOOD_TTL - Duration::from_secs(10),
                MAX_FAILURE_INTERVAL,
            ),
            Duration::from_secs(10)
        );
    }

    fn capacity_snapshot(
        instance_iops: Option<u64>,
        instance_bytes: Option<u64>,
        volumes: Vec<VolumeCapacity>,
    ) -> IoCapacitySnapshot {
        let sustained = IoCapacity {
            iops: IoDimension {
                aggregate: instance_iops,
                ..Default::default()
            },
            bytes_per_sec: IoDimension {
                aggregate: instance_bytes,
                ..Default::default()
            },
        };
        IoCapacitySnapshot {
            provider: "test".to_owned(),
            observed_at: SystemTime::now(),
            instance: InstanceCapacity {
                instance_id: "i-test".to_owned(),
                instance_type: "test".to_owned(),
                baseline: sustained.clone(),
                sustained,
                burst: IoCapacity::default(),
            },
            volumes,
            issues: Vec::new(),
        }
    }

    fn volume(st_dev: u64, iops: Option<u64>, bytes: Option<u64>) -> VolumeCapacity {
        VolumeCapacity {
            st_dev,
            volume_id: format!("vol-{st_dev}"),
            volume_type: "test".to_owned(),
            storage_kind: VolumeStorageKind::CloudBlock,
            baseline: IoCapacity::default(),
            sustained: IoCapacity {
                iops: IoDimension {
                    aggregate: iops,
                    ..Default::default()
                },
                bytes_per_sec: IoDimension {
                    aggregate: bytes,
                    ..Default::default()
                },
            },
            burst: IoCapacity::default(),
            modification: None,
        }
    }

    fn local_device(st_dev: u64) -> LocalDevice {
        LocalDevice {
            path: PathBuf::from(format!("/device-{st_dev}")),
            role: LocalDeviceRole::Data,
            st_dev,
            serial: None,
            kernel_device: None,
        }
    }
}
