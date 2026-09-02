// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

#[cfg(any(target_os = "linux", test))]
use std::io;
use std::{
    collections::{HashMap, HashSet, hash_map::Entry},
    future::Future,
    path::PathBuf,
    pin::Pin,
    sync::Arc,
    time::{Duration, Instant, UNIX_EPOCH},
};
#[cfg(target_os = "linux")]
use std::{os::unix::fs::MetadataExt, path::Path};

use cloud::{
    IoCapacity, IoCapacityProvider, IoCapacitySnapshot, LocalDevice, LocalDeviceRole,
    VolumeStorageKind, discover_local_device,
    metrics::{
        IO_CAPACITY_BYTES_PER_SECOND, IO_CAPACITY_CONTROLLER_STATE, IO_CAPACITY_DEVICE_INFO,
        IO_CAPACITY_IOPS, IO_CAPACITY_LAST_OBSERVED_TIMESTAMP_SECONDS, IO_CAPACITY_OBSERVE_ENABLED,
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

#[cfg(target_os = "linux")]
// A 200 ms feedback loop, together with the limiter's 90% target, leaves
// feedback headroom for I/O completed before the latest sample takes effect.
const DEVICE_IO_SAMPLE_INTERVAL: Duration = Duration::from_millis(200);
#[cfg(target_os = "linux")]
const SYSFS_BLOCK_ROOT: &str = "/sys/dev/block";
#[cfg(any(target_os = "linux", test))]
const SECTOR_BYTES: u64 = 512;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum IoCapacityControllerState {
    ProviderFresh,
    ProviderLastKnownGood,
    Manual,
    Unrestricted,
}

impl IoCapacityControllerState {
    const ALL: [Self; 4] = [
        Self::ProviderFresh,
        Self::ProviderLastKnownGood,
        Self::Manual,
        Self::Unrestricted,
    ];

    fn as_str(self) -> &'static str {
        match self {
            Self::ProviderFresh => "provider_fresh",
            Self::ProviderLastKnownGood => "provider_lkg",
            Self::Manual => "manual",
            Self::Unrestricted => "unrestricted",
        }
    }
}

fn fallback_controller_state(manual_fallback_configured: bool) -> IoCapacityControllerState {
    if manual_fallback_configured {
        IoCapacityControllerState::Manual
    } else {
        IoCapacityControllerState::Unrestricted
    }
}

fn record_controller_state(state: IoCapacityControllerState) {
    for candidate in IoCapacityControllerState::ALL {
        IO_CAPACITY_CONTROLLER_STATE
            .with_label_values(&[candidate.as_str()])
            .set(i64::from(candidate == state));
    }
}

#[cfg(any(target_os = "linux", test))]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct BlockIoCounters {
    read_ios: u64,
    read_sectors: u64,
    write_ios: u64,
    write_sectors: u64,
    in_flight: u64,
    discard_ios: u64,
    discard_sectors: u64,
    flush_ios: u64,
}

#[cfg(any(target_os = "linux", test))]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct DeviceIoRate {
    iops_per_sec: u64,
    bytes_per_sec: u64,
    backlogged: bool,
    stalled: bool,
}

#[cfg(any(target_os = "linux", test))]
#[derive(Clone, Debug, Eq, PartialEq)]
struct DeviceIoTarget {
    st_dev: u64,
}

#[cfg(any(target_os = "linux", test))]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct SamplingFailureStatus {
    first_failure: bool,
    expired: bool,
    newly_expired: bool,
}

#[cfg(any(target_os = "linux", test))]
#[derive(Debug)]
struct SamplingFailure {
    since: Instant,
    expiry_reported: bool,
}

#[cfg(any(target_os = "linux", test))]
#[derive(Debug, Default)]
struct SamplingFailures {
    devices: HashMap<u64, SamplingFailure>,
}

#[cfg(any(target_os = "linux", test))]
impl SamplingFailures {
    fn record(&mut self, st_dev: u64, now: Instant) -> SamplingFailureStatus {
        let first_failure = !self.devices.contains_key(&st_dev);
        let failure = self.devices.entry(st_dev).or_insert(SamplingFailure {
            since: now,
            expiry_reported: false,
        });
        let expired = now
            .checked_duration_since(failure.since)
            .unwrap_or_default()
            >= LAST_KNOWN_GOOD_TTL;
        let newly_expired = expired && !failure.expiry_reported;
        failure.expiry_reported |= expired;
        SamplingFailureStatus {
            first_failure,
            expired,
            newly_expired,
        }
    }

    fn recover(&mut self, st_dev: u64) -> bool {
        self.devices.remove(&st_dev).is_some()
    }
}

#[cfg(any(target_os = "linux", test))]
fn reconcile_device_targets(
    known: &mut HashMap<u64, DeviceIoTarget>,
    current: &[DeviceIoTarget],
) -> HashSet<u64> {
    let current = current
        .iter()
        .cloned()
        .map(|target| (target.st_dev, target))
        .collect::<HashMap<_, _>>();
    let known_st_devs = known.keys().copied().collect::<HashSet<_>>();
    let current_st_devs = current.keys().copied().collect::<HashSet<_>>();
    let changed = known_st_devs
        .symmetric_difference(&current_st_devs)
        .copied()
        .collect();
    *known = current;
    changed
}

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
    manual_fallback_configured: bool,
    data_paths: Vec<PathBuf>,
    raft_paths: Vec<PathBuf>,
    io_rate_limiter: Arc<IoRateLimiter>,
) {
    let supported = cfg!(target_os = "linux");
    let fallback_state = fallback_controller_state(manual_fallback_configured);
    IO_CAPACITY_OBSERVE_ENABLED.set(i64::from(enabled && supported));
    if !enabled {
        record_controller_state(fallback_state);
        return;
    }
    if !supported {
        record_controller_state(fallback_state);
        warn!("automatic I/O capacity pacing requires Linux block-device feedback";
            "fallback" => fallback_state.as_str());
        return;
    }
    record_controller_state(fallback_state);
    let (feedback_plan_tx, feedback_plan_rx) =
        tokio::sync::watch::channel(None::<Arc<AutomaticIoBudgetPlan>>);
    spawn_device_io_sampler(
        runtime,
        data_paths.clone(),
        raft_paths.clone(),
        Arc::clone(&io_rate_limiter),
        feedback_plan_rx,
    );
    runtime.spawn(async move {
        let mut budget_controller =
            DeviceBudgetController::new(io_rate_limiter, feedback_plan_tx, fallback_state);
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
                    let plan = (!modifying)
                        .then(|| derive_complete_device_budgets(&snapshot, &devices))
                        .flatten();
                    if let Some(plan) = plan {
                        if !budget_controller.apply_complete(plan, Instant::now()) {
                            warn!("failed to install complete automatic I/O budgets";
                                "provider" => snapshot.provider.as_str());
                            budget_controller.retain_after_unusable_refresh(Instant::now());
                        }
                    } else {
                        warn!("I/O capacity snapshot cannot refresh automatic budgets";
                            "provider" => snapshot.provider.as_str(),
                            "modification_in_progress" => modifying);
                        budget_controller.retain_after_unusable_refresh(Instant::now());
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

#[cfg(target_os = "linux")]
type DeviceIoSample = (DeviceIoTarget, io::Result<BlockIoCounters>);
#[cfg(target_os = "linux")]
type DeviceIoSampleRound = cloud::Result<(Vec<DeviceIoTarget>, Vec<DeviceIoSample>, Instant)>;

#[cfg(target_os = "linux")]
fn discover_device_io_targets(
    data_paths: &[PathBuf],
    raft_paths: &[PathBuf],
) -> cloud::Result<Vec<DeviceIoTarget>> {
    let mut seen = HashSet::new();
    let mut targets = Vec::new();
    for path in data_paths.iter().chain(raft_paths) {
        let st_dev = std::fs::metadata(path)?.dev();
        if seen.insert(st_dev) {
            targets.push(DeviceIoTarget { st_dev });
        }
    }
    Ok(targets)
}

#[cfg(target_os = "linux")]
fn spawn_device_io_sample_round(
    data_paths: Arc<Vec<PathBuf>>,
    raft_paths: Arc<Vec<PathBuf>>,
) -> tokio::task::JoinHandle<DeviceIoSampleRound> {
    tokio::task::spawn_blocking(move || {
        let current_targets =
            discover_device_io_targets(data_paths.as_slice(), raft_paths.as_slice())?;
        let samples = current_targets
            .iter()
            .cloned()
            .map(|target| {
                let sample = read_block_io_counters(target.st_dev, Path::new(SYSFS_BLOCK_ROOT));
                (target, sample)
            })
            .collect::<Vec<_>>();
        Ok((current_targets, samples, Instant::now()))
    })
}

#[cfg(target_os = "linux")]
fn invalidate_known_device_samples(
    io_rate_limiter: &IoRateLimiter,
    targets: &HashMap<u64, DeviceIoTarget>,
    failures: &mut SamplingFailures,
    previous: &mut HashMap<u64, (BlockIoCounters, Instant)>,
    now: Instant,
) {
    for st_dev in targets.keys().copied().collect::<Vec<_>>() {
        invalidate_device_sample(io_rate_limiter, failures, previous, st_dev, now);
    }
    expire_failed_device_feedback(io_rate_limiter, failures, now);
}

#[cfg(target_os = "linux")]
fn spawn_device_io_sampler(
    runtime: &tokio::runtime::Runtime,
    data_paths: Vec<PathBuf>,
    raft_paths: Vec<PathBuf>,
    io_rate_limiter: Arc<IoRateLimiter>,
    feedback_plan: tokio::sync::watch::Receiver<Option<Arc<AutomaticIoBudgetPlan>>>,
) {
    runtime.spawn(async move {
        let data_paths = Arc::new(data_paths);
        let raft_paths = Arc::new(raft_paths);
        let mut targets = HashMap::<u64, DeviceIoTarget>::new();
        let mut previous = HashMap::<u64, (BlockIoCounters, Instant)>::new();
        let mut rates = HashMap::<u64, DeviceIoRate>::new();
        let mut failures = SamplingFailures::default();
        let mut pending_round: Option<tokio::task::JoinHandle<DeviceIoSampleRound>> = None;
        let mut interval = tokio::time::interval(DEVICE_IO_SAMPLE_INTERVAL);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut sampler_unavailable = false;
        loop {
            interval.tick().await;
            let completed_round = match pending_round.as_ref() {
                Some(round) if !round.is_finished() => {
                    if !sampler_unavailable {
                        warn!("I/O load sampling did not finish before the next interval");
                    }
                    sampler_unavailable = true;
                    invalidate_known_device_samples(
                        &io_rate_limiter,
                        &targets,
                        &mut failures,
                        &mut previous,
                        Instant::now(),
                    );
                    continue;
                }
                Some(_) => pending_round.take(),
                None => None,
            };
            pending_round = Some(spawn_device_io_sample_round(
                Arc::clone(&data_paths),
                Arc::clone(&raft_paths),
            ));
            let Some(round) = completed_round else {
                continue;
            };

            let (current_targets, samples, observed_at) = match round.await {
                Ok(Ok(round)) => {
                    if sampler_unavailable {
                        info!("I/O load sampling recovered");
                    }
                    sampler_unavailable = false;
                    round
                }
                Ok(Err(error)) => {
                    if !sampler_unavailable {
                        warn!("failed to resolve devices for the I/O load sampler";
                            "error" => ?error);
                    }
                    sampler_unavailable = true;
                    invalidate_known_device_samples(
                        &io_rate_limiter,
                        &targets,
                        &mut failures,
                        &mut previous,
                        Instant::now(),
                    );
                    continue;
                }
                Err(error) => {
                    if !sampler_unavailable {
                        warn!("I/O load sampler task failed"; "error" => ?error);
                    }
                    sampler_unavailable = true;
                    invalidate_known_device_samples(
                        &io_rate_limiter,
                        &targets,
                        &mut failures,
                        &mut previous,
                        Instant::now(),
                    );
                    continue;
                }
            };

            let previous_targets = targets.keys().copied().collect::<HashSet<_>>();
            let current_st_devs = current_targets
                .iter()
                .map(|target| target.st_dev)
                .collect::<HashSet<_>>();
            for st_dev in reconcile_device_targets(&mut targets, &current_targets) {
                io_rate_limiter.clear_device_io_observation(st_dev);
                previous.remove(&st_dev);
            }
            for st_dev in previous_targets.difference(&current_st_devs).copied() {
                let status = invalidate_device_sample(
                    &io_rate_limiter,
                    &mut failures,
                    &mut previous,
                    st_dev,
                    observed_at,
                );
                if status.first_failure {
                    warn!("I/O load sampler target disappeared"; "st_dev" => st_dev);
                }
            }

            rates.clear();
            for (target, sample) in samples {
                let counters = match sample {
                    Ok(counters) => counters,
                    Err(error) => {
                        let status = invalidate_device_sample(
                            &io_rate_limiter,
                            &mut failures,
                            &mut previous,
                            target.st_dev,
                            observed_at,
                        );
                        if status.first_failure {
                            warn!("failed to sample local block-device I/O";
                                "st_dev" => target.st_dev,
                                "error" => ?error);
                        }
                        continue;
                    }
                };

                let previous_sample = previous.insert(target.st_dev, (counters, observed_at));
                let Some((previous_counters, previous_at)) = previous_sample else {
                    io_rate_limiter.clear_device_io_observation(target.st_dev);
                    continue;
                };
                let elapsed = observed_at
                    .checked_duration_since(previous_at)
                    .unwrap_or_default();
                let Some(rate) = derive_device_io_rate(previous_counters, counters, elapsed) else {
                    let status = invalidate_device_sample(
                        &io_rate_limiter,
                        &mut failures,
                        &mut previous,
                        target.st_dev,
                        observed_at,
                    );
                    if status.first_failure {
                        warn!("discarding reset or invalid block-device I/O sample";
                            "st_dev" => target.st_dev);
                    }
                    continue;
                };
                rates.insert(target.st_dev, rate);
            }

            let plan = feedback_plan.borrow().clone();
            submit_device_io_rates(
                &io_rate_limiter,
                plan.as_deref(),
                &mut failures,
                &mut rates,
                observed_at,
            );
        }
    });
}

#[cfg(target_os = "linux")]
fn invalidate_device_sample(
    io_rate_limiter: &IoRateLimiter,
    failures: &mut SamplingFailures,
    previous: &mut HashMap<u64, (BlockIoCounters, Instant)>,
    st_dev: u64,
    now: Instant,
) -> SamplingFailureStatus {
    previous.remove(&st_dev);
    invalidate_device_feedback(io_rate_limiter, failures, st_dev, now)
}

#[cfg(any(target_os = "linux", test))]
fn invalidate_device_feedback(
    io_rate_limiter: &IoRateLimiter,
    failures: &mut SamplingFailures,
    st_dev: u64,
    now: Instant,
) -> SamplingFailureStatus {
    io_rate_limiter.clear_device_io_observation(st_dev);
    let status = failures.record(st_dev, now);
    if status.expired {
        io_rate_limiter.fall_back_device_io_to_static_low(st_dev);
    }
    if status.newly_expired {
        warn!("block-device I/O feedback remained unavailable; using static Low floor";
            "st_dev" => st_dev,
            "failure_seconds" => LAST_KNOWN_GOOD_TTL.as_secs());
    }
    status
}

#[cfg(any(target_os = "linux", test))]
fn submit_device_io_rates(
    io_rate_limiter: &IoRateLimiter,
    feedback_plan: Option<&AutomaticIoBudgetPlan>,
    failures: &mut SamplingFailures,
    rates: &mut HashMap<u64, DeviceIoRate>,
    observed_at: Instant,
) {
    if let Some(plan) = feedback_plan {
        if !plan.apply_raft_pressure(rates) {
            for target in &plan.data_targets {
                rates.remove(&target.st_dev);
                let status = invalidate_device_feedback(
                    io_rate_limiter,
                    failures,
                    target.st_dev,
                    observed_at,
                );
                if status.first_failure {
                    warn!("incomplete RAFT device feedback paused DATA Low pacing";
                        "st_dev" => target.st_dev);
                }
            }
        }
    }

    for (st_dev, rate) in rates.drain() {
        if failures.recover(st_dev) {
            info!("I/O load sampling recovered"; "st_dev" => st_dev);
        }
        io_rate_limiter.observe_device_io(
            st_dev,
            rate.iops_per_sec,
            rate.bytes_per_sec,
            rate.backlogged,
            rate.stalled,
        );
    }
    expire_failed_device_feedback(io_rate_limiter, failures, observed_at);
}

#[cfg(any(target_os = "linux", test))]
fn expire_failed_device_feedback(
    io_rate_limiter: &IoRateLimiter,
    failures: &mut SamplingFailures,
    now: Instant,
) {
    let st_devs = failures.devices.keys().copied().collect::<Vec<_>>();
    for st_dev in st_devs {
        let status = failures.record(st_dev, now);
        if status.expired {
            io_rate_limiter.fall_back_device_io_to_static_low(st_dev);
        }
        if status.newly_expired {
            warn!("block-device I/O feedback remained unavailable; using static Low floor";
                "st_dev" => st_dev,
                "failure_seconds" => LAST_KNOWN_GOOD_TTL.as_secs());
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn spawn_device_io_sampler(
    _runtime: &tokio::runtime::Runtime,
    _data_paths: Vec<PathBuf>,
    _raft_paths: Vec<PathBuf>,
    _io_rate_limiter: Arc<IoRateLimiter>,
    _feedback_plan: tokio::sync::watch::Receiver<Option<Arc<AutomaticIoBudgetPlan>>>,
) {
}

#[cfg(target_os = "linux")]
fn read_block_io_counters(st_dev: u64, sysfs_block_root: &Path) -> io::Result<BlockIoCounters> {
    let dev = st_dev as libc::dev_t;
    let major = libc::major(dev);
    let minor = libc::minor(dev);
    let path = sysfs_block_root
        .join(format!("{major}:{minor}"))
        .join("stat");
    let input = std::fs::read_to_string(&path).map_err(|error| {
        io::Error::new(
            error.kind(),
            format!("read block statistics from {}: {error}", path.display()),
        )
    })?;
    parse_block_io_counters(&input)
}

#[cfg(any(target_os = "linux", test))]
fn parse_block_io_counters(input: &str) -> io::Result<BlockIoCounters> {
    let values = input
        .split_whitespace()
        .map(|value| {
            value.parse::<u64>().map_err(|error| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("invalid block I/O counter {value:?}: {error}"),
                )
            })
        })
        .collect::<io::Result<Vec<_>>>()?;
    if values.len() < 11 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "block I/O statistics contain {} fields, expected at least 11",
                values.len()
            ),
        ));
    }

    Ok(BlockIoCounters {
        read_ios: values[0],
        read_sectors: values[2],
        write_ios: values[4],
        write_sectors: values[6],
        in_flight: values[8],
        discard_ios: values.get(11).copied().unwrap_or(0),
        discard_sectors: values.get(13).copied().unwrap_or(0),
        flush_ios: values.get(15).copied().unwrap_or(0),
    })
}

#[cfg(any(target_os = "linux", test))]
fn derive_device_io_rate(
    previous: BlockIoCounters,
    current: BlockIoCounters,
    elapsed: Duration,
) -> Option<DeviceIoRate> {
    let iops = current
        .read_ios
        .checked_sub(previous.read_ios)?
        .checked_add(current.write_ios.checked_sub(previous.write_ios)?)?
        .checked_add(current.discard_ios.checked_sub(previous.discard_ios)?)?
        .checked_add(current.flush_ios.checked_sub(previous.flush_ios)?)?;
    let sectors = current
        .read_sectors
        .checked_sub(previous.read_sectors)?
        .checked_add(current.write_sectors.checked_sub(previous.write_sectors)?)?
        .checked_add(
            current
                .discard_sectors
                .checked_sub(previous.discard_sectors)?,
        )?;
    let bytes = sectors.checked_mul(SECTOR_BYTES)?;
    let backlogged = current.in_flight > 0;
    let stalled = iops == 0 && bytes == 0 && backlogged;
    Some(DeviceIoRate {
        iops_per_sec: rate_per_second(iops, elapsed)?,
        bytes_per_sec: rate_per_second(bytes, elapsed)?,
        backlogged,
        stalled,
    })
}

#[cfg(any(target_os = "linux", test))]
fn rate_per_second(delta: u64, elapsed: Duration) -> Option<u64> {
    let elapsed_nanos = elapsed.as_nanos();
    if elapsed_nanos == 0 {
        return None;
    }
    let scaled = u128::from(delta) * 1_000_000_000 / elapsed_nanos;
    Some(scaled.min(u128::from(u64::MAX)) as u64)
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
    controller.retain_after_unusable_refresh(Instant::now());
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
        "budgets" => ?derive_device_budgets(snapshot, devices));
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

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct IoRateValue {
    iops_per_sec: u64,
    bytes_per_sec: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct DeviceIoBudget {
    st_dev: u64,
    role: LocalDeviceRole,
    iops_per_sec: u64,
    bytes_per_sec: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct DeviceFeedbackTarget {
    st_dev: u64,
    rate: IoRateValue,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct AutomaticIoBudgetPlan {
    budgets: Vec<DeviceIoBudget>,
    instance_target: IoRateValue,
    data_targets: Vec<DeviceFeedbackTarget>,
    raft_only_devices: Vec<u64>,
}

impl AutomaticIoBudgetPlan {
    fn new(instance_capacity: IoBudget, budgets: Vec<DeviceIoBudget>) -> Option<Self> {
        let (instance_iops, instance_bytes) = instance_capacity.feedback_target_rates();
        let mut data_targets = Vec::new();
        let mut raft_only_devices = Vec::new();
        for budget in &budgets {
            let capacity = IoBudget::new(budget.iops_per_sec, budget.bytes_per_sec)?;
            if capacity.iops_per_sec.get() < 2 || capacity.bytes_per_sec.get() < 2 {
                return None;
            }
            if budget.role == LocalDeviceRole::Raft {
                raft_only_devices.push(budget.st_dev);
            } else {
                let (iops_per_sec, bytes_per_sec) = capacity.feedback_target_rates();
                data_targets.push(DeviceFeedbackTarget {
                    st_dev: budget.st_dev,
                    rate: IoRateValue {
                        iops_per_sec,
                        bytes_per_sec,
                    },
                });
            }
        }
        Some(Self {
            budgets,
            instance_target: IoRateValue {
                iops_per_sec: instance_iops,
                bytes_per_sec: instance_bytes,
            },
            data_targets,
            raft_only_devices,
        })
    }

    /// Adds only RAFT-only traffic that exceeds unused instance headroom to
    /// DATA observations. DATA-and-RAFT devices already carry both workloads
    /// in their own physical-device sample.
    ///
    /// Returns false when any required RAFT-only sample is unavailable.
    #[cfg(any(target_os = "linux", test))]
    fn apply_raft_pressure(&self, rates: &mut HashMap<u64, DeviceIoRate>) -> bool {
        let mut raft_rate = IoRateValue::default();
        let mut raft_backlogged = false;
        let mut raft_stalled = false;
        for st_dev in &self.raft_only_devices {
            let Some(rate) = rates.get(st_dev) else {
                return false;
            };
            raft_rate.iops_per_sec = raft_rate.iops_per_sec.saturating_add(rate.iops_per_sec);
            raft_rate.bytes_per_sec = raft_rate.bytes_per_sec.saturating_add(rate.bytes_per_sec);
            raft_backlogged |= rate.backlogged;
            raft_stalled |= rate.stalled;
        }

        let total_iops_target = self
            .data_targets
            .iter()
            .map(|target| u128::from(target.rate.iops_per_sec))
            .fold(0u128, u128::saturating_add);
        let total_byte_target = self
            .data_targets
            .iter()
            .map(|target| u128::from(target.rate.bytes_per_sec))
            .fold(0u128, u128::saturating_add);
        let iops_excess = instance_excess(
            self.instance_target.iops_per_sec,
            total_iops_target,
            raft_rate.iops_per_sec,
        );
        let byte_excess = instance_excess(
            self.instance_target.bytes_per_sec,
            total_byte_target,
            raft_rate.bytes_per_sec,
        );

        for target in &self.data_targets {
            let Some(rate) = rates.get_mut(&target.st_dev) else {
                continue;
            };
            let iops_charge =
                proportional_charge(iops_excess, target.rate.iops_per_sec, total_iops_target);
            let byte_charge =
                proportional_charge(byte_excess, target.rate.bytes_per_sec, total_byte_target);
            rate.iops_per_sec = rate.iops_per_sec.saturating_add(iops_charge);
            rate.bytes_per_sec = rate.bytes_per_sec.saturating_add(byte_charge);
            let pressured = iops_charge > 0 || byte_charge > 0;
            // A stalled RAFT device has no completion rate to charge. Propagate
            // its queue pressure so blocked High traffic cannot look idle.
            if pressured || raft_stalled {
                rate.backlogged |= raft_backlogged || raft_stalled;
            }
            rate.stalled |= raft_stalled;
        }
        true
    }
}

#[cfg(any(target_os = "linux", test))]
fn instance_excess(instance_target: u64, data_target: u128, raft_observed: u64) -> u128 {
    data_target
        .saturating_add(u128::from(raft_observed))
        .saturating_sub(u128::from(instance_target))
}

#[cfg(any(target_os = "linux", test))]
fn proportional_charge(excess: u128, target: u64, total_target: u128) -> u64 {
    if total_target == 0 {
        return 0;
    }
    // Rounding up avoids undercharging shared excess without carrying
    // remainder state between sample rounds.
    excess
        .saturating_mul(u128::from(target))
        .div_ceil(total_target)
        .min(u128::from(u64::MAX)) as u64
}

struct DeviceBudgetController {
    io_rate_limiter: Arc<IoRateLimiter>,
    feedback_plan: tokio::sync::watch::Sender<Option<Arc<AutomaticIoBudgetPlan>>>,
    last_complete_at: Option<Instant>,
    active_devices: HashSet<u64>,
    state: IoCapacityControllerState,
    fallback_state: IoCapacityControllerState,
}

impl DeviceBudgetController {
    fn new(
        io_rate_limiter: Arc<IoRateLimiter>,
        feedback_plan: tokio::sync::watch::Sender<Option<Arc<AutomaticIoBudgetPlan>>>,
        fallback_state: IoCapacityControllerState,
    ) -> Self {
        record_controller_state(fallback_state);
        Self {
            io_rate_limiter,
            feedback_plan,
            last_complete_at: None,
            active_devices: HashSet::new(),
            state: fallback_state,
            fallback_state,
        }
    }

    fn set_state(&mut self, state: IoCapacityControllerState) {
        if self.state != state {
            self.state = state;
            record_controller_state(state);
        }
    }

    fn apply_complete(&mut self, plan: AutomaticIoBudgetPlan, now: Instant) -> bool {
        let Some(budgets) = plan
            .budgets
            .iter()
            .filter(|budget| budget.role != LocalDeviceRole::Raft)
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
        self.feedback_plan.send_replace(Some(Arc::new(plan)));
        self.set_state(IoCapacityControllerState::ProviderFresh);
        info!("automatic per-device I/O budgets refreshed";
            "device_count" => self.active_devices.len(),
            "lkg_ttl_seconds" => LAST_KNOWN_GOOD_TTL.as_secs());
        true
    }

    fn retain_after_unusable_refresh(&mut self, now: Instant) {
        if self.expire_if_needed(now) {
            return;
        }
        if self.last_complete_at.is_some() {
            self.set_state(IoCapacityControllerState::ProviderLastKnownGood);
        } else {
            self.set_state(self.fallback_state);
        }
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
        self.feedback_plan.send_replace(None);
        self.set_state(self.fallback_state);
        warn!("automatic per-device I/O budgets expired";
            "last_known_good_age_seconds" => age.as_secs(),
            "fallback" => self.fallback_state.as_str());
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
) -> Option<AutomaticIoBudgetPlan> {
    let instance_iops = snapshot
        .instance
        .sustained
        .iops
        .aggregate
        .filter(|capacity| *capacity > 0)?;
    let instance_bytes = snapshot
        .instance
        .sustained
        .bytes_per_sec
        .aggregate
        .filter(|capacity| *capacity > 0)?;
    let mut volume_devices = HashMap::new();
    let mut device_volumes = HashMap::new();
    for volume in snapshot
        .volumes
        .iter()
        .filter(|volume| volume.storage_kind == VolumeStorageKind::CloudBlock)
    {
        let volume_id = volume.volume_id.trim();
        if volume_id.is_empty()
            || volume_devices.insert(volume_id, volume.st_dev).is_some()
            || device_volumes.insert(volume.st_dev, volume_id).is_some()
        {
            return None;
        }
    }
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
    let budgets = derive_device_budgets(snapshot, devices);
    if budgets.len() != expected {
        return None;
    }
    AutomaticIoBudgetPlan::new(IoBudget::new(instance_iops, instance_bytes)?, budgets)
}

/// Derives complete per-device sustained budgets without creating an extra
/// instance-level limiter. DATA-capable budgets are scaled only when their sum
/// exceeds instance capacity. RAFT-only devices consume instance headroom from
/// their sampled use instead of reserving an idle static Low share.
fn derive_device_budgets(
    snapshot: &IoCapacitySnapshot,
    devices: &[LocalDevice],
) -> Vec<DeviceIoBudget> {
    let roles = devices
        .iter()
        .map(|device| (device.st_dev, device.role))
        .collect::<HashMap<_, _>>();
    let mut budgets = snapshot
        .volumes
        .iter()
        .filter(|volume| volume.storage_kind == VolumeStorageKind::CloudBlock)
        .filter_map(|volume| {
            let iops_per_sec = volume.sustained.iops.aggregate?;
            let bytes_per_sec = volume.sustained.bytes_per_sec.aggregate?;
            let role = *roles.get(&volume.st_dev)?;
            (iops_per_sec > 0 && bytes_per_sec > 0).then_some(DeviceIoBudget {
                st_dev: volume.st_dev,
                role,
                iops_per_sec,
                bytes_per_sec,
            })
        })
        .collect::<Vec<_>>();
    let data_budgets = || {
        budgets
            .iter()
            .filter(|budget| budget.role != LocalDeviceRole::Raft)
    };
    let total_iops = data_budgets().fold(0u64, |total, budget| {
        total.saturating_add(budget.iops_per_sec)
    });
    let total_bytes = data_budgets().fold(0u64, |total, budget| {
        total.saturating_add(budget.bytes_per_sec)
    });
    let instance_iops = snapshot.instance.sustained.iops.aggregate;
    let instance_bytes = snapshot.instance.sustained.bytes_per_sec.aggregate;
    for budget in budgets
        .iter_mut()
        .filter(|budget| budget.role != LocalDeviceRole::Raft)
    {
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
    fn parses_minimum_block_io_statistics() {
        let counters = parse_block_io_counters("1 2 3 4 5 6 7 8 0 10 11").unwrap();

        assert_eq!(
            counters,
            BlockIoCounters {
                read_ios: 1,
                read_sectors: 3,
                write_ios: 5,
                write_sectors: 7,
                in_flight: 0,
                discard_ios: 0,
                discard_sectors: 0,
                flush_ios: 0,
            }
        );
    }

    #[test]
    fn parses_extended_block_io_statistics() {
        let counters = parse_block_io_counters("10 1 100 2 20 3 200 4 0 5 6 3 0 10 1 4 2").unwrap();

        assert_eq!(
            counters,
            BlockIoCounters {
                read_ios: 10,
                read_sectors: 100,
                write_ios: 20,
                write_sectors: 200,
                in_flight: 0,
                discard_ios: 3,
                discard_sectors: 10,
                flush_ios: 4,
            }
        );
        parse_block_io_counters("1 2 3").unwrap_err();
        parse_block_io_counters("1 2 invalid 4 5 6 7 8 9 10 11").unwrap_err();
    }

    #[test]
    fn derives_rates_and_rejects_counter_resets() {
        let previous = BlockIoCounters {
            read_ios: 10,
            read_sectors: 100,
            write_ios: 20,
            write_sectors: 200,
            in_flight: 0,
            discard_ios: 3,
            discard_sectors: 10,
            flush_ios: 4,
        };
        let current = BlockIoCounters {
            read_ios: 15,
            read_sectors: 130,
            write_ios: 27,
            write_sectors: 250,
            in_flight: 0,
            discard_ios: 5,
            discard_sectors: 15,
            flush_ios: 5,
        };

        assert_eq!(
            derive_device_io_rate(previous, current, Duration::from_millis(500)),
            Some(DeviceIoRate {
                iops_per_sec: 30,
                bytes_per_sec: 87_040,
                backlogged: false,
                stalled: false,
            })
        );
        assert_eq!(
            derive_device_io_rate(
                previous,
                BlockIoCounters {
                    in_flight: 1,
                    ..previous
                },
                Duration::from_millis(200),
            ),
            Some(DeviceIoRate {
                iops_per_sec: 0,
                bytes_per_sec: 0,
                backlogged: true,
                stalled: true,
            })
        );
        assert_eq!(
            derive_device_io_rate(
                previous,
                BlockIoCounters {
                    read_ios: 9,
                    ..current
                },
                Duration::from_secs(1),
            ),
            None
        );
        assert_eq!(
            derive_device_io_rate(previous, current, Duration::ZERO),
            None
        );
    }

    #[test]
    fn sampling_failure_expires_once_and_recovers() {
        let now = Instant::now();
        let mut failures = SamplingFailures::default();
        assert_eq!(
            failures.record(7, now),
            SamplingFailureStatus {
                first_failure: true,
                expired: false,
                newly_expired: false,
            }
        );
        assert_eq!(
            failures.record(7, now + LAST_KNOWN_GOOD_TTL),
            SamplingFailureStatus {
                first_failure: false,
                expired: true,
                newly_expired: true,
            }
        );
        assert_eq!(
            failures.record(7, now + LAST_KNOWN_GOOD_TTL + Duration::from_secs(1)),
            SamplingFailureStatus {
                first_failure: false,
                expired: true,
                newly_expired: false,
            }
        );
        assert!(failures.recover(7));
        assert!(!failures.recover(7));
    }

    #[test]
    fn target_reconciliation_uses_only_stable_device_identity() {
        let mut known = HashMap::from([
            (1, DeviceIoTarget { st_dev: 1 }),
            (2, DeviceIoTarget { st_dev: 2 }),
        ]);
        let changed = reconcile_device_targets(
            &mut known,
            &[DeviceIoTarget { st_dev: 1 }, DeviceIoTarget { st_dev: 3 }],
        );
        assert_eq!(changed, HashSet::from([2, 3]));
        assert_eq!(
            known.keys().copied().collect::<HashSet<_>>(),
            HashSet::from([1, 3])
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
        let devices = [local_device(1), local_device(2)];

        assert_eq!(
            derive_device_budgets(&snapshot, &devices),
            vec![
                DeviceIoBudget {
                    st_dev: 1,
                    role: LocalDeviceRole::Data,
                    iops_per_sec: 100,
                    bytes_per_sec: 75,
                },
                DeviceIoBudget {
                    st_dev: 2,
                    role: LocalDeviceRole::Data,
                    iops_per_sec: 100,
                    bytes_per_sec: 75,
                },
            ]
        );
    }

    #[test]
    fn raft_only_capacity_is_borrowable_by_data() {
        let snapshot = capacity_snapshot(
            Some(201),
            Some(201),
            vec![
                volume(1, Some(101), Some(101)),
                volume(2, Some(101), Some(101)),
            ],
        );
        let devices = [
            local_device(1),
            local_device_with_role(2, LocalDeviceRole::Raft),
        ];

        let plan = derive_complete_device_budgets(&snapshot, &devices).unwrap();

        assert_eq!(
            plan.instance_target,
            IoRateValue {
                iops_per_sec: 181,
                bytes_per_sec: 181,
            }
        );
        assert_eq!(
            plan.budgets,
            vec![
                DeviceIoBudget {
                    st_dev: 1,
                    role: LocalDeviceRole::Data,
                    iops_per_sec: 101,
                    bytes_per_sec: 101,
                },
                DeviceIoBudget {
                    st_dev: 2,
                    role: LocalDeviceRole::Raft,
                    iops_per_sec: 101,
                    bytes_per_sec: 101,
                },
            ]
        );
        assert_eq!(
            plan.data_targets,
            vec![DeviceFeedbackTarget {
                st_dev: 1,
                rate: IoRateValue {
                    iops_per_sec: 91,
                    bytes_per_sec: 91,
                },
            }]
        );
        assert_eq!(plan.raft_only_devices, vec![2]);
    }

    #[test]
    fn raft_only_usage_charges_only_excess_instance_pressure() {
        let plan = test_plan(
            150,
            150,
            vec![
                DeviceIoBudget {
                    st_dev: 1,
                    role: LocalDeviceRole::Data,
                    iops_per_sec: 100,
                    bytes_per_sec: 100,
                },
                DeviceIoBudget {
                    st_dev: 2,
                    role: LocalDeviceRole::Raft,
                    iops_per_sec: 100,
                    bytes_per_sec: 100,
                },
            ],
        );
        let mut rates = HashMap::from([
            (
                1,
                DeviceIoRate {
                    iops_per_sec: 10,
                    bytes_per_sec: 20,
                    backlogged: false,
                    stalled: false,
                },
            ),
            (
                2,
                DeviceIoRate {
                    iops_per_sec: 60,
                    bytes_per_sec: 80,
                    backlogged: false,
                    stalled: false,
                },
            ),
        ]);

        assert!(plan.apply_raft_pressure(&mut rates));
        assert_eq!(
            rates[&1],
            DeviceIoRate {
                iops_per_sec: 25,
                bytes_per_sec: 55,
                backlogged: false,
                stalled: false,
            }
        );
    }

    #[test]
    fn raft_usage_within_unused_headroom_does_not_charge_data() {
        let plan = test_plan(
            200,
            200,
            vec![
                DeviceIoBudget {
                    st_dev: 1,
                    role: LocalDeviceRole::Data,
                    iops_per_sec: 100,
                    bytes_per_sec: 100,
                },
                DeviceIoBudget {
                    st_dev: 2,
                    role: LocalDeviceRole::Raft,
                    iops_per_sec: 100,
                    bytes_per_sec: 100,
                },
            ],
        );
        let data_rate = DeviceIoRate {
            iops_per_sec: 10,
            bytes_per_sec: 20,
            backlogged: false,
            stalled: false,
        };
        let mut rates = HashMap::from([
            (1, data_rate),
            (
                2,
                DeviceIoRate {
                    iops_per_sec: 50,
                    bytes_per_sec: 50,
                    backlogged: false,
                    stalled: false,
                },
            ),
        ]);

        assert!(plan.apply_raft_pressure(&mut rates));
        assert_eq!(rates[&1], data_rate);
    }

    #[test]
    fn stalled_raft_only_device_pauses_data_feedback() {
        let plan = test_plan(
            200,
            200,
            vec![
                DeviceIoBudget {
                    st_dev: 1,
                    role: LocalDeviceRole::Data,
                    iops_per_sec: 100,
                    bytes_per_sec: 100,
                },
                DeviceIoBudget {
                    st_dev: 2,
                    role: LocalDeviceRole::Raft,
                    iops_per_sec: 100,
                    bytes_per_sec: 100,
                },
            ],
        );
        let mut rates = HashMap::from([
            (
                1,
                DeviceIoRate {
                    iops_per_sec: 10,
                    bytes_per_sec: 20,
                    backlogged: false,
                    stalled: false,
                },
            ),
            (
                2,
                DeviceIoRate {
                    iops_per_sec: 0,
                    bytes_per_sec: 0,
                    backlogged: true,
                    stalled: true,
                },
            ),
        ]);

        assert!(plan.apply_raft_pressure(&mut rates));
        assert!(rates[&1].backlogged);
        assert!(rates[&1].stalled);
    }

    #[test]
    fn multiple_data_devices_share_one_raft_excess() {
        let excess = instance_excess(90, 90, 30);
        let first = proportional_charge(excess, 60, 90);
        let second = proportional_charge(excess, 30, 90);

        assert_eq!((first, second), (20, 10));
    }

    #[test]
    fn missing_raft_only_sample_rejects_instance_feedback() {
        let plan = test_plan(
            100,
            100,
            vec![
                DeviceIoBudget {
                    st_dev: 1,
                    role: LocalDeviceRole::Data,
                    iops_per_sec: 100,
                    bytes_per_sec: 100,
                },
                DeviceIoBudget {
                    st_dev: 2,
                    role: LocalDeviceRole::Raft,
                    iops_per_sec: 100,
                    bytes_per_sec: 100,
                },
            ],
        );
        let mut rates = HashMap::from([(
            1,
            DeviceIoRate {
                iops_per_sec: 0,
                bytes_per_sec: 0,
                backlogged: false,
                stalled: false,
            },
        )]);

        assert!(!plan.apply_raft_pressure(&mut rates));
    }

    #[test]
    fn missing_raft_feedback_uses_data_failure_clock_and_recovers() {
        let limiter = IoRateLimiter::new_for_test();
        assert!(limiter.set_device_io_budget(1, IoBudget::new(100, 100).unwrap()));
        let plan = test_plan(
            100,
            100,
            vec![
                DeviceIoBudget {
                    st_dev: 1,
                    role: LocalDeviceRole::Data,
                    iops_per_sec: 100,
                    bytes_per_sec: 100,
                },
                DeviceIoBudget {
                    st_dev: 2,
                    role: LocalDeviceRole::Raft,
                    iops_per_sec: 100,
                    bytes_per_sec: 100,
                },
            ],
        );
        let now = Instant::now();
        let data_rate = DeviceIoRate {
            iops_per_sec: 10,
            bytes_per_sec: 10,
            backlogged: false,
            stalled: false,
        };
        let mut failures = SamplingFailures::default();
        let mut rates = HashMap::from([(1, data_rate)]);

        submit_device_io_rates(&limiter, Some(&plan), &mut failures, &mut rates, now);
        assert!(failures.devices.contains_key(&1));

        let mut rates = HashMap::from([(1, data_rate)]);
        submit_device_io_rates(
            &limiter,
            Some(&plan),
            &mut failures,
            &mut rates,
            now + LAST_KNOWN_GOOD_TTL,
        );
        assert!(failures.devices[&1].expiry_reported);

        let mut rates = HashMap::from([
            (1, data_rate),
            (
                2,
                DeviceIoRate {
                    iops_per_sec: 10,
                    bytes_per_sec: 10,
                    backlogged: false,
                    stalled: false,
                },
            ),
        ]);
        submit_device_io_rates(
            &limiter,
            Some(&plan),
            &mut failures,
            &mut rates,
            now + LAST_KNOWN_GOOD_TTL + Duration::from_secs(1),
        );
        assert!(!failures.devices.contains_key(&1));
    }

    #[test]
    fn missing_instance_dimension_is_not_refreshed() {
        let snapshot = capacity_snapshot(
            None,
            Some(250),
            vec![
                volume(1, Some(100), Some(100)),
                volume(2, Some(100), Some(100)),
            ],
        );

        assert!(
            derive_complete_device_budgets(&snapshot, &[local_device(1), local_device(2)])
                .is_none()
        );
    }

    #[test]
    fn duplicate_volume_id_on_different_devices_is_not_refreshed() {
        let first = volume(1, Some(100), Some(100));
        let mut second = volume(2, Some(100), Some(100));
        second.volume_id = first.volume_id.clone();
        let snapshot = capacity_snapshot(Some(250), Some(250), vec![first, second]);

        assert!(
            derive_complete_device_budgets(&snapshot, &[local_device(1), local_device(2)])
                .is_none()
        );
    }

    #[test]
    fn different_volume_ids_on_one_device_are_not_refreshed() {
        let first = volume(1, Some(100), Some(100));
        let mut second = volume(1, Some(100), Some(100));
        second.volume_id = "vol-other".to_owned();
        let snapshot = capacity_snapshot(Some(250), Some(250), vec![first, second]);

        assert!(derive_complete_device_budgets(&snapshot, &[local_device(1)]).is_none());
    }

    #[test]
    fn duplicate_volume_record_is_not_refreshed() {
        let snapshot = capacity_snapshot(
            Some(250),
            Some(250),
            vec![
                volume(1, Some(100), Some(100)),
                volume(1, Some(100), Some(100)),
            ],
        );
        assert!(derive_complete_device_budgets(&snapshot, &[local_device(1)]).is_none());
    }

    #[test]
    fn empty_cloud_volume_id_is_not_refreshed() {
        let mut empty = volume(1, Some(100), Some(100));
        empty.volume_id.clear();
        let snapshot = capacity_snapshot(Some(250), Some(250), vec![empty]);
        assert!(derive_complete_device_budgets(&snapshot, &[local_device(1)]).is_none());
    }

    #[test]
    fn incomplete_device_budget_is_not_refreshed() {
        let snapshot = capacity_snapshot(
            Some(250),
            Some(250),
            vec![volume(1, Some(100), None), volume(2, Some(100), Some(100))],
        );

        assert_eq!(
            derive_device_budgets(&snapshot, &[local_device(1), local_device(2)]),
            vec![DeviceIoBudget {
                st_dev: 2,
                role: LocalDeviceRole::Data,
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
        let (feedback_tx, feedback_rx) = tokio::sync::watch::channel(None);
        let mut controller =
            DeviceBudgetController::new(limiter, feedback_tx, IoCapacityControllerState::Manual);
        let now = Instant::now();
        controller.retain_after_unusable_refresh(now);
        assert_eq!(controller.state, IoCapacityControllerState::Manual);

        let plan = test_plan(
            3_000,
            125 * 1024 * 1024,
            vec![DeviceIoBudget {
                st_dev: 7,
                role: LocalDeviceRole::Data,
                iops_per_sec: 3_000,
                bytes_per_sec: 125 * 1024 * 1024,
            }],
        );

        assert!(controller.apply_complete(plan.clone(), now));
        assert_eq!(controller.state, IoCapacityControllerState::ProviderFresh);
        assert_eq!(controller.active_devices, HashSet::from([7]));
        assert!(feedback_rx.borrow().is_some());
        controller.retain_after_unusable_refresh(now + Duration::from_secs(1));
        assert_eq!(
            controller.state,
            IoCapacityControllerState::ProviderLastKnownGood
        );
        assert!(!controller.expire_if_needed(now + LAST_KNOWN_GOOD_TTL - Duration::from_secs(1)));
        assert_eq!(
            controller.cap_wait_until_expiry(now, Duration::from_secs(60)),
            Duration::from_secs(60)
        );

        assert!(controller.expire_if_needed(now + LAST_KNOWN_GOOD_TTL));
        assert!(controller.active_devices.is_empty());
        assert!(controller.last_complete_at.is_none());
        assert!(feedback_rx.borrow().is_none());
        assert_eq!(controller.state, IoCapacityControllerState::Manual);

        assert!(controller.apply_complete(plan, now + LAST_KNOWN_GOOD_TTL));
        assert_eq!(controller.active_devices, HashSet::from([7]));
        assert_eq!(controller.state, IoCapacityControllerState::ProviderFresh);
    }

    #[test]
    fn capacity_controller_state_has_fixed_metric_values() {
        assert_eq!(
            IoCapacityControllerState::ALL.map(IoCapacityControllerState::as_str),
            ["provider_fresh", "provider_lkg", "manual", "unrestricted"]
        );
        assert_eq!(
            fallback_controller_state(true),
            IoCapacityControllerState::Manual
        );
        assert_eq!(
            fallback_controller_state(false),
            IoCapacityControllerState::Unrestricted
        );
    }

    #[test]
    fn retry_wait_is_capped_at_lkg_expiry() {
        let limiter = Arc::new(IoRateLimiter::new_for_test());
        let (feedback_tx, _feedback_rx) = tokio::sync::watch::channel(None);
        let mut controller = DeviceBudgetController::new(
            limiter,
            feedback_tx,
            IoCapacityControllerState::Unrestricted,
        );
        let now = Instant::now();
        assert!(controller.apply_complete(
            test_plan(
                3_000,
                125 * 1024 * 1024,
                vec![DeviceIoBudget {
                    st_dev: 7,
                    role: LocalDeviceRole::Data,
                    iops_per_sec: 3_000,
                    bytes_per_sec: 125 * 1024 * 1024,
                }],
            ),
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

    fn test_plan(
        instance_iops: u64,
        instance_bytes: u64,
        budgets: Vec<DeviceIoBudget>,
    ) -> AutomaticIoBudgetPlan {
        AutomaticIoBudgetPlan::new(
            IoBudget::new(instance_iops, instance_bytes).unwrap(),
            budgets,
        )
        .unwrap()
    }

    fn local_device(st_dev: u64) -> LocalDevice {
        local_device_with_role(st_dev, LocalDeviceRole::Data)
    }

    fn local_device_with_role(st_dev: u64, role: LocalDeviceRole) -> LocalDevice {
        LocalDevice {
            path: PathBuf::from(format!("/device-{st_dev}")),
            role,
            st_dev,
            serial: None,
            kernel_device: None,
        }
    }
}
