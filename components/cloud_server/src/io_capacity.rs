// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

#[cfg(any(target_os = "linux", test))]
use std::io;
#[cfg(any(target_os = "linux", test))]
use std::time::Instant;
use std::{
    collections::{HashMap, HashSet, hash_map::Entry},
    future::Future,
    path::PathBuf,
    pin::Pin,
    sync::Arc,
    time::{Duration, UNIX_EPOCH},
};
#[cfg(target_os = "linux")]
use std::{os::unix::fs::MetadataExt, path::Path};

use cloud::{
    CapacityModification, CapacityModificationState, IoCapacity, IoCapacityProvider,
    IoCapacitySnapshot, LocalDevice, LocalDeviceRole, VolumeCapacity, VolumeStorageKind,
    discover_local_device,
    metrics::{
        IO_CAPACITY_BYTES_PER_SECOND, IO_CAPACITY_CONTROLLER_STATE, IO_CAPACITY_DEVICE_INFO,
        IO_CAPACITY_IOPS, IO_CAPACITY_LAST_OBSERVED_TIMESTAMP_SECONDS, IO_CAPACITY_OBSERVE_ENABLED,
        IO_CAPACITY_PROBE_TOTAL,
    },
};
#[cfg(any(target_os = "linux", test))]
use file_system::DEVICE_IO_OBSERVATION_TTL;
use file_system::{IoBudget, IoRateLimiter};
use futures::{StreamExt, stream::FuturesUnordered};
use rand::Rng;

mod io_exceeded;

const PROBE_TIMEOUT: Duration = Duration::from_secs(30);
const PROVIDER_CANDIDATE_TIMEOUT: Duration = Duration::from_secs(10);
const NORMAL_PROBE_INTERVAL: Duration = Duration::from_secs(5 * 60);
const MODIFYING_INTERVAL: Duration = Duration::from_secs(30);
const MAX_CONSECUTIVE_UNUSABLE_REFRESHES: u8 = 6;
#[cfg(any(target_os = "linux", test))]
const MAX_CONSECUTIVE_DEVICE_SAMPLE_FAILURES: u8 = 5;

#[cfg(target_os = "linux")]
// While provider-derived budgets are active, a 200 ms feedback loop, together
// with the limiter's 90% target, leaves headroom for I/O completed before the
// latest sample takes effect.
const DEVICE_IO_SAMPLE_INTERVAL: Duration = Duration::from_millis(200);
#[cfg(target_os = "linux")]
const SYSFS_BLOCK_ROOT: &str = "/sys/dev/block";
#[cfg(any(target_os = "linux", test))]
const SECTOR_BYTES: u64 = 512;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum IoCapacityControllerState {
    ProviderFresh,
    ProviderTransition,
    ProviderLastKnownGood,
    Manual,
    Unrestricted,
}

impl IoCapacityControllerState {
    const ALL: [Self; 5] = [
        Self::ProviderFresh,
        Self::ProviderTransition,
        Self::ProviderLastKnownGood,
        Self::Manual,
        Self::Unrestricted,
    ];

    fn as_str(self) -> &'static str {
        match self {
            Self::ProviderFresh => "provider_fresh",
            Self::ProviderTransition => "provider_transition",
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
    flush_ios: u64,
}

#[cfg(any(target_os = "linux", test))]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct DeviceIoRate {
    iops_per_sec: u64,
    bytes_per_sec: u64,
    backlogged: bool,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct DeviceIoSamplerState {
    active: bool,
    generation: u64,
}

#[cfg(any(target_os = "linux", test))]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct SamplingFailureStatus {
    first_failure: bool,
    newly_fallback: bool,
}

#[cfg(any(target_os = "linux", test))]
#[derive(Debug, Default)]
struct SamplingFailures {
    devices: HashMap<u64, u8>,
}

#[cfg(any(target_os = "linux", test))]
impl SamplingFailures {
    fn record(&mut self, st_dev: u64) -> SamplingFailureStatus {
        let failures = self.devices.entry(st_dev).or_default();
        let first_failure = *failures == 0;
        let previous = *failures;
        *failures = failures
            .saturating_add(1)
            .min(MAX_CONSECUTIVE_DEVICE_SAMPLE_FAILURES);
        SamplingFailureStatus {
            first_failure,
            newly_fallback: previous < MAX_CONSECUTIVE_DEVICE_SAMPLE_FAILURES
                && *failures == MAX_CONSECUTIVE_DEVICE_SAMPLE_FAILURES,
        }
    }

    fn recover(&mut self, st_dev: u64) -> Option<u8> {
        self.devices.remove(&st_dev)
    }

    fn retain_budgeted(&mut self, budgeted_devices: &HashSet<u64>) {
        self.devices
            .retain(|st_dev, _| budgeted_devices.contains(st_dev));
    }
}

#[cfg(any(target_os = "linux", test))]
fn reconcile_device_targets(known: &mut HashSet<u64>, current: &HashSet<u64>) -> HashSet<u64> {
    let changed = known.symmetric_difference(current).copied().collect();
    known.clone_from(current);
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
    let (sampler_state_tx, sampler_state_rx) =
        tokio::sync::watch::channel(DeviceIoSamplerState::default());
    let (io_exceeded_state_tx, io_exceeded_state_rx) =
        tokio::sync::watch::channel(io_exceeded::SamplerState::default());
    spawn_device_io_sampler(
        runtime,
        data_paths.clone(),
        Arc::clone(&io_rate_limiter),
        sampler_state_rx,
    );
    io_exceeded::spawn(runtime, Arc::clone(&io_rate_limiter), io_exceeded_state_rx);
    runtime.spawn(async move {
        let mut budget_controller = DeviceBudgetController::new(
            io_rate_limiter,
            fallback_state,
            sampler_state_tx,
            io_exceeded_state_tx,
        );
        let mut provider: Option<(&'static str, Arc<dyn IoCapacityProvider>)> = None;
        loop {
            if provider.is_none() {
                match initialize_provider().await {
                    Ok(created) => provider = Some(created),
                    Err(error) => {
                        warn!("failed to initialize I/O capacity provider";
                            "provider" => "auto", "error" => ?error);
                        IO_CAPACITY_PROBE_TOTAL
                            .with_label_values(&["auto", "error", "initialize_exhausted"])
                            .inc();
                        wait_after_failure(&mut budget_controller).await;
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
                    wait_after_failure(&mut budget_controller).await;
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
                    let refreshed = match classify_device_budget_refresh(&snapshot, &devices) {
                        DeviceBudgetRefresh::Apply {
                            budgets,
                            preserve_devices,
                            state,
                        } => {
                            let io_exceeded_targets = io_exceeded_targets(&snapshot, &budgets);
                            let applied =
                                budget_controller.apply_complete(budgets, &preserve_devices, state);
                            if applied {
                                budget_controller.replace_io_exceeded_targets(io_exceeded_targets);
                            }
                            if !applied {
                                warn!("failed to install complete automatic I/O budgets";
                                    "provider" => snapshot.provider.as_str());
                            }
                            applied
                        }
                        DeviceBudgetRefresh::Unusable => {
                            warn!("I/O capacity snapshot cannot refresh automatic budgets";
                                "provider" => snapshot.provider.as_str(),
                                "modification_in_progress" => modifying);
                            false
                        }
                    };
                    IO_CAPACITY_PROBE_TOTAL
                        .with_label_values(&[snapshot.provider.as_str(), "success", "round"])
                        .inc();
                    if !refreshed {
                        wait_after_failure(&mut budget_controller).await;
                    } else if modifying {
                        wait_for_next_round(MODIFYING_INTERVAL, Duration::from_secs(5)).await;
                    } else {
                        wait_for_next_round(NORMAL_PROBE_INTERVAL, Duration::from_secs(60)).await;
                    }
                }
                Ok(Err(error)) => {
                    warn!("I/O capacity discovery failed";
                        "provider" => provider_name, "error" => ?error);
                    IO_CAPACITY_PROBE_TOTAL
                        .with_label_values(&[provider_name, "error", "round"])
                        .inc();
                    wait_after_failure(&mut budget_controller).await;
                }
                Err(_) => {
                    IO_CAPACITY_PROBE_TOTAL
                        .with_label_values(&[provider_name, "timeout", "round"])
                        .inc();
                    wait_after_failure(&mut budget_controller).await;
                }
            }
        }
    });
}

#[cfg(target_os = "linux")]
type DeviceIoSample = (u64, io::Result<BlockIoCounters>);
#[cfg(target_os = "linux")]
type DeviceIoSampleRound = cloud::Result<(HashSet<u64>, Vec<DeviceIoSample>, Instant)>;

#[cfg(target_os = "linux")]
fn discover_device_io_targets(data_paths: &[PathBuf]) -> cloud::Result<HashSet<u64>> {
    let mut targets = HashSet::new();
    for path in data_paths {
        let st_dev = std::fs::metadata(path)?.dev();
        targets.insert(st_dev);
    }
    Ok(targets)
}

#[cfg(target_os = "linux")]
fn spawn_device_io_sample_round(
    data_paths: Arc<Vec<PathBuf>>,
) -> tokio::task::JoinHandle<DeviceIoSampleRound> {
    tokio::task::spawn_blocking(move || {
        // Timestamp the start of the round so slow path resolution or a slow
        // sysfs read makes every result conservatively old.
        let observed_at = Instant::now();
        let current_targets = discover_device_io_targets(data_paths.as_slice())?;
        let samples = current_targets
            .iter()
            .copied()
            .map(|st_dev| {
                let sample = read_block_io_counters(st_dev, Path::new(SYSFS_BLOCK_ROOT));
                (st_dev, sample)
            })
            .collect::<Vec<_>>();
        Ok((current_targets, samples, observed_at))
    })
}

#[cfg(any(target_os = "linux", test))]
fn invalidate_known_device_samples(
    io_rate_limiter: &IoRateLimiter,
    targets: &HashSet<u64>,
    failures: &mut SamplingFailures,
    previous: &mut HashMap<u64, (BlockIoCounters, Instant)>,
) {
    let budgeted_devices = io_rate_limiter
        .devices_with_io_budget()
        .into_iter()
        .collect::<HashSet<_>>();
    failures.retain_budgeted(&budgeted_devices);
    let affected_devices = targets
        .iter()
        .copied()
        .chain(budgeted_devices.iter().copied())
        .collect::<HashSet<_>>();
    for st_dev in affected_devices {
        invalidate_device_sample(
            io_rate_limiter,
            &budgeted_devices,
            failures,
            previous,
            st_dev,
        );
    }
}

#[cfg(any(target_os = "linux", test))]
fn discard_expired_device_io_sample_round(
    io_rate_limiter: &IoRateLimiter,
    targets: &HashSet<u64>,
    failures: &mut SamplingFailures,
    previous: &mut HashMap<u64, (BlockIoCounters, Instant)>,
    observed_at: Instant,
    now: Instant,
) -> bool {
    if now.saturating_duration_since(observed_at) < DEVICE_IO_OBSERVATION_TTL {
        return false;
    }
    invalidate_known_device_samples(io_rate_limiter, targets, failures, previous);
    true
}

#[cfg(target_os = "linux")]
fn spawn_device_io_sampler(
    runtime: &tokio::runtime::Runtime,
    data_paths: Vec<PathBuf>,
    io_rate_limiter: Arc<IoRateLimiter>,
    mut sampler_state_rx: tokio::sync::watch::Receiver<DeviceIoSamplerState>,
) {
    runtime.spawn(async move {
        let data_paths = Arc::new(data_paths);
        let mut targets = HashSet::<u64>::new();
        let mut previous = HashMap::<u64, (BlockIoCounters, Instant)>::new();
        let mut rates = HashMap::<u64, DeviceIoRate>::new();
        let mut failures = SamplingFailures::default();
        let mut pending_round: Option<(u64, tokio::task::JoinHandle<DeviceIoSampleRound>)> = None;
        let mut interval = tokio::time::interval(DEVICE_IO_SAMPLE_INTERVAL);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut sampler_unavailable = false;
        let mut sampler_generation = None;
        loop {
            let sampler_state = *sampler_state_rx.borrow_and_update();
            if sampler_generation != Some(sampler_state.generation) {
                targets.clear();
                previous.clear();
                rates.clear();
                failures = SamplingFailures::default();
                sampler_unavailable = false;
                sampler_generation = Some(sampler_state.generation);
                interval.reset_immediately();
            }
            if !sampler_state.active {
                if sampler_state_rx.changed().await.is_err() {
                    return;
                }
                continue;
            }
            tokio::select! {
                biased;
                changed = sampler_state_rx.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    continue;
                }
                _ = interval.tick() => {}
            }
            if *sampler_state_rx.borrow() != sampler_state {
                continue;
            }
            let completed_round = match pending_round.as_ref() {
                Some((_, round)) if !round.is_finished() => {
                    if !sampler_unavailable {
                        warn!("I/O load sampling did not finish before the next interval");
                    }
                    sampler_unavailable = true;
                    invalidate_known_device_samples(
                        &io_rate_limiter,
                        &targets,
                        &mut failures,
                        &mut previous,
                    );
                    continue;
                }
                Some(_) => pending_round.take(),
                None => None,
            };
            pending_round = Some((
                sampler_state.generation,
                spawn_device_io_sample_round(Arc::clone(&data_paths)),
            ));
            let Some((round_generation, round)) = completed_round else {
                continue;
            };
            if round_generation != sampler_state.generation {
                // A running spawn_blocking task cannot be cancelled. Keep at
                // most that one task in flight, then ignore its old result.
                let _ = round.await;
                continue;
            }

            let (current_targets, samples, observed_at) = match round.await {
                Ok(Ok(round)) => round,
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
                    );
                    continue;
                }
            };
            let received_at = Instant::now();
            if discard_expired_device_io_sample_round(
                &io_rate_limiter,
                &targets,
                &mut failures,
                &mut previous,
                observed_at,
                received_at,
            ) {
                if !sampler_unavailable {
                    warn!("discarding expired block-device I/O sample round";
                        "sample_age" => ?received_at.saturating_duration_since(observed_at));
                }
                sampler_unavailable = true;
                rates.clear();
                continue;
            }
            if sampler_unavailable {
                info!("I/O load sampling recovered");
            }
            sampler_unavailable = false;

            let budgeted_devices = io_rate_limiter
                .devices_with_io_budget()
                .into_iter()
                .collect::<HashSet<_>>();
            failures.retain_budgeted(&budgeted_devices);
            for st_dev in reconcile_device_targets(&mut targets, &current_targets) {
                previous.remove(&st_dev);
            }
            for st_dev in budgeted_devices.difference(&current_targets).copied() {
                let status = invalidate_device_sample(
                    &io_rate_limiter,
                    &budgeted_devices,
                    &mut failures,
                    &mut previous,
                    st_dev,
                );
                if status.is_some_and(|status| status.first_failure) {
                    warn!("I/O load sampler target disappeared"; "st_dev" => st_dev);
                }
            }

            rates.clear();
            for (st_dev, sample) in samples {
                let counters = match sample {
                    Ok(counters) => counters,
                    Err(error) => {
                        let status = invalidate_device_sample(
                            &io_rate_limiter,
                            &budgeted_devices,
                            &mut failures,
                            &mut previous,
                            st_dev,
                        );
                        if status.is_some_and(|status| status.first_failure) {
                            warn!("failed to sample local block-device I/O";
                                "st_dev" => st_dev,
                                "error" => ?error);
                        }
                        continue;
                    }
                };

                let previous_sample = previous.insert(st_dev, (counters, observed_at));
                let Some((previous_counters, previous_at)) = previous_sample else {
                    // The initial counter is an expected warm-up baseline. A
                    // baseline rebuilt during recovery still has no valid rate,
                    // so it keeps the existing failure streak moving forward.
                    if budgeted_devices.contains(&st_dev) && failures.devices.contains_key(&st_dev)
                    {
                        record_device_feedback_failure(&io_rate_limiter, &mut failures, st_dev);
                    }
                    continue;
                };
                let elapsed = observed_at
                    .checked_duration_since(previous_at)
                    .unwrap_or_default();
                let Some(rate) = derive_device_io_rate(previous_counters, counters, elapsed) else {
                    let status = invalidate_device_sample(
                        &io_rate_limiter,
                        &budgeted_devices,
                        &mut failures,
                        &mut previous,
                        st_dev,
                    );
                    if status.is_some_and(|status| status.first_failure) {
                        warn!("discarding reset or invalid block-device I/O sample";
                            "st_dev" => st_dev);
                    }
                    continue;
                };
                rates.insert(st_dev, rate);
            }

            submit_device_io_rates(
                &io_rate_limiter,
                &mut failures,
                &mut previous,
                &mut rates,
                observed_at,
            );
        }
    });
}

#[cfg(any(target_os = "linux", test))]
fn invalidate_device_sample(
    io_rate_limiter: &IoRateLimiter,
    budgeted_devices: &HashSet<u64>,
    failures: &mut SamplingFailures,
    previous: &mut HashMap<u64, (BlockIoCounters, Instant)>,
    st_dev: u64,
) -> Option<SamplingFailureStatus> {
    previous.remove(&st_dev);
    if !budgeted_devices.contains(&st_dev) {
        let _ = failures.recover(st_dev);
        return None;
    }
    Some(record_device_feedback_failure(
        io_rate_limiter,
        failures,
        st_dev,
    ))
}

#[cfg(any(target_os = "linux", test))]
fn record_device_feedback_failure(
    io_rate_limiter: &IoRateLimiter,
    failures: &mut SamplingFailures,
    st_dev: u64,
) -> SamplingFailureStatus {
    let status = failures.record(st_dev);
    if status.newly_fallback && io_rate_limiter.fall_back_device_io_to_static_low(st_dev) {
        warn!("block-device I/O feedback repeatedly failed; using static Low floor";
            "st_dev" => st_dev,
            "consecutive_failures" => MAX_CONSECUTIVE_DEVICE_SAMPLE_FAILURES);
    }
    status
}

#[cfg(any(target_os = "linux", test))]
fn submit_device_io_rates(
    io_rate_limiter: &IoRateLimiter,
    failures: &mut SamplingFailures,
    previous: &mut HashMap<u64, (BlockIoCounters, Instant)>,
    rates: &mut HashMap<u64, DeviceIoRate>,
    observed_at: Instant,
) {
    let budgeted_devices = io_rate_limiter
        .devices_with_io_budget()
        .into_iter()
        .collect::<HashSet<_>>();
    for (st_dev, rate) in rates.drain() {
        if io_rate_limiter.observe_device_io_at(
            st_dev,
            rate.iops_per_sec,
            rate.bytes_per_sec,
            rate.backlogged,
            observed_at,
        ) {
            if let Some(failure_count) = failures.recover(st_dev) {
                info!("I/O load sampling recovered";
                    "st_dev" => st_dev,
                    "consecutive_failures" => failure_count);
            }
        } else {
            let status = invalidate_device_sample(
                io_rate_limiter,
                &budgeted_devices,
                failures,
                previous,
                st_dev,
            );
            if status.is_some_and(|status| status.first_failure) {
                warn!("discarding expired block-device I/O rate";
                    "st_dev" => st_dev,
                    "sample_age" => ?Instant::now().saturating_duration_since(observed_at));
            }
        }
    }
    let current_budgeted_devices = io_rate_limiter
        .devices_with_io_budget()
        .into_iter()
        .collect::<HashSet<_>>();
    failures.retain_budgeted(&current_budgeted_devices);
}

#[cfg(not(target_os = "linux"))]
fn spawn_device_io_sampler(
    _runtime: &tokio::runtime::Runtime,
    _data_paths: Vec<PathBuf>,
    _io_rate_limiter: Arc<IoRateLimiter>,
    _sampler_state_rx: tokio::sync::watch::Receiver<DeviceIoSamplerState>,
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
    // Discard sectors describe a released address range, not transferred data.
    let sectors = current
        .read_sectors
        .checked_sub(previous.read_sectors)?
        .checked_add(current.write_sectors.checked_sub(previous.write_sectors)?)?;
    let bytes = sectors.checked_mul(SECTOR_BYTES)?;
    let backlogged = current.in_flight > 0;
    Some(DeviceIoRate {
        iops_per_sec: rate_per_second(iops, elapsed)?,
        bytes_per_sec: rate_per_second(bytes, elapsed)?,
        backlogged,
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

async fn wait_for_next_round(base: Duration, maximum_jitter: Duration) {
    let jitter_millis = maximum_jitter.as_millis() as u64;
    let jitter = if jitter_millis == 0 {
        Duration::ZERO
    } else {
        Duration::from_millis(rand::thread_rng().gen_range(0..=jitter_millis))
    };
    tokio::time::sleep(base + jitter).await;
}

async fn wait_after_failure(controller: &mut DeviceBudgetController) {
    controller.retain_after_unusable_refresh();
    wait_for_next_round(NORMAL_PROBE_INTERVAL, Duration::ZERO).await;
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

#[derive(Clone, Debug, Eq, PartialEq)]
enum DeviceBudgetRefresh {
    Apply {
        budgets: Vec<DeviceIoBudget>,
        /// DATA devices whose already installed budgets must be retained.
        preserve_devices: HashSet<u64>,
        state: IoCapacityControllerState,
    },
    Unusable,
}

struct DeviceBudgetController {
    io_rate_limiter: Arc<IoRateLimiter>,
    active_devices: HashSet<u64>,
    consecutive_unusable_refreshes: u8,
    state: IoCapacityControllerState,
    fallback_state: IoCapacityControllerState,
    sampler_state_tx: tokio::sync::watch::Sender<DeviceIoSamplerState>,
    io_exceeded_state_tx: tokio::sync::watch::Sender<io_exceeded::SamplerState>,
}

impl DeviceBudgetController {
    fn new(
        io_rate_limiter: Arc<IoRateLimiter>,
        fallback_state: IoCapacityControllerState,
        sampler_state_tx: tokio::sync::watch::Sender<DeviceIoSamplerState>,
        io_exceeded_state_tx: tokio::sync::watch::Sender<io_exceeded::SamplerState>,
    ) -> Self {
        Self {
            io_rate_limiter,
            active_devices: HashSet::new(),
            consecutive_unusable_refreshes: 0,
            state: fallback_state,
            fallback_state,
            sampler_state_tx,
            io_exceeded_state_tx,
        }
    }

    fn refresh_sampler_state(&self) {
        let active = !self.active_devices.is_empty();
        let current = *self.sampler_state_tx.borrow();
        if current.active == active {
            return;
        }
        self.sampler_state_tx.send_replace(DeviceIoSamplerState {
            active,
            generation: current.generation.wrapping_add(1),
        });
    }

    fn set_state(&mut self, state: IoCapacityControllerState) {
        if self.state != state {
            self.state = state;
            record_controller_state(state);
        }
    }

    fn replace_io_exceeded_targets(&self, mut targets: io_exceeded::Targets) {
        let target_devices = targets.volumes.values().copied().collect::<HashSet<_>>();
        if !targets.volumes.is_empty() && target_devices != self.active_devices {
            warn!("cloud disk exceeded-signal mapping does not match active DATA budgets";
                "target_devices" => ?target_devices,
                "active_devices" => ?self.active_devices);
            targets = io_exceeded::Targets::default();
        }
        let current = self.io_exceeded_state_tx.borrow().clone();
        if current.as_ref() == &targets {
            return;
        }
        self.io_exceeded_state_tx.send_replace(Arc::new(targets));
    }

    fn apply_complete(
        &mut self,
        device_budgets: Vec<DeviceIoBudget>,
        preserve_devices: &HashSet<u64>,
        state: IoCapacityControllerState,
    ) -> bool {
        debug_assert!(matches!(
            state,
            IoCapacityControllerState::ProviderFresh
                | IoCapacityControllerState::ProviderTransition
        ));
        debug_assert!(
            preserve_devices.is_empty() || state == IoCapacityControllerState::ProviderTransition
        );
        let next_devices = device_budgets
            .iter()
            .map(|budget| budget.st_dev)
            .collect::<HashSet<_>>();
        if !preserve_devices.is_empty()
            && (self.active_devices != next_devices || !preserve_devices.is_subset(&next_devices))
        {
            return false;
        }
        let Some(budgets) = device_budgets
            .iter()
            .filter(|budget| !preserve_devices.contains(&budget.st_dev))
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
        for (st_dev, budget) in budgets {
            self.io_rate_limiter.set_device_io_budget(st_dev, budget);
        }
        for st_dev in self.active_devices.difference(&next_devices) {
            self.io_rate_limiter.clear_device_io_budget(*st_dev);
        }
        self.active_devices = next_devices;
        self.refresh_sampler_state();
        self.consecutive_unusable_refreshes = 0;
        self.set_state(state);
        info!("automatic per-device I/O budgets refreshed";
            "device_count" => self.active_devices.len(),
            "state" => state.as_str(),
            "max_consecutive_unusable_refreshes" => MAX_CONSECUTIVE_UNUSABLE_REFRESHES);
        true
    }

    fn retain_after_unusable_refresh(&mut self) {
        if self.active_devices.is_empty() {
            self.consecutive_unusable_refreshes = 0;
            self.set_state(self.fallback_state);
            return;
        }

        self.consecutive_unusable_refreshes = self.consecutive_unusable_refreshes.saturating_add(1);
        if self.consecutive_unusable_refreshes < MAX_CONSECUTIVE_UNUSABLE_REFRESHES {
            self.set_state(IoCapacityControllerState::ProviderLastKnownGood);
            return;
        }

        for st_dev in self.active_devices.drain() {
            self.io_rate_limiter.clear_device_io_budget(st_dev);
        }
        self.replace_io_exceeded_targets(io_exceeded::Targets::default());
        self.refresh_sampler_state();
        let failure_count = self.consecutive_unusable_refreshes;
        self.consecutive_unusable_refreshes = 0;
        self.set_state(self.fallback_state);
        warn!("automatic per-device I/O budgets expired after repeated unusable refreshes";
            "consecutive_unusable_refreshes" => failure_count,
            "fallback" => self.fallback_state.as_str());
    }
}

fn io_exceeded_targets(
    snapshot: &IoCapacitySnapshot,
    budgets: &[DeviceIoBudget],
) -> io_exceeded::Targets {
    let provider = match snapshot.provider.as_str() {
        "aws" => "aws",
        "aliyun" => "aliyun",
        _ => return io_exceeded::Targets::default(),
    };
    let budgeted_devices = budgets
        .iter()
        .map(|budget| budget.st_dev)
        .collect::<HashSet<_>>();
    let volumes = snapshot
        .volumes
        .iter()
        .filter(|volume| {
            volume.storage_kind == VolumeStorageKind::CloudBlock
                && budgeted_devices.contains(&volume.st_dev)
        })
        .map(|volume| (volume.volume_id.clone(), volume.st_dev))
        .collect();
    io_exceeded::Targets { provider, volumes }
}

fn classify_device_budget_refresh(
    snapshot: &IoCapacitySnapshot,
    devices: &[LocalDevice],
) -> DeviceBudgetRefresh {
    if snapshot
        .issues
        .iter()
        .any(|issue| issue.stage == "modification")
    {
        return DeviceBudgetRefresh::Unusable;
    }
    let Some(budgets) = derive_complete_device_budgets(snapshot, devices) else {
        return DeviceBudgetRefresh::Unusable;
    };
    let state_only_devices = snapshot
        .volumes
        .iter()
        .filter(|volume| {
            matches!(
                volume.modification.as_ref(),
                Some(CapacityModification::StateOnly { state }) if state.in_progress()
            )
        })
        .map(|volume| volume.st_dev)
        .collect::<HashSet<_>>();
    let preserve_devices = budgets
        .iter()
        .filter(|budget| state_only_devices.contains(&budget.st_dev))
        .map(|budget| budget.st_dev)
        .collect();
    let state = if snapshot.modification_in_progress() {
        IoCapacityControllerState::ProviderTransition
    } else {
        IoCapacityControllerState::ProviderFresh
    };
    DeviceBudgetRefresh::Apply {
        budgets,
        preserve_devices,
        state,
    }
}

fn derive_complete_device_budgets(
    snapshot: &IoCapacitySnapshot,
    devices: &[LocalDevice],
) -> Option<Vec<DeviceIoBudget>> {
    let mut known_devices = HashSet::new();
    let mut data_devices = HashSet::new();
    for device in devices {
        known_devices.insert(device.st_dev);
        if device.role != LocalDeviceRole::Raft {
            data_devices.insert(device.st_dev);
        }
    }
    let mut volume_devices = HashMap::new();
    let mut device_volumes = HashMap::new();
    let mut observed_data_devices = HashSet::new();
    let mut budgets = Vec::new();
    for volume in &snapshot.volumes {
        if data_devices.contains(&volume.st_dev) {
            observed_data_devices.insert(volume.st_dev);
        }
        if volume.storage_kind != VolumeStorageKind::CloudBlock {
            continue;
        }
        let volume_id = volume.volume_id.trim();
        if volume_id.is_empty()
            || volume_devices.insert(volume_id, volume.st_dev).is_some()
            || device_volumes.insert(volume.st_dev, volume_id).is_some()
        {
            return None;
        }
        if !data_devices.contains(&volume.st_dev) {
            if !known_devices.contains(&volume.st_dev) {
                return None;
            }
            continue;
        }
        let (iops_per_sec, bytes_per_sec) = budget_capacity(volume);
        let (Some(iops_per_sec), Some(bytes_per_sec)) = (iops_per_sec, bytes_per_sec) else {
            return None;
        };
        if iops_per_sec == 0 || bytes_per_sec == 0 {
            return None;
        }
        budgets.push(DeviceIoBudget {
            st_dev: volume.st_dev,
            iops_per_sec,
            bytes_per_sec,
        });
    }
    if observed_data_devices != data_devices {
        return None;
    }
    budgets.sort_unstable_by_key(|budget| budget.st_dev);
    Some(budgets)
}

fn budget_capacity(volume: &VolumeCapacity) -> (Option<u64>, Option<u64>) {
    let current = (
        volume.sustained.iops.aggregate,
        volume.sustained.bytes_per_sec.aggregate,
    );
    match volume.modification.as_ref() {
        Some(CapacityModification::WithCapacities {
            state:
                CapacityModificationState::Modifying
                | CapacityModificationState::Optimizing
                | CapacityModificationState::Failed,
            original,
            target,
        }) => (
            min_known_capacity(original.iops.aggregate, target.iops.aggregate),
            min_known_capacity(
                original.bytes_per_sec.aggregate,
                target.bytes_per_sec.aggregate,
            ),
        ),
        Some(CapacityModification::WithCapacities {
            state: CapacityModificationState::Completed,
            target,
            ..
        }) => (target.iops.aggregate, target.bytes_per_sec.aggregate),
        _ => current,
    }
}

fn min_known_capacity(original: Option<u64>, target: Option<u64>) -> Option<u64> {
    Some(original?.min(target?))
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
    use std::{fs, time::SystemTime};

    use cloud::IoDimension;
    use tempfile::TempDir;

    use super::*;

    fn test_budget_controller(
        limiter: Arc<IoRateLimiter>,
        fallback_state: IoCapacityControllerState,
    ) -> DeviceBudgetController {
        let (sampler_state_tx, _) = tokio::sync::watch::channel(DeviceIoSamplerState::default());
        let (io_exceeded_state_tx, _) =
            tokio::sync::watch::channel(io_exceeded::SamplerState::default());
        DeviceBudgetController::new(
            limiter,
            fallback_state,
            sampler_state_tx,
            io_exceeded_state_tx,
        )
    }

    fn zero_block_io_counters() -> BlockIoCounters {
        BlockIoCounters {
            read_ios: 0,
            read_sectors: 0,
            write_ios: 0,
            write_sectors: 0,
            in_flight: 0,
            discard_ios: 0,
            flush_ios: 0,
        }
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
                flush_ios: 4,
            }
        );
        parse_block_io_counters("1 2 3").unwrap_err();
        parse_block_io_counters("1 2 invalid 4 5 6 7 8 9 10 11").unwrap_err();
    }

    #[test]
    fn discard_ranges_do_not_contribute_to_transfer_bandwidth() {
        let previous = parse_block_io_counters("10 0 100 0 20 0 200 0 0 0 0 0 0 0 0 0 0").unwrap();
        // One discard covers 64 GiB in this 200ms window without transferring it.
        let discard_only =
            parse_block_io_counters("10 0 100 0 20 0 200 0 0 0 0 1 0 134217728 0 0 0").unwrap();
        let mixed =
            parse_block_io_counters("11 0 102 0 21 0 206 0 0 0 0 1 0 134217728 0 0 0").unwrap();
        for (current, iops_per_sec, bytes_per_sec) in [(discard_only, 5, 0), (mixed, 15, 20_480)] {
            assert_eq!(
                derive_device_io_rate(previous, current, Duration::from_millis(200)),
                Some(DeviceIoRate {
                    iops_per_sec,
                    bytes_per_sec,
                    backlogged: false,
                })
            );
        }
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
            flush_ios: 4,
        };
        let current = BlockIoCounters {
            read_ios: 15,
            read_sectors: 130,
            write_ios: 27,
            write_sectors: 250,
            in_flight: 0,
            discard_ios: 5,
            flush_ios: 5,
        };

        assert_eq!(
            derive_device_io_rate(previous, current, Duration::from_millis(500)),
            Some(DeviceIoRate {
                iops_per_sec: 30,
                bytes_per_sec: 81_920,
                backlogged: false,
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
    fn sampling_failure_triggers_fallback_once_and_recovers() {
        let mut failures = SamplingFailures::default();
        for expected_failures in 1..MAX_CONSECUTIVE_DEVICE_SAMPLE_FAILURES {
            assert_eq!(
                failures.record(7),
                SamplingFailureStatus {
                    first_failure: expected_failures == 1,
                    newly_fallback: false,
                }
            );
            assert_eq!(failures.devices[&7], expected_failures);
        }
        assert_eq!(
            failures.record(7),
            SamplingFailureStatus {
                first_failure: false,
                newly_fallback: true,
            }
        );
        assert_eq!(failures.devices[&7], MAX_CONSECUTIVE_DEVICE_SAMPLE_FAILURES);
        assert_eq!(
            failures.record(7),
            SamplingFailureStatus {
                first_failure: false,
                newly_fallback: false,
            }
        );
        assert_eq!(
            failures.recover(7),
            Some(MAX_CONSECUTIVE_DEVICE_SAMPLE_FAILURES)
        );
        assert_eq!(failures.recover(7), None);
    }

    #[test]
    fn budgeted_device_falls_back_before_first_sample_and_recovers() {
        let limiter = IoRateLimiter::new_for_test();
        limiter.set_device_io_budget(7, IoBudget::new(100, 1_000).unwrap());
        let mut failures = SamplingFailures::default();
        let mut previous = HashMap::new();
        let targets = HashSet::new();

        for expected_failures in 1..=MAX_CONSECUTIVE_DEVICE_SAMPLE_FAILURES {
            invalidate_known_device_samples(&limiter, &targets, &mut failures, &mut previous);
            assert_eq!(failures.devices[&7], expected_failures);
        }

        let mut rates = HashMap::from([(
            7,
            DeviceIoRate {
                iops_per_sec: 10,
                bytes_per_sec: 100,
                backlogged: false,
            },
        )]);
        submit_device_io_rates(
            &limiter,
            &mut failures,
            &mut previous,
            &mut rates,
            Instant::now(),
        );
        assert!(!failures.devices.contains_key(&7));
    }

    #[test]
    fn expired_sample_round_is_discarded_and_failure_counted() {
        let limiter = IoRateLimiter::new_for_test();
        limiter.set_device_io_budget(7, IoBudget::new(100, 1_000).unwrap());
        let targets = HashSet::from([7]);
        let now = Instant::now();
        let counters = zero_block_io_counters();
        let mut previous = HashMap::from([(7, (counters, now))]);
        let mut failures = SamplingFailures::default();
        let still_fresh_at = now
            .checked_sub(DEVICE_IO_OBSERVATION_TTL - Duration::from_nanos(1))
            .unwrap();

        assert!(!discard_expired_device_io_sample_round(
            &limiter,
            &targets,
            &mut failures,
            &mut previous,
            still_fresh_at,
            now,
        ));
        assert!(previous.contains_key(&7));
        assert!(failures.devices.is_empty());

        let expired_at = now.checked_sub(DEVICE_IO_OBSERVATION_TTL).unwrap();
        assert!(discard_expired_device_io_sample_round(
            &limiter,
            &targets,
            &mut failures,
            &mut previous,
            expired_at,
            now,
        ));
        assert!(!previous.contains_key(&7));
        assert_eq!(failures.devices[&7], 1);
    }

    #[test]
    fn expired_rate_submission_does_not_recover_sampling_failure() {
        let limiter = IoRateLimiter::new_for_test();
        limiter.set_device_io_budget(7, IoBudget::new(100, 1_000).unwrap());
        let mut failures = SamplingFailures::default();
        failures.record(7);
        let now = Instant::now();
        let mut previous = HashMap::from([(7, (zero_block_io_counters(), now))]);
        let rate = DeviceIoRate {
            iops_per_sec: 10,
            bytes_per_sec: 100,
            backlogged: false,
        };
        let mut rates = HashMap::from([(7, rate)]);
        let expired_at = now.checked_sub(DEVICE_IO_OBSERVATION_TTL).unwrap();

        submit_device_io_rates(
            &limiter,
            &mut failures,
            &mut previous,
            &mut rates,
            expired_at,
        );
        assert_eq!(failures.devices[&7], 2);
        assert!(!previous.contains_key(&7));

        rates.insert(7, rate);
        submit_device_io_rates(
            &limiter,
            &mut failures,
            &mut previous,
            &mut rates,
            Instant::now(),
        );
        assert!(!failures.devices.contains_key(&7));
    }

    #[test]
    fn clearing_budget_resets_sampling_failure_count() {
        let limiter = IoRateLimiter::new_for_test();
        limiter.set_device_io_budget(7, IoBudget::new(100, 1_000).unwrap());
        let mut failures = SamplingFailures::default();
        let mut previous = HashMap::new();
        let targets = HashSet::new();

        invalidate_known_device_samples(&limiter, &targets, &mut failures, &mut previous);
        assert_eq!(failures.devices[&7], 1);
        limiter.clear_device_io_budget(7);
        invalidate_known_device_samples(&limiter, &targets, &mut failures, &mut previous);
        assert!(failures.devices.is_empty());

        limiter.set_device_io_budget(7, IoBudget::new(100, 1_000).unwrap());
        invalidate_known_device_samples(&limiter, &targets, &mut failures, &mut previous);
        assert_eq!(failures.devices[&7], 1);
    }

    #[test]
    fn target_reconciliation_uses_only_stable_device_identity() {
        let mut known = HashSet::from([1, 2]);
        let changed = reconcile_device_targets(&mut known, &HashSet::from([1, 3]));
        assert_eq!(changed, HashSet::from([2, 3]));
        assert_eq!(known, HashSet::from([1, 3]));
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
    fn device_budgets_use_volume_capacity() {
        let snapshot = capacity_snapshot(vec![
            volume(1, Some(100), Some(100)),
            volume(2, Some(100), Some(100)),
        ]);

        assert_eq!(
            derive_complete_device_budgets(&snapshot, &[local_device(1), local_device(2)]),
            Some(vec![
                DeviceIoBudget {
                    st_dev: 1,
                    iops_per_sec: 100,
                    bytes_per_sec: 100,
                },
                DeviceIoBudget {
                    st_dev: 2,
                    iops_per_sec: 100,
                    bytes_per_sec: 100,
                },
            ])
        );
    }

    #[test]
    fn exceeded_targets_include_only_budgeted_data_volumes() {
        let mut snapshot = capacity_snapshot(vec![
            volume(7, Some(1_000), Some(10_000)),
            volume(8, Some(2_000), Some(20_000)),
        ]);
        snapshot.provider = "aws".to_owned();
        let devices = [
            local_device_with_role(7, LocalDeviceRole::Raft),
            local_device_with_role(8, LocalDeviceRole::DataAndRaft),
        ];
        let budgets = derive_complete_device_budgets(&snapshot, &devices).unwrap();

        assert_eq!(
            io_exceeded_targets(&snapshot, &budgets).volumes,
            HashMap::from([("vol-8".to_owned(), 8)])
        );

        snapshot.provider = "aliyun".to_owned();
        assert_eq!(io_exceeded_targets(&snapshot, &budgets).provider, "aliyun");
        assert_eq!(
            io_exceeded_targets(&snapshot, &budgets).volumes,
            HashMap::from([("vol-8".to_owned(), 8)])
        );
        snapshot.provider = "other".to_owned();
        assert!(io_exceeded_targets(&snapshot, &budgets).volumes.is_empty());
    }

    #[test]
    fn raft_only_non_cloud_device_does_not_invalidate_data_plan() {
        let data_volume = volume(8, Some(2_000), Some(20_000));
        let mut local_raft = volume(7, None, None);
        local_raft.storage_kind = VolumeStorageKind::Local;
        let devices = [
            local_device_with_role(7, LocalDeviceRole::Raft),
            local_device(8),
        ];
        let expected = Some(vec![DeviceIoBudget {
            st_dev: 8,
            iops_per_sec: 2_000,
            bytes_per_sec: 20_000,
        }]);

        assert_eq!(
            derive_complete_device_budgets(&capacity_snapshot(vec![data_volume.clone()]), &devices),
            expected
        );
        assert_eq!(
            derive_complete_device_budgets(
                &capacity_snapshot(vec![local_raft, data_volume]),
                &devices,
            ),
            expected
        );
    }

    #[test]
    fn incomplete_raft_only_cloud_budget_does_not_invalidate_data_plan() {
        let snapshot = capacity_snapshot(vec![
            volume(7, Some(1_000), None),
            volume(8, Some(2_000), Some(20_000)),
        ]);

        assert_eq!(
            derive_complete_device_budgets(
                &snapshot,
                &[
                    local_device_with_role(7, LocalDeviceRole::Raft),
                    local_device(8),
                ],
            ),
            Some(vec![DeviceIoBudget {
                st_dev: 8,
                iops_per_sec: 2_000,
                bytes_per_sec: 20_000,
            }])
        );
    }

    #[test]
    fn incomplete_shared_data_and_raft_budget_is_rejected() {
        let snapshot = capacity_snapshot(vec![volume(7, Some(1_000), None)]);

        assert!(
            derive_complete_device_budgets(
                &snapshot,
                &[local_device_with_role(7, LocalDeviceRole::DataAndRaft)],
            )
            .is_none()
        );
    }

    #[test]
    fn observed_local_data_does_not_require_cloud_budget() {
        let mut local_data = volume(7, None, None);
        local_data.storage_kind = VolumeStorageKind::Local;
        let snapshot = capacity_snapshot(vec![local_data, volume(8, Some(2_000), Some(20_000))]);

        assert_eq!(
            derive_complete_device_budgets(&snapshot, &[local_device(7), local_device(8)]),
            Some(vec![DeviceIoBudget {
                st_dev: 8,
                iops_per_sec: 2_000,
                bytes_per_sec: 20_000,
            }])
        );
    }

    #[test]
    fn unexpected_cloud_volume_is_rejected() {
        let snapshot = capacity_snapshot(vec![
            volume(7, Some(1_000), Some(10_000)),
            volume(99, Some(2_000), Some(20_000)),
        ]);

        assert!(derive_complete_device_budgets(&snapshot, &[local_device(7)]).is_none());
    }

    #[test]
    fn in_progress_capacity_transition_uses_per_dimension_min() {
        for state in [
            CapacityModificationState::Modifying,
            CapacityModificationState::Optimizing,
        ] {
            let mut transitioning = volume(1, Some(10_000), Some(10_000));
            transitioning.modification = Some(CapacityModification::WithCapacities {
                state,
                original: aggregate_capacity(Some(20_000), Some(300)),
                target: aggregate_capacity(Some(6_000), Some(625)),
            });
            let snapshot = capacity_snapshot(vec![transitioning]);

            assert_eq!(
                classify_device_budget_refresh(&snapshot, &[local_device(1)]),
                DeviceBudgetRefresh::Apply {
                    budgets: vec![DeviceIoBudget {
                        st_dev: 1,
                        iops_per_sec: 6_000,
                        bytes_per_sec: 300,
                    }],
                    preserve_devices: HashSet::new(),
                    state: IoCapacityControllerState::ProviderTransition,
                }
            );
        }
    }

    #[test]
    fn in_progress_capacity_transition_requires_both_endpoints() {
        let mut transitioning = volume(1, Some(10_000), Some(400));
        transitioning.modification = Some(CapacityModification::WithCapacities {
            state: CapacityModificationState::Modifying,
            original: aggregate_capacity(Some(20_000), Some(300)),
            target: aggregate_capacity(Some(6_000), None),
        });

        assert_eq!(
            classify_device_budget_refresh(
                &capacity_snapshot(vec![transitioning]),
                &[local_device(1)]
            ),
            DeviceBudgetRefresh::Unusable
        );
    }

    #[test]
    fn terminal_transition_uses_race_safe_capacity() {
        for (state, expected_iops, expected_bytes) in [
            (CapacityModificationState::Completed, 6_000, 625),
            (CapacityModificationState::Failed, 6_000, 300),
        ] {
            let mut volume = volume(1, Some(10_000), Some(400));
            volume.modification = Some(CapacityModification::WithCapacities {
                state,
                original: aggregate_capacity(Some(20_000), Some(300)),
                target: aggregate_capacity(Some(6_000), Some(625)),
            });
            let snapshot = capacity_snapshot(vec![volume]);

            assert_eq!(
                classify_device_budget_refresh(&snapshot, &[local_device(1)]),
                DeviceBudgetRefresh::Apply {
                    budgets: vec![DeviceIoBudget {
                        st_dev: 1,
                        iops_per_sec: expected_iops,
                        bytes_per_sec: expected_bytes,
                    }],
                    preserve_devices: HashSet::new(),
                    state: IoCapacityControllerState::ProviderFresh,
                }
            );
        }
    }

    #[test]
    fn state_only_transition_preserves_affected_device_and_resets_failures() {
        let mut transitioning = volume(7, Some(1_000), Some(1_000));
        transitioning.modification = Some(CapacityModification::StateOnly {
            state: CapacityModificationState::Modifying,
        });
        let snapshot = capacity_snapshot(vec![transitioning, volume(8, Some(2_000), Some(2_000))]);
        let transition_budgets = vec![
            DeviceIoBudget {
                st_dev: 7,
                iops_per_sec: 1_000,
                bytes_per_sec: 1_000,
            },
            DeviceIoBudget {
                st_dev: 8,
                iops_per_sec: 2_000,
                bytes_per_sec: 2_000,
            },
        ];
        assert_eq!(
            classify_device_budget_refresh(&snapshot, &[local_device(7), local_device(8)]),
            DeviceBudgetRefresh::Apply {
                budgets: transition_budgets.clone(),
                preserve_devices: HashSet::from([7]),
                state: IoCapacityControllerState::ProviderTransition,
            }
        );

        let limiter = Arc::new(IoRateLimiter::new_for_test());
        let mut controller =
            test_budget_controller(limiter, IoCapacityControllerState::Unrestricted);
        assert!(controller.apply_complete(
            vec![
                DeviceIoBudget {
                    st_dev: 7,
                    iops_per_sec: 3_000,
                    bytes_per_sec: 125 * 1024 * 1024,
                },
                DeviceIoBudget {
                    st_dev: 8,
                    iops_per_sec: 4_000,
                    bytes_per_sec: 250 * 1024 * 1024,
                },
            ],
            &HashSet::new(),
            IoCapacityControllerState::ProviderFresh,
        ));

        for expected_failures in 1..MAX_CONSECUTIVE_UNUSABLE_REFRESHES {
            controller.retain_after_unusable_refresh();
            assert_eq!(controller.consecutive_unusable_refreshes, expected_failures);
            assert_eq!(
                controller.state,
                IoCapacityControllerState::ProviderLastKnownGood
            );
        }
        assert!(controller.apply_complete(
            transition_budgets,
            &HashSet::from([7]),
            IoCapacityControllerState::ProviderTransition,
        ));

        assert_eq!(
            controller.state,
            IoCapacityControllerState::ProviderTransition
        );
        assert_eq!(controller.consecutive_unusable_refreshes, 0);
        assert_eq!(controller.active_devices, HashSet::from([7, 8]));
    }

    #[test]
    fn raft_only_state_only_transition_does_not_freeze_data_budget() {
        let mut transitioning_raft = volume(7, Some(1_000), Some(1_000));
        transitioning_raft.modification = Some(CapacityModification::StateOnly {
            state: CapacityModificationState::Modifying,
        });
        let snapshot = capacity_snapshot(vec![
            transitioning_raft,
            volume(8, Some(2_000), Some(2_000)),
        ]);

        assert_eq!(
            classify_device_budget_refresh(
                &snapshot,
                &[
                    local_device_with_role(7, LocalDeviceRole::Raft),
                    local_device(8),
                ]
            ),
            DeviceBudgetRefresh::Apply {
                budgets: vec![DeviceIoBudget {
                    st_dev: 8,
                    iops_per_sec: 2_000,
                    bytes_per_sec: 2_000,
                }],
                preserve_devices: HashSet::new(),
                state: IoCapacityControllerState::ProviderTransition,
            }
        );
    }

    #[test]
    fn state_only_transition_without_existing_budget_keeps_fallback() {
        for fallback in [
            IoCapacityControllerState::Manual,
            IoCapacityControllerState::Unrestricted,
        ] {
            let limiter = Arc::new(IoRateLimiter::new_for_test());
            let mut controller = test_budget_controller(limiter, fallback);

            assert!(!controller.apply_complete(
                vec![DeviceIoBudget {
                    st_dev: 7,
                    iops_per_sec: 1_000,
                    bytes_per_sec: 1_000,
                }],
                &HashSet::from([7]),
                IoCapacityControllerState::ProviderTransition,
            ));

            assert_eq!(controller.state, fallback);
            assert!(controller.active_devices.is_empty());
            assert_eq!(controller.consecutive_unusable_refreshes, 0);
        }
    }

    #[test]
    fn state_only_transition_with_remapped_device_uses_lkg() {
        let limiter = Arc::new(IoRateLimiter::new_for_test());
        let mut controller =
            test_budget_controller(limiter, IoCapacityControllerState::Unrestricted);
        assert!(controller.apply_complete(
            vec![DeviceIoBudget {
                st_dev: 7,
                iops_per_sec: 3_000,
                bytes_per_sec: 125 * 1024 * 1024,
            }],
            &HashSet::new(),
            IoCapacityControllerState::ProviderFresh,
        ));

        assert!(!controller.apply_complete(
            vec![DeviceIoBudget {
                st_dev: 8,
                iops_per_sec: 1_000,
                bytes_per_sec: 1_000,
            }],
            &HashSet::from([8]),
            IoCapacityControllerState::ProviderTransition,
        ));
        assert_eq!(controller.consecutive_unusable_refreshes, 0);
        controller.retain_after_unusable_refresh();

        assert_eq!(
            controller.state,
            IoCapacityControllerState::ProviderLastKnownGood
        );
        assert_eq!(controller.consecutive_unusable_refreshes, 1);
        assert_eq!(controller.active_devices, HashSet::from([7]));
    }

    #[test]
    fn sixth_unusable_refresh_after_transition_expires_lkg() {
        let limiter = Arc::new(IoRateLimiter::new_for_test());
        let mut controller =
            test_budget_controller(limiter, IoCapacityControllerState::Unrestricted);
        assert!(controller.apply_complete(
            vec![DeviceIoBudget {
                st_dev: 7,
                iops_per_sec: 3_000,
                bytes_per_sec: 125 * 1024 * 1024,
            }],
            &HashSet::new(),
            IoCapacityControllerState::ProviderFresh,
        ));
        assert!(controller.apply_complete(
            vec![DeviceIoBudget {
                st_dev: 7,
                iops_per_sec: 1_000,
                bytes_per_sec: 1_000,
            }],
            &HashSet::from([7]),
            IoCapacityControllerState::ProviderTransition,
        ));
        assert_eq!(controller.consecutive_unusable_refreshes, 0);

        for expected_failures in 1..MAX_CONSECUTIVE_UNUSABLE_REFRESHES {
            controller.retain_after_unusable_refresh();
            assert_eq!(controller.consecutive_unusable_refreshes, expected_failures);
            assert_eq!(
                controller.state,
                IoCapacityControllerState::ProviderLastKnownGood
            );
            assert_eq!(controller.active_devices, HashSet::from([7]));
        }
        controller.retain_after_unusable_refresh();
        assert_eq!(controller.state, IoCapacityControllerState::Unrestricted);
        assert!(controller.active_devices.is_empty());
        assert_eq!(controller.consecutive_unusable_refreshes, 0);
    }

    #[test]
    fn expired_lkg_does_not_revive_state_only_transition_budget() {
        let limiter = Arc::new(IoRateLimiter::new_for_test());
        let mut controller =
            test_budget_controller(limiter, IoCapacityControllerState::Unrestricted);
        assert!(controller.apply_complete(
            vec![DeviceIoBudget {
                st_dev: 7,
                iops_per_sec: 3_000,
                bytes_per_sec: 125 * 1024 * 1024,
            }],
            &HashSet::new(),
            IoCapacityControllerState::ProviderFresh,
        ));
        for _ in 0..MAX_CONSECUTIVE_UNUSABLE_REFRESHES {
            controller.retain_after_unusable_refresh();
        }

        assert!(!controller.apply_complete(
            vec![DeviceIoBudget {
                st_dev: 7,
                iops_per_sec: 1_000,
                bytes_per_sec: 1_000,
            }],
            &HashSet::from([7]),
            IoCapacityControllerState::ProviderTransition,
        ));

        assert_eq!(controller.state, IoCapacityControllerState::Unrestricted);
        assert!(controller.active_devices.is_empty());
        assert_eq!(controller.consecutive_unusable_refreshes, 0);
    }

    #[test]
    fn modification_probe_issue_is_an_unusable_refresh() {
        let mut snapshot = capacity_snapshot(vec![volume(1, Some(100), Some(100))]);
        snapshot.issues.push(cloud::CapacityProbeIssue::new(
            "modification",
            "subprobe failed",
        ));

        assert_eq!(
            classify_device_budget_refresh(&snapshot, &[local_device(1)]),
            DeviceBudgetRefresh::Unusable
        );
    }

    #[test]
    fn unrelated_optional_probe_issue_keeps_capacity_usable() {
        let mut snapshot = capacity_snapshot(vec![volume(1, Some(100), Some(100))]);
        snapshot.issues.push(cloud::CapacityProbeIssue::new(
            "optional",
            "subprobe failed",
        ));

        assert_eq!(
            classify_device_budget_refresh(&snapshot, &[local_device(1)]),
            DeviceBudgetRefresh::Apply {
                budgets: vec![DeviceIoBudget {
                    st_dev: 1,
                    iops_per_sec: 100,
                    bytes_per_sec: 100,
                }],
                preserve_devices: HashSet::new(),
                state: IoCapacityControllerState::ProviderFresh,
            }
        );
    }

    #[test]
    fn duplicate_volume_id_on_different_devices_is_not_refreshed() {
        let first = volume(1, Some(100), Some(100));
        let mut second = volume(2, Some(100), Some(100));
        second.volume_id = first.volume_id.clone();
        let snapshot = capacity_snapshot(vec![first, second]);

        assert!(
            derive_complete_device_budgets(&snapshot, &[local_device(1), local_device(2)])
                .is_none()
        );
        // A DATA/RAFT identity collision can indicate two aliases of one
        // physical cloud volume, so it remains fail-closed.
        assert!(
            derive_complete_device_budgets(
                &snapshot,
                &[
                    local_device_with_role(1, LocalDeviceRole::Raft),
                    local_device(2),
                ],
            )
            .is_none()
        );
    }

    #[test]
    fn different_volume_ids_on_one_device_are_not_refreshed() {
        let first = volume(1, Some(100), Some(100));
        let mut second = volume(1, Some(100), Some(100));
        second.volume_id = "vol-other".to_owned();
        let snapshot = capacity_snapshot(vec![first, second]);

        assert!(derive_complete_device_budgets(&snapshot, &[local_device(1)]).is_none());
    }

    #[test]
    fn duplicate_volume_record_is_not_refreshed() {
        let snapshot = capacity_snapshot(vec![
            volume(1, Some(100), Some(100)),
            volume(1, Some(100), Some(100)),
        ]);
        assert!(derive_complete_device_budgets(&snapshot, &[local_device(1)]).is_none());
    }

    #[test]
    fn empty_cloud_volume_id_is_not_refreshed() {
        let mut empty = volume(1, Some(100), Some(100));
        empty.volume_id.clear();
        let snapshot = capacity_snapshot(vec![empty]);
        assert!(derive_complete_device_budgets(&snapshot, &[local_device(1)]).is_none());
    }

    #[test]
    fn incomplete_device_budget_is_not_refreshed() {
        let snapshot = capacity_snapshot(vec![
            volume(1, Some(100), None),
            volume(2, Some(100), Some(100)),
        ]);

        assert!(
            derive_complete_device_budgets(&snapshot, &[local_device(1), local_device(2)])
                .is_none()
        );
    }

    #[test]
    fn complete_budget_refresh_uses_lkg_then_falls_back_after_six_failures() {
        let limiter = Arc::new(IoRateLimiter::new_for_test());
        let mut controller = test_budget_controller(limiter, IoCapacityControllerState::Manual);
        controller.retain_after_unusable_refresh();
        assert_eq!(controller.state, IoCapacityControllerState::Manual);
        assert_eq!(controller.consecutive_unusable_refreshes, 0);

        let budgets = vec![DeviceIoBudget {
            st_dev: 7,
            iops_per_sec: 3_000,
            bytes_per_sec: 125 * 1024 * 1024,
        }];

        assert!(controller.apply_complete(
            budgets.clone(),
            &HashSet::new(),
            IoCapacityControllerState::ProviderFresh,
        ));
        assert_eq!(controller.state, IoCapacityControllerState::ProviderFresh);
        assert_eq!(controller.active_devices, HashSet::from([7]));
        assert_eq!(controller.consecutive_unusable_refreshes, 0);

        for expected_failures in 1..MAX_CONSECUTIVE_UNUSABLE_REFRESHES {
            controller.retain_after_unusable_refresh();
            assert_eq!(controller.consecutive_unusable_refreshes, expected_failures);
            assert_eq!(
                controller.state,
                IoCapacityControllerState::ProviderLastKnownGood
            );
            assert_eq!(controller.active_devices, HashSet::from([7]));
        }
        controller.retain_after_unusable_refresh();
        assert!(controller.active_devices.is_empty());
        assert_eq!(controller.consecutive_unusable_refreshes, 0);
        assert_eq!(controller.state, IoCapacityControllerState::Manual);

        assert!(controller.apply_complete(
            budgets,
            &HashSet::new(),
            IoCapacityControllerState::ProviderFresh,
        ));
        assert_eq!(controller.active_devices, HashSet::from([7]));
        assert_eq!(controller.consecutive_unusable_refreshes, 0);
        assert_eq!(controller.state, IoCapacityControllerState::ProviderFresh);
    }

    #[test]
    fn sampler_follows_automatic_budget_lifetime() {
        let limiter = Arc::new(IoRateLimiter::new_for_test());
        let (sampler_state_tx, mut sampler_state_rx) =
            tokio::sync::watch::channel(DeviceIoSamplerState::default());
        let (io_exceeded_state_tx, mut io_exceeded_state_rx) =
            tokio::sync::watch::channel(io_exceeded::SamplerState::default());
        let mut controller = DeviceBudgetController::new(
            limiter,
            IoCapacityControllerState::Manual,
            sampler_state_tx,
            io_exceeded_state_tx,
        );
        let budgets = vec![DeviceIoBudget {
            st_dev: 7,
            iops_per_sec: 3_000,
            bytes_per_sec: 125 * 1024 * 1024,
        }];

        assert!(!sampler_state_rx.borrow().active);
        assert!(controller.apply_complete(
            budgets.clone(),
            &HashSet::new(),
            IoCapacityControllerState::ProviderFresh,
        ));
        assert!(sampler_state_rx.has_changed().unwrap());
        assert_eq!(
            *sampler_state_rx.borrow_and_update(),
            DeviceIoSamplerState {
                active: true,
                generation: 1,
            }
        );
        controller.replace_io_exceeded_targets(io_exceeded::Targets {
            provider: "aws",
            volumes: HashMap::from([("vol-7".to_owned(), 7)]),
        });
        assert_eq!(
            &io_exceeded_state_rx.borrow_and_update().volumes,
            &HashMap::from([("vol-7".to_owned(), 7)])
        );

        for _ in 1..MAX_CONSECUTIVE_UNUSABLE_REFRESHES {
            controller.retain_after_unusable_refresh();
        }
        assert!(!sampler_state_rx.has_changed().unwrap());
        assert!(!io_exceeded_state_rx.has_changed().unwrap());
        controller.retain_after_unusable_refresh();
        assert_eq!(
            *sampler_state_rx.borrow_and_update(),
            DeviceIoSamplerState {
                active: false,
                generation: 2,
            }
        );
        assert!(io_exceeded_state_rx.borrow_and_update().volumes.is_empty());

        assert!(controller.apply_complete(
            budgets,
            &HashSet::new(),
            IoCapacityControllerState::ProviderFresh,
        ));
        assert_eq!(
            *sampler_state_rx.borrow_and_update(),
            DeviceIoSamplerState {
                active: true,
                generation: 3,
            }
        );
    }

    #[test]
    fn capacity_controller_state_has_fixed_metric_values() {
        assert_eq!(
            IoCapacityControllerState::ALL.map(IoCapacityControllerState::as_str),
            [
                "provider_fresh",
                "provider_transition",
                "provider_lkg",
                "manual",
                "unrestricted"
            ]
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
    fn unusable_refresh_without_active_budget_stays_in_fallback() {
        for fallback in [
            IoCapacityControllerState::Manual,
            IoCapacityControllerState::Unrestricted,
        ] {
            let limiter = Arc::new(IoRateLimiter::new_for_test());
            let mut controller = test_budget_controller(limiter, fallback);

            for _ in 0..=MAX_CONSECUTIVE_UNUSABLE_REFRESHES {
                controller.retain_after_unusable_refresh();
            }

            assert_eq!(controller.state, fallback);
            assert!(controller.active_devices.is_empty());
            assert_eq!(controller.consecutive_unusable_refreshes, 0);
        }
    }

    fn capacity_snapshot(volumes: Vec<VolumeCapacity>) -> IoCapacitySnapshot {
        IoCapacitySnapshot {
            provider: "test".to_owned(),
            observed_at: SystemTime::now(),
            volumes,
            issues: Vec::new(),
        }
    }

    fn aggregate_capacity(iops: Option<u64>, bytes: Option<u64>) -> IoCapacity {
        IoCapacity {
            iops: IoDimension {
                aggregate: iops,
                ..Default::default()
            },
            bytes_per_sec: IoDimension {
                aggregate: bytes,
                ..Default::default()
            },
        }
    }

    fn volume(st_dev: u64, iops: Option<u64>, bytes: Option<u64>) -> VolumeCapacity {
        VolumeCapacity {
            st_dev,
            volume_id: format!("vol-{st_dev}"),
            storage_kind: VolumeStorageKind::CloudBlock,
            baseline: IoCapacity::default(),
            sustained: aggregate_capacity(iops, bytes),
            burst: IoCapacity::default(),
            modification: None,
        }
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
