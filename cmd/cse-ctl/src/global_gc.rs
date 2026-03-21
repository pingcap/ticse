// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{future::Future, path::PathBuf, time::Duration};

use clap::Args;
use native_br::common::create_pd_client;
use pd_client::PdClient;
use security::SecurityConfig;
use tikv_client::{
    Timestamp, TimestampExt,
    transaction::{Client as TiKVClient, ResolveLocksOptions},
};
use tikv_util::{config::ReadableDuration, info};

const MIN_GC_LIFETIME: Duration = Duration::from_secs(10 * 60);
const DEFAULT_TIKV_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Args)]
pub struct GlobalGcArgs {
    /// The path of the config file.
    #[clap(long, default_value = "")]
    pub config: PathBuf,
    /// PD endpoints, use `,` to separate multiple PDs
    #[clap(long, default_value_t = String::new())]
    pub pd: String,
    /// Path of file that contains list of trusted SSL CAs
    #[clap(long, default_value = "")]
    pub cacert: PathBuf,
    /// Path of file that contains X509 certificate in PEM format
    #[clap(long, default_value = "")]
    pub cert: PathBuf,
    /// Path of file that contains X509 key in PEM format
    #[clap(long, default_value = "")]
    pub key: PathBuf,
    /// Advance GC safepoint to "now - gc_lifetime".
    #[clap(long)]
    pub gc_lifetime: ReadableDuration,
    /// Progress log interval.
    #[clap(long, default_value = "10s")]
    pub progress_interval: ReadableDuration,
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug, Default)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
struct GlobalGcConfig {
    pub pd: pd_client::Config,
    pub security: SecurityConfig,
}

#[derive(Debug, PartialEq, Eq)]
enum SafepointAdvance {
    Satisfied,
    Advanced(u64),
    Blocked(u64),
}

pub fn execute_global_gc(args: GlobalGcArgs) {
    let config = GlobalGcConfig::from_args(&args);
    validate_args(&args).unwrap_or_else(|e| panic!("global gc failed: {e}"));
    let pd_client = create_pd_client(&config.security, &config.pd);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();

    runtime
        .block_on(async move { run_global_gc(config, args, pd_client).await })
        .unwrap_or_else(|e| panic!("global gc failed: {e}"));
}

impl GlobalGcConfig {
    fn from_args(args: &GlobalGcArgs) -> Self {
        let mut config = Self::default();
        if args.config.exists() {
            let data = std::fs::read(args.config.clone()).expect("failed to read config file");
            config = toml::from_slice(&data).unwrap();
        }
        config.security.override_from_env();
        if !args.pd.is_empty() {
            config.pd.endpoints = args.pd.split(',').map(|x| x.to_owned()).collect();
        }
        if args.cacert.exists() {
            config.security.ca_path = args.cacert.to_str().unwrap().to_owned();
        }
        if args.cert.exists() {
            config.security.cert_path = args.cert.to_str().unwrap().to_owned();
        }
        if args.key.exists() {
            config.security.key_path = args.key.to_str().unwrap().to_owned();
        }
        config
    }
}

async fn run_global_gc(
    config: GlobalGcConfig,
    args: GlobalGcArgs,
    pd_client: pd_client::RpcClient,
) -> Result<(), String> {
    validate_args(&args)?;
    let tikv_client = create_tikv_client(&config).await?;
    let now = tikv_client
        .current_timestamp()
        .await
        .map_err(|e| format!("get current timestamp failed: {e:?}"))?;
    let target_safepoint = calculate_target_safepoint(now, args.gc_lifetime)?;
    let target_version = target_safepoint.version();
    let progress_interval = Duration::from(args.progress_interval);

    let current_gc_safe_point = pd_client
        .get_gc_safe_point()
        .await
        .map_err(|e| format!("get current gc safe point failed: {e:?}"))?;

    println!(
        "global gc target computed: current_gc_safe_point={}, target_gc_safe_point={}, gc_lifetime={}",
        current_gc_safe_point, target_version, args.gc_lifetime
    );

    if current_gc_safe_point >= target_version {
        println!(
            "global gc already satisfied: current_gc_safe_point={}, target_gc_safe_point={}",
            current_gc_safe_point, target_version
        );
        return Ok(());
    }

    info!(
        "global gc start";
        "current_gc_safe_point" => current_gc_safe_point,
        "target_gc_safe_point" => target_version,
        "gc_lifetime" => args.gc_lifetime.as_secs(),
    );

    let cleanup_result = run_stage_with_progress(
        "cleanup_locks",
        progress_interval,
        target_version,
        tikv_client.cleanup_locks(.., &target_safepoint, ResolveLocksOptions::default()),
    )
    .await
    .map_err(|e| format!("cleanup_locks failed: {e:?}"))?;

    println!(
        "global gc lock cleanup succeeded: resolved_locks={}",
        cleanup_result.resolved_locks
    );

    let current_after_cleanup = pd_client
        .get_gc_safe_point()
        .await
        .map_err(|e| format!("get gc safe point after cleanup failed: {e:?}"))?;
    if current_after_cleanup >= target_version {
        println!(
            "global gc success: gc safepoint already advanced during cleanup: confirmed_gc_safe_point={}, target_gc_safe_point={}, resolved_locks={}",
            current_after_cleanup, target_version, cleanup_result.resolved_locks
        );
        return Ok(());
    }

    let new_gc_safe_point = run_stage_with_progress(
        "set_gc_safe_point",
        progress_interval,
        target_version,
        pd_client.set_gc_safe_point(target_version),
    )
    .await
    .map_err(|e| format!("set_gc_safe_point failed: {e:?}"))?;

    match classify_safepoint_advance(target_version, new_gc_safe_point) {
        SafepointAdvance::Satisfied | SafepointAdvance::Advanced(_) => {
            println!(
                "global gc success: previous_gc_safe_point={}, target_gc_safe_point={}, new_gc_safe_point={}, resolved_locks={}",
                current_gc_safe_point,
                target_version,
                new_gc_safe_point,
                cleanup_result.resolved_locks
            );
            Ok(())
        }
        SafepointAdvance::Blocked(blocked_at) => Err(format!(
            "global gc blocked: requested_gc_safe_point={target_version}, accepted_gc_safe_point={blocked_at}\nhint: a service safe point may be preventing the advance"
        )),
    }
}

fn validate_args(args: &GlobalGcArgs) -> Result<(), String> {
    let gc_lifetime = Duration::from(args.gc_lifetime);
    if gc_lifetime <= MIN_GC_LIFETIME {
        return Err(format!(
            "invalid --gc-lifetime {}: value must be greater than 10m",
            args.gc_lifetime
        ));
    }

    if Duration::from(args.progress_interval).is_zero() {
        return Err(format!(
            "invalid --progress-interval {}: value must be greater than 0",
            args.progress_interval
        ));
    }

    Ok(())
}

fn create_tikv_client_config(security: &SecurityConfig) -> tikv_client::Config {
    let mut config = tikv_client::Config::default().with_timeout(DEFAULT_TIKV_REQUEST_TIMEOUT);
    if !security.ca_path.is_empty()
        || !security.cert_path.is_empty()
        || !security.key_path.is_empty()
    {
        config = config.with_security(
            security.ca_path.clone(),
            security.cert_path.clone(),
            security.key_path.clone(),
        );
    }
    config
}

async fn create_tikv_client(config: &GlobalGcConfig) -> Result<TiKVClient, String> {
    let tikv_client_config = create_tikv_client_config(&config.security);
    TiKVClient::new_with_config(config.pd.endpoints.clone(), tikv_client_config)
        .await
        .map_err(|e| format!("create transactional client failed: {e:?}"))
}

fn calculate_target_safepoint(
    now: Timestamp,
    gc_lifetime: ReadableDuration,
) -> Result<Timestamp, String> {
    let gc_lifetime_millis = i64::try_from(Duration::from(gc_lifetime).as_millis())
        .map_err(|_| format!("gc lifetime {} is too large", gc_lifetime))?;
    if now.physical <= gc_lifetime_millis {
        return Err(format!(
            "current physical timestamp {} is not greater than gc lifetime {}ms",
            now.physical, gc_lifetime_millis
        ));
    }

    Ok(Timestamp {
        physical: now.physical - gc_lifetime_millis,
        logical: 0,
        suffix_bits: now.suffix_bits,
    })
}

fn classify_safepoint_advance(target: u64, actual: u64) -> SafepointAdvance {
    match actual.cmp(&target) {
        std::cmp::Ordering::Less => SafepointAdvance::Blocked(actual),
        std::cmp::Ordering::Equal => SafepointAdvance::Satisfied,
        std::cmp::Ordering::Greater => SafepointAdvance::Advanced(actual),
    }
}

async fn run_stage_with_progress<T, F>(
    stage: &'static str,
    progress_interval: Duration,
    target_gc_safe_point: u64,
    future: F,
) -> T
where
    F: Future<Output = T>,
{
    let start = std::time::Instant::now();
    let mut ticker = tokio::time::interval(progress_interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    ticker.tick().await;

    tokio::pin!(future);
    loop {
        tokio::select! {
            result = &mut future => return result,
            _ = ticker.tick() => {
                info!(
                    "global gc progress";
                    "stage" => stage,
                    "elapsed" => ?start.elapsed(),
                    "target_gc_safe_point" => target_gc_safe_point,
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_validate_args_rejects_ten_minutes() {
        let args = GlobalGcArgs {
            config: PathBuf::new(),
            pd: String::new(),
            cacert: PathBuf::new(),
            cert: PathBuf::new(),
            key: PathBuf::new(),
            gc_lifetime: ReadableDuration::minutes(10),
            progress_interval: ReadableDuration::secs(10),
        };
        assert_eq!(
            validate_args(&args),
            Err("invalid --gc-lifetime 10m: value must be greater than 10m".to_owned())
        );
    }

    #[test]
    fn test_validate_args_accepts_lifetime_above_minimum() {
        let args = GlobalGcArgs {
            config: PathBuf::new(),
            pd: String::new(),
            cacert: PathBuf::new(),
            cert: PathBuf::new(),
            key: PathBuf::new(),
            gc_lifetime: ReadableDuration::minutes(10) + ReadableDuration::secs(1),
            progress_interval: ReadableDuration::secs(10),
        };
        assert_eq!(validate_args(&args), Ok(()));
    }

    #[test]
    fn test_calculate_target_safepoint() {
        let now = Timestamp {
            physical: 1_000_000,
            logical: 123,
            suffix_bits: 7,
        };
        let target = calculate_target_safepoint(now, ReadableDuration::secs(600)).unwrap();
        assert_eq!(
            target,
            Timestamp {
                physical: 400_000,
                logical: 0,
                suffix_bits: 7,
            }
        );
    }

    #[test]
    fn test_calculate_target_safepoint_rejects_underflow() {
        let now = Timestamp {
            physical: 1_000,
            logical: 1,
            suffix_bits: 0,
        };
        assert_eq!(
            calculate_target_safepoint(now, ReadableDuration::secs(2)),
            Err(
                "current physical timestamp 1000 is not greater than gc lifetime 2000ms".to_owned()
            )
        );
    }

    #[test]
    fn test_classify_safepoint_advance() {
        assert_eq!(
            classify_safepoint_advance(10, 10),
            SafepointAdvance::Satisfied
        );
        assert_eq!(
            classify_safepoint_advance(10, 12),
            SafepointAdvance::Advanced(12)
        );
        assert_eq!(
            classify_safepoint_advance(10, 8),
            SafepointAdvance::Blocked(8)
        );
    }
}
