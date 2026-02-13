// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::{env, process, sync::Arc, time::Duration};

use bytes::Bytes;
use chrono::{DateTime, Utc};
use cloud_server::StatusServer as CloudStatusServer;
use kvengine::dfs::Dfs;
use slog_global::{info, warn};
use tikv_util::{
    config::ReadableDuration,
    sys::{SysQuota, get_global_memory_usage, record_global_memory_usage},
};

use crate::server::Context;

const MEMORY_USAGE_REFRESH_INTERVAL: Duration = Duration::from_millis(100);
const MEMORY_PROFILE_AUTO_DUMP_PATH: &str = "diagnostics/memory-profile/tikv-worker";
const UNKNOWN_HOSTNAME: &str = "unknown-host";

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct MemoryProfileAutoDumpConfig {
    pub enabled: bool,
    /// Trigger auto dump when process memory usage reaches this ratio.
    /// Value range: (0.0, 1.0], e.g. 0.6 means 60%.
    pub usage_threshold: f64,
    /// Upload symbolized heap dump if possible.
    pub upload_symbolized_heap_dump: bool,
    /// Re-arm auto dump only after usage drops to this ratio or lower.
    /// Value range: (0.0, usage_threshold), e.g. 0.5 means 50%.
    pub rearm_usage_threshold: f64,
    /// Memory usage must stay above threshold for this long before triggering
    /// dump.
    pub trigger_hold_duration: ReadableDuration,
    /// Minimum interval between two auto dumps.
    pub min_dump_interval: ReadableDuration,
}

impl Default for MemoryProfileAutoDumpConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            usage_threshold: 0.6,
            upload_symbolized_heap_dump: true,
            rearm_usage_threshold: 0.5,
            trigger_hold_duration: ReadableDuration::secs(10),
            min_dump_interval: ReadableDuration::minutes(10),
        }
    }
}

impl MemoryProfileAutoDumpConfig {
    pub fn validate(&self) -> Result<(), Box<dyn std::error::Error>> {
        if !(0.0..=1.0).contains(&self.usage_threshold) || self.usage_threshold == 0.0 {
            return Err(format!(
                "memory-profile-auto-dump.usage-threshold must be in (0.0, 1.0], got {}",
                self.usage_threshold
            )
            .into());
        }
        if !(0.0..self.usage_threshold).contains(&self.rearm_usage_threshold) {
            return Err(format!(
                "memory-profile-auto-dump.rearm-usage-threshold must be in (0.0, usage-threshold), got {} (usage-threshold={})",
                self.rearm_usage_threshold,
                self.usage_threshold,
            )
            .into());
        }
        Ok(())
    }
}

pub fn spawn_memory_usage_observer(ctx: Arc<Context>) {
    let auto_dump_cfg = ctx.config.memory_profile_auto_dump.clone();
    if auto_dump_cfg.enabled {
        info!(
            "auto memory profile dump is enabled";
            "threshold" => auto_dump_cfg.usage_threshold,
            "upload_symbolized_heap_dump" => auto_dump_cfg.upload_symbolized_heap_dump,
            "rearm_threshold" => auto_dump_cfg.rearm_usage_threshold,
            "trigger_hold_duration_secs" => auto_dump_cfg.trigger_hold_duration.0.as_secs_f64(),
            "min_dump_interval_secs" => auto_dump_cfg.min_dump_interval.0.as_secs_f64(),
        );
    } else {
        info!("auto memory profile dump is disabled");
    }

    let thread_pool = ctx.thread_pool.clone();
    thread_pool.spawn(async move {
        let mut dumped_while_high = false;
        let mut high_since: Option<tokio::time::Instant> = None;
        let mut last_dump_at: Option<tokio::time::Instant> = None;

        loop {
            tokio::time::sleep(MEMORY_USAGE_REFRESH_INTERVAL).await;
            record_global_memory_usage();

            if !auto_dump_cfg.enabled {
                continue;
            }

            let memory_limit = SysQuota::memory_limit_in_bytes();
            if memory_limit == 0 {
                continue;
            }
            let usage = get_global_memory_usage();
            let usage_ratio = calculate_usage_ratio(usage, memory_limit);
            let now = tokio::time::Instant::now();

            if usage_ratio < auto_dump_cfg.usage_threshold {
                high_since = None;
                if usage_ratio <= auto_dump_cfg.rearm_usage_threshold {
                    dumped_while_high = false;
                }
                continue;
            }

            high_since.get_or_insert(now);
            if dumped_while_high
                || now.duration_since(*high_since.as_ref().unwrap())
                    < auto_dump_cfg.trigger_hold_duration.0
                || !passes_min_dump_interval(last_dump_at, now, auto_dump_cfg.min_dump_interval.0)
            {
                continue;
            }

            dumped_while_high = true;
            last_dump_at = Some(now);

            let dfs = ctx.dfs.clone();
            let cluster_id = ctx.cluster_id;
            let threshold = auto_dump_cfg.usage_threshold;
            let upload_symbolized_heap_dump = auto_dump_cfg.upload_symbolized_heap_dump;
            tokio::spawn(async move {
                match dump_memory_profile_to_dfs(
                    dfs,
                    cluster_id,
                    usage,
                    memory_limit,
                    upload_symbolized_heap_dump,
                )
                .await
                {
                    Ok(paths) => {
                        info!(
                            "auto dump memory profile success";
                            "usage" => usage,
                            "memory_limit" => memory_limit,
                            "usage_ratio" => usage_ratio,
                            "threshold" => threshold,
                            "upload_symbolized_heap_dump" => upload_symbolized_heap_dump,
                            "paths" => ?paths,
                        );
                    }
                    Err(err) => {
                        warn!(
                            "auto dump memory profile failed";
                            "usage" => usage,
                            "memory_limit" => memory_limit,
                            "usage_ratio" => usage_ratio,
                            "threshold" => threshold,
                            "upload_symbolized_heap_dump" => upload_symbolized_heap_dump,
                            "err" => err,
                        );
                    }
                }
            });
        }
    });
}

fn calculate_usage_ratio(usage: u64, memory_limit: u64) -> f64 {
    if memory_limit == 0 {
        return 0.0;
    }
    usage as f64 / memory_limit as f64
}

fn passes_min_dump_interval(
    last_dump_at: Option<tokio::time::Instant>,
    now: tokio::time::Instant,
    min_dump_interval: Duration,
) -> bool {
    match last_dump_at {
        Some(last_dump_at) => now.duration_since(last_dump_at) >= min_dump_interval,
        None => true,
    }
}

async fn dump_memory_profile_to_dfs(
    dfs: Arc<dyn Dfs>,
    cluster_id: u64,
    usage: u64,
    memory_limit: u64,
    upload_symbolized_heap_dump: bool,
) -> Result<Vec<String>, String> {
    let (raw_profile_data, symbolized_heap_dump_data) = tokio::task::spawn_blocking(move || {
        if upload_symbolized_heap_dump {
            CloudStatusServer::dump_heap_prof_to_bytes_with_optional_symbolized()
        } else {
            CloudStatusServer::dump_heap_prof_to_bytes().map(|data| (data, None))
        }
    })
    .await
    .map_err(|err| format!("dump heap profile join failed: {err:?}"))??;

    let now = Utc::now();
    let raw_object_key = build_memory_profile_object_key_with_ext(
        &dfs.get_prefix(),
        cluster_id,
        usage,
        memory_limit,
        now,
        "heap",
    );
    dfs.put_object(
        raw_object_key.clone(),
        Bytes::from(raw_profile_data),
        raw_object_key.clone(),
    )
    .await
    .map_err(|err| format!("upload heap profile failed: {err:?}"))?;

    let mut uploaded_paths = vec![raw_object_key];
    if let Some(symbolized_heap_dump_data) = symbolized_heap_dump_data {
        let symbolized_object_key = build_memory_profile_object_key_with_ext(
            &dfs.get_prefix(),
            cluster_id,
            usage,
            memory_limit,
            now,
            "heap.raw",
        );
        dfs.put_object(
            symbolized_object_key.clone(),
            Bytes::from(symbolized_heap_dump_data),
            symbolized_object_key.clone(),
        )
        .await
        .map_err(|err| format!("upload symbolized heap dump failed: {err:?}"))?;
        uploaded_paths.push(symbolized_object_key);
    }

    Ok(uploaded_paths)
}

fn build_memory_profile_object_key_with_ext(
    dfs_prefix: &str,
    cluster_id: u64,
    usage: u64,
    memory_limit: u64,
    now: DateTime<Utc>,
    ext: &str,
) -> String {
    let hostname = sanitize_path_component(
        env::var("HOSTNAME")
            .ok()
            .as_deref()
            .unwrap_or(UNKNOWN_HOSTNAME),
    );
    let pid = process::id();
    build_memory_profile_object_key_with_ext_and_meta(
        dfs_prefix,
        cluster_id,
        usage,
        memory_limit,
        now,
        &hostname,
        pid,
        ext,
    )
}

fn build_memory_profile_object_key_with_ext_and_meta(
    dfs_prefix: &str,
    cluster_id: u64,
    usage: u64,
    memory_limit: u64,
    now: DateTime<Utc>,
    hostname: &str,
    pid: u32,
    ext: &str,
) -> String {
    let file_name = format!(
        "{}_cluster-{}_host-{}_pid-{}_usage-{}_limit-{}.{}",
        now.format("%H%M%S%3f"),
        cluster_id,
        hostname,
        pid,
        usage,
        memory_limit,
        ext,
    );
    let date_folder = now.format("%Y%m%d");
    let clean_prefix = dfs_prefix.trim_end_matches('/');
    if clean_prefix.is_empty() {
        return format!(
            "{}/{}/{}",
            MEMORY_PROFILE_AUTO_DUMP_PATH, date_folder, file_name
        );
    }
    format!(
        "{}/{}/{}/{}",
        clean_prefix, MEMORY_PROFILE_AUTO_DUMP_PATH, date_folder, file_name
    )
}

fn sanitize_path_component(input: &str) -> String {
    let mut output = String::with_capacity(input.len());
    for c in input.chars() {
        if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
            output.push(c);
        } else {
            output.push('_');
        }
    }
    if output.is_empty() {
        return UNKNOWN_HOSTNAME.to_string();
    }
    output
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;

    use super::*;

    #[test]
    fn test_auto_dump_config_validate() {
        let cfg = MemoryProfileAutoDumpConfig {
            enabled: true,
            usage_threshold: 0.6,
            upload_symbolized_heap_dump: true,
            rearm_usage_threshold: 0.5,
            trigger_hold_duration: ReadableDuration::secs(10),
            min_dump_interval: ReadableDuration::minutes(10),
        };
        assert!(cfg.validate().is_ok());

        let invalid_cfg = MemoryProfileAutoDumpConfig {
            enabled: true,
            usage_threshold: 0.0,
            upload_symbolized_heap_dump: true,
            rearm_usage_threshold: 0.5,
            trigger_hold_duration: ReadableDuration::secs(10),
            min_dump_interval: ReadableDuration::minutes(10),
        };
        assert!(invalid_cfg.validate().is_err());

        let invalid_rearm = MemoryProfileAutoDumpConfig {
            enabled: true,
            usage_threshold: 0.6,
            upload_symbolized_heap_dump: true,
            rearm_usage_threshold: 0.6,
            trigger_hold_duration: ReadableDuration::secs(10),
            min_dump_interval: ReadableDuration::minutes(10),
        };
        assert!(invalid_rearm.validate().is_err());
    }

    #[test]
    fn test_calculate_usage_ratio() {
        assert_eq!(calculate_usage_ratio(60, 100), 0.6);
        assert_eq!(calculate_usage_ratio(0, 0), 0.0);
    }

    #[test]
    fn test_passes_min_dump_interval() {
        let now = tokio::time::Instant::now();
        assert!(passes_min_dump_interval(None, now, Duration::from_secs(10),));
        assert!(!passes_min_dump_interval(
            Some(now - Duration::from_secs(5)),
            now,
            Duration::from_secs(10),
        ));
        assert!(passes_min_dump_interval(
            Some(now - Duration::from_secs(10)),
            now,
            Duration::from_secs(10),
        ));
    }

    #[test]
    fn test_build_memory_profile_object_key_with_prefix() {
        let now = Utc.timestamp_opt(1_700_000_000, 123_000_000).unwrap();
        let key = build_memory_profile_object_key_with_ext_and_meta(
            "cse-prefix/",
            42,
            1024,
            2048,
            now,
            "worker-0",
            1234,
            "heap",
        );
        assert!(key.starts_with("cse-prefix/diagnostics/memory-profile/tikv-worker/20231114/"));
        assert!(key.contains("cluster-42"));
        assert!(key.contains("host-worker-0"));
        assert!(key.contains("pid-1234"));
        assert!(key.ends_with(".heap"));
    }

    #[test]
    fn test_build_memory_profile_object_key_without_prefix() {
        let now = Utc.timestamp_opt(1_700_000_000, 0).unwrap();
        let key = build_memory_profile_object_key_with_ext_and_meta(
            "", 1, 1, 2, now, "worker", 1000, "heap",
        );
        assert!(key.starts_with("diagnostics/memory-profile/tikv-worker/"));
    }

    #[test]
    fn test_build_symbolized_memory_profile_object_key() {
        let now = Utc.timestamp_opt(1_700_000_000, 0).unwrap();
        let key = build_memory_profile_object_key_with_ext_and_meta(
            "", 1, 1, 2, now, "worker", 1000, "heap.raw",
        );
        assert!(key.ends_with(".heap.raw"));
    }

    #[test]
    fn test_sanitize_path_component() {
        assert_eq!(
            sanitize_path_component("host.name/with:invalid"),
            "host_name_with_invalid"
        );
        assert_eq!(sanitize_path_component(""), UNKNOWN_HOSTNAME);
    }
}
