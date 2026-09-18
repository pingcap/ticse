// Copyright 2026 PingCAP, Inc.

mod state;
#[cfg(test)]
mod tests;

use std::{
    collections::{BTreeMap, HashSet},
    fs::{File, OpenOptions},
    num::NonZeroUsize,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use chrono::{DateTime, Utc};
use clap::Parser;
use futures::{StreamExt, TryStreamExt, stream};
use kvengine::dfs::{DFSConfig, Dfs, FileType, new_dfs_from_config, try_parse_sst_file_id};
use kvproto::metapb::Store;
use native_br::{common::create_pd_client, gc::RetainedRootCollector};
use pd_client::{PdClient, util::get_all_stores_except_tiflash_async};
use security::{SecurityConfig, SecurityManager};
use serde::Deserialize;
use tikv_util::{config::ReadableDuration, error, info, warn};

use self::state::{Object, Scope, State};

/// Standalone worker options; deletion requires an explicit opt-in.
#[derive(Parser)]
#[clap(name = "dfsgc-worker", about = "Collect unreferenced CSE SST objects")]
pub struct Args {
    /// Configuration containing PD, security, DFS, and GC settings.
    #[clap(short = 'C', long)]
    config: PathBuf,
    /// Run one full round and exit with a nonzero status on failure.
    #[clap(long)]
    once: bool,
    /// Permanently delete eligible objects. Without this flag, only audit them.
    #[clap(long)]
    delete: bool,
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "kebab-case")]
struct Config {
    pd: pd_client::Config,
    security: SecurityConfig,
    dfs: DFSConfig,
    data_dir: PathBuf,
    round_interval: ReadableDuration,
    zero_ref_grace: ReadableDuration,
    min_object_age: ReadableDuration,
    round_timeout: ReadableDuration,
    concurrency: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            pd: Default::default(),
            security: Default::default(),
            dfs: Default::default(),
            data_dir: PathBuf::from("dfsgc-worker"),
            round_interval: ReadableDuration::hours(1),
            zero_ref_grace: ReadableDuration::hours(72),
            min_object_age: ReadableDuration::hours(1),
            round_timeout: ReadableDuration::minutes(30),
            concurrency: 16,
        }
    }
}

impl Config {
    fn validate(&self) -> Result<()> {
        ensure!(!self.pd.endpoints.is_empty(), "PD endpoints are required");
        ensure!(
            !self.dfs.prefix.trim_matches('/').is_empty(),
            "an explicit DFS cluster prefix is required"
        );
        ensure!(
            !self.data_dir.as_os_str().is_empty(),
            "data-dir is required"
        );
        ensure!(self.concurrency > 0, "concurrency must be positive");
        ensure!(
            self.round_interval.0 >= Duration::from_secs(3600),
            "round-interval must be at least one hour"
        );
        ensure!(
            self.zero_ref_grace.0 >= self.round_interval.0
                && self.zero_ref_grace.0 >= Duration::from_secs(3 * 24 * 3600),
            "zero-ref-grace must cover at least three days and one round interval"
        );
        ensure!(
            self.min_object_age.0 >= Duration::from_secs(3600),
            "min-object-age must be at least one hour"
        );
        ensure!(
            !self.round_timeout.0.is_zero() && self.round_timeout.0 < self.zero_ref_grace.0,
            "round-timeout must be positive and shorter than zero-ref-grace"
        );
        Ok(())
    }
}

/// Loads configuration, locks persistent history, and runs serial GC rounds.
pub fn run(args: Args) -> Result<()> {
    let mut config: Config =
        toml::from_slice(&std::fs::read(&args.config)?).context("decode DFS GC configuration")?;
    config.dfs.override_from_env();
    config.security.override_from_env();
    config.validate()?;
    std::fs::create_dir_all(&config.data_dir)?;
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(config.data_dir.join("LOCK"))?;
    fs2::FileExt::try_lock_exclusive(&lock).context("another DFS GC worker owns data-dir")?;

    let pd = Arc::new(create_pd_client(&config.security, &config.pd));
    let dfs = new_dfs_from_config(config.dfs.clone());
    let scope = Scope {
        cluster_id: pd.get_cluster_id()?,
        bucket: dfs.get_storage_name(),
        prefix: dfs.get_prefix(),
    };
    ensure!(
        !scope.bucket.is_empty() && !scope.prefix.trim_matches('/').is_empty(),
        "DFS GC requires an explicit bucket and nonempty cluster prefix"
    );
    let state_path = config.data_dir.join("candidates.json");
    let state = State::load(&state_path, scope)?;
    let mut worker = Worker {
        config,
        pd,
        dfs,
        state,
        state_path,
        backups: RetainedRootCollector::default(),
        _lock: lock,
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    runtime.block_on(async {
        loop {
            let timeout = worker.config.round_timeout.0;
            let result = tokio::time::timeout(timeout, worker.round(args.delete))
                .await
                .context("DFS GC round timed out")
                .and_then(|result| result);
            if args.once {
                return result;
            }
            if let Err(err) = result {
                error!("DFS GC round failed"; "error" => %err);
            }
            // Delay from completion avoids overlap and catch-up bursts after slow rounds.
            tokio::select! {
                _ = tokio::time::sleep(worker.config.round_interval.0) => {},
                signal = tokio::signal::ctrl_c() => { signal?; return Ok(()); }
            }
        }
    })
}

struct Worker {
    config: Config,
    pd: Arc<dyn PdClient>,
    dfs: Arc<dyn Dfs>,
    state: State,
    state_path: PathBuf,
    backups: RetainedRootCollector,
    _lock: File,
}

impl Worker {
    async fn round(&mut self, delete: bool) -> Result<()> {
        let started = Utc::now();
        if let Some(last) = self.state.last_completed_at {
            ensure!(
                started - last >= chrono::Duration::from_std(self.config.round_interval.0)?,
                "next GC round is not due yet"
            );
        }
        let round_id = uuid::Uuid::new_v4().to_string();
        let stores = get_all_stores_except_tiflash_async(self.pd.as_ref(), true).await?;
        ensure!(
            !stores.is_empty(),
            "PD returned no CSE stores; refusing an empty root set"
        );
        let topology = store_topology(&stores);
        let collected_at = Instant::now();
        let roots: Vec<HashSet<u64>> = stream::iter(stores)
            .map(|store| {
                let security = self.pd.get_security_mgr().clone();
                async move { collect_store_roots(store, security).await }
            })
            .buffer_unordered(self.config.concurrency)
            .try_collect()
            .await?;
        // Preserve the existing collector's bound on cross-store peer movement.
        ensure!(
            collected_at.elapsed() < Duration::from_secs(30),
            "store root collection exceeded 30 seconds"
        );
        let live: HashSet<u64> = roots.into_iter().flatten().collect();
        let durable = self
            .backups
            .collect(
                self.dfs.as_ref(),
                self.state.scope.cluster_id,
                NonZeroUsize::new(self.config.concurrency).unwrap(),
            )
            .await?;
        let durable_keys: HashSet<&str> = durable
            .iter()
            .filter(|root| root.bucket == self.state.scope.bucket)
            .map(|root| root.key.as_str())
            .collect();
        let old_before = started - chrono::Duration::from_std(self.config.min_object_age.0)?;
        let mut absent = BTreeMap::new();
        let mut scanned = 0u64;
        let mut cursor = String::new();
        loop {
            let (objects, truncated, next) = self.dfs.list(&cursor, None, None).await?;
            ensure!(
                !truncated || next.is_some(),
                "truncated DFS listing has no continuation"
            );
            for listed in objects {
                scanned += 1;
                let Some((id, FileType::Sst)) = try_parse_sst_file_id(&listed.key) else {
                    continue;
                };
                // A filename match is insufficient: never sweep packed/task copies or
                // another namespace with the same numeric ID.
                if listed.key != self.dfs.file_key(id, FileType::Sst)
                    || live.contains(&id)
                    || durable_keys.contains(listed.key.as_str())
                {
                    continue;
                }
                let modified: DateTime<Utc> = DateTime::parse_from_rfc3339(&listed.last_modified)
                    .with_context(|| format!("invalid modification time for {}", listed.key))?
                    .into();
                if modified > old_before {
                    continue;
                }
                ensure!(
                    !listed.etag.is_empty(),
                    "DFS listing omitted ETag for {}",
                    listed.key
                );
                let object = Object {
                    etag: listed.etag,
                    modified,
                    size: listed.size,
                };
                ensure!(
                    absent.insert(listed.key, object).is_none(),
                    "DFS listing repeated an object"
                );
            }
            match next {
                Some(next) => {
                    ensure!(next > cursor, "DFS listing cursor did not advance");
                    cursor = next;
                }
                None => break,
            }
        }
        let current = get_all_stores_except_tiflash_async(self.pd.as_ref(), true).await?;
        ensure!(
            topology == store_topology(&current),
            "PD store membership changed during GC round"
        );
        let (next, ready) = self.state.complete_round(
            round_id.clone(),
            started,
            absent,
            chrono::Duration::from_std(self.config.round_interval.0)?,
            chrono::Duration::from_std(self.config.zero_ref_grace.0)?,
        )?;
        next.save(&self.state_path)?;
        self.state = next;
        let mut deleted = 0usize;
        let mut failed = 0usize;
        if delete {
            let dfs = &self.dfs;
            let candidates = &self.state.candidates;
            let mut requests = stream::iter(ready.iter())
                .map(|key| async move {
                    let result = dfs
                        .delete_object_if_match(key.clone(), candidates[key].object.etag.clone())
                        .await;
                    (key, result)
                })
                .buffer_unordered(self.config.concurrency);
            while let Some((key, result)) = requests.next().await {
                match result {
                    Ok(true) => deleted += 1,
                    Ok(false) => warn!("DFS GC object changed; retained"; "key" => key),
                    Err(err) => {
                        failed += 1;
                        error!("DFS GC delete failed"; "key" => key, "error" => %err);
                    }
                }
            }
        }
        info!("DFS GC round complete"; "round_id" => round_id, "objects_scanned" => scanned,
            "live_file_ids" => live.len(), "backup_roots" => durable.len(),
            "candidates" => self.state.candidates.len(), "eligible" => ready.len(),
            "deleted" => deleted, "failed" => failed, "shadow" => !delete);
        ensure!(
            failed == 0,
            "{failed} conditional deletes failed; candidates retained for the next round"
        );
        Ok(())
    }
}

fn store_topology(stores: &[Store]) -> Vec<(u64, String, i32)> {
    let mut result: Vec<_> = stores
        .iter()
        .map(|s| (s.id, s.status_address.clone(), s.get_state() as i32))
        .collect();
    result.sort_unstable();
    result
}

async fn collect_store_roots(store: Store, security: Arc<SecurityManager>) -> Result<HashSet<u64>> {
    let id = store.id;
    let uri = security.build_uri(format!("{}/kvengine/files", store.status_address))?;
    let client = security.http_client(hyper::Client::builder())?;
    let response = client
        .get(uri)
        .await
        .with_context(|| format!("fetch roots from store {id}"))?;
    ensure!(
        response.status().is_success(),
        "store {id} returned {}",
        response.status()
    );
    if response
        .headers()
        .get("x-cse-dfs-gc-roots")
        .and_then(|v| v.to_str().ok())
        != Some("1")
    {
        bail!("store {id} does not report complete DFS GC roots; upgrade it before collecting");
    }
    let bytes = hyper::body::to_bytes(response.into_body()).await?;
    let roots: Vec<(u64, Vec<u64>)> =
        serde_json::from_slice(&bytes).with_context(|| format!("decode roots from store {id}"))?;
    Ok(roots.into_iter().flat_map(|(_, files)| files).collect())
}
