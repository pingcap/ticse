// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{sync::Arc, time::Duration};

use kvengine::{get_shard_property, STORAGE_CLASS_KEY};
use kvenginepb as pb;
use kvproto::{metapb, metapb::PeerRole};
use pd_client::PdClient;
use schema::schema::StorageClassSpec;
use tikv_util::{
    box_try,
    config::{ReadableDuration, ReadableSize},
    info,
    time::Limiter,
};

use crate::{
    error::Result,
    tikv::{FileWithId, StoresFiles},
};

const REPLICAS_NUM: u64 = 3;

/// The average table file of 16MB has meta size about 360KB.
const AVG_TABLE_META_SIZE: u64 = 360 * 1024; // 360KB

/// Used to estimate table file size based on meta offset.
///
/// 16MB / (16MB - 360KB) = 1.022
const TABLE_SIZE_MULTIPLIER: f64 = 1.022;

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct RateLimitConfig {
    pub enable: bool,
    pub max_throughput: ReadableSize,
    /// Whether to request store files to get more accurate estimation.
    pub req_store_files: bool,
    pub req_store_timeout: ReadableDuration,
    pub store_cache_ttl: ReadableDuration,
}

impl Default for RateLimitConfig {
    fn default() -> Self {
        Self {
            enable: false,
            max_throughput: ReadableSize::mb(500), // 500 MB/s
            req_store_files: false,                // TODO: enable after TiKV supports it.
            req_store_timeout: ReadableDuration::secs(15),
            store_cache_ttl: ReadableDuration::minutes(1),
        }
    }
}

pub struct ThroughputLimiter {
    limiter: Limiter,
    req_store_files: bool,
    stores_files: StoresFiles,
}

impl ThroughputLimiter {
    pub fn new(
        config: &RateLimitConfig,
        pd_client: Arc<dyn PdClient>,
        runtime: tokio::runtime::Handle,
    ) -> Result<Self> {
        info!(
            "create throughput limiter: {} MiB/sec",
            config.max_throughput.as_mb_f64()
        );
        let limiter = <Limiter>::builder(config.max_throughput.0 as f64)
            .refill(Duration::from_millis(1))
            .build();
        let stores_files = box_try!(StoresFiles::new(
            config.store_cache_ttl.0,
            config.req_store_timeout.0,
            pd_client,
            runtime,
        ));
        Ok(Self {
            limiter,
            req_store_files: config.req_store_files,
            stores_files,
        })
    }

    pub async fn estimate_snapshot_size(
        &self,
        cs: &pb::ChangeSet,
        region: &metapb::Region,
    ) -> Result<u64> {
        if !cs.has_restore_shard() {
            debug_assert!(false);
            return Ok(0);
        }

        let snap = cs.get_restore_shard();

        let sc_spec = StorageClassSpec::unmarshal(
            get_shard_property(STORAGE_CLASS_KEY, snap.get_properties()).as_deref(),
        );
        if sc_spec.must_be_ia() {
            let data_size = Self::estimate_snapshot_data_size_for_ia(snap);
            return Ok(data_size);
        }

        let mut files: Vec<FileWithSize> = vec![];
        files.extend(
            snap.get_l0_creates()
                .iter()
                .map(|l0| FileWithSize::from(l0)),
        );
        files.extend(
            snap.get_table_creates()
                .iter()
                .map(|tb| FileWithSize::from(tb)),
        );
        files.extend(
            snap.get_blob_creates()
                .iter()
                .map(|blob| FileWithSize::from(blob)),
        );

        if !self.req_store_files {
            let snap_size = files.iter().map(|f| f.size).sum::<u64>();
            return Ok(snap_size * REPLICAS_NUM);
        }

        let stores = region
            .get_peers()
            .iter()
            .filter_map(|p| (p.role == PeerRole::Voter).then_some(p.store_id))
            .collect::<Vec<u64>>();

        let nonexisted_files_on_stores = box_try!(
            self.stores_files
                .get_sst_files_nonexisted_on_stores(files, stores)
                .await
        );
        let total_size = nonexisted_files_on_stores
            .into_iter()
            .flat_map(|(_, fs)| fs)
            .map(|f| f.size)
            .sum::<u64>();
        Ok(total_size)
    }

    fn estimate_snapshot_data_size_for_ia(snap: &pb::Snapshot) -> u64 {
        let mut snap_size = 0;

        snap_size += snap
            .get_l0_creates()
            .iter()
            .map(|l0| l0.size as u64)
            .sum::<u64>();
        // Consider only meta size of IA tables.
        snap_size += snap.get_table_creates().len() as u64 * AVG_TABLE_META_SIZE;
        snap_size += snap
            .get_blob_creates()
            .iter()
            .map(|blob| blob.meta_offset as u64)
            .sum::<u64>();

        snap_size * REPLICAS_NUM
    }

    pub async fn consume_snapshot_size(&self, snapshot_size: u64) {
        self.limiter.consume(snapshot_size as usize).await;
    }

    pub fn unconsume(&self, snapshot_size: u64) {
        self.limiter.unconsume(snapshot_size as usize);
    }
}

#[derive(Clone, Copy, Debug)]
struct FileWithSize {
    id: u64,
    size: u64,
}

impl FileWithId for FileWithSize {
    fn file_id(&self) -> u64 {
        self.id
    }
}

impl From<&pb::L0Create> for FileWithSize {
    fn from(l0: &pb::L0Create) -> Self {
        Self {
            id: l0.id,
            size: l0.size as u64,
        }
    }
}

impl From<&pb::TableCreate> for FileWithSize {
    fn from(table: &pb::TableCreate) -> Self {
        Self {
            id: table.id,
            size: (table.meta_offset as f64 * TABLE_SIZE_MULTIPLIER) as u64,
        }
    }
}

// TODO: estimate blob file size more accurately if needed.
impl From<&pb::BlobCreate> for FileWithSize {
    fn from(blob: &pb::BlobCreate) -> Self {
        Self {
            id: blob.id,
            size: blob.meta_offset as u64,
        }
    }
}
