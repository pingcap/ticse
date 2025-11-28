// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{sync::Arc, time::Duration};

use kvenginepb as pb;
use kvproto::{metapb, metapb::PeerRole};
use pd_client::PdClient;
use tikv_util::{
    box_try,
    config::{ReadableDuration, ReadableSize},
    time::Limiter,
};

use crate::{
    error::Result,
    tikv::{FileWithId, StoresFiles},
};

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct RateLimitConfig {
    pub enable: bool,
    pub max_throughput: ReadableSize,
    pub store_cache_ttl: ReadableDuration,
    pub store_req_timeout: ReadableDuration,
}

impl Default for RateLimitConfig {
    fn default() -> Self {
        Self {
            enable: true,
            max_throughput: ReadableSize::mb(500), // 500 MB/s
            store_cache_ttl: ReadableDuration::minutes(1),
            store_req_timeout: ReadableDuration::secs(15),
        }
    }
}

pub struct ThroughputLimiter {
    limiter: Limiter,
    stores_files: StoresFiles,
}

impl ThroughputLimiter {
    pub fn new(
        config: &RateLimitConfig,
        pd_client: Arc<dyn PdClient>,
        runtime: tokio::runtime::Handle,
    ) -> Result<Self> {
        let limiter = <Limiter>::builder(config.max_throughput.0 as f64)
            .refill(Duration::from_millis(1))
            .build();
        let stores_files = box_try!(StoresFiles::new(
            config.store_cache_ttl.0,
            config.store_req_timeout.0,
            pd_client,
            runtime,
        ));
        Ok(Self {
            limiter,
            stores_files,
        })
    }

    async fn estimate_snapshot_data_size(
        &self,
        cs: &pb::ChangeSet,
        region: &metapb::Region,
    ) -> Result<u64> {
        if !cs.has_snapshot() {
            debug_assert!(false);
            return Ok(0);
        }

        let mut files: Vec<FileWithSize> = vec![];
        let snap = cs.get_snapshot();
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

    pub async fn consume_snapshot(
        &self,
        cs: &pb::ChangeSet,
        region: &metapb::Region,
    ) -> Result<u64 /* snapshot_size */> {
        let snapshot_size = self.estimate_snapshot_data_size(cs, region).await?;
        self.limiter.consume(snapshot_size as usize).await;
        Ok(snapshot_size)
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

/// Used to estimate table file size based on meta offset.
///
/// The typical table file of 16MB has meta size about 360KB.
///
/// 16MB / (16MB - 360KB) = 1.022
const TABLE_SIZE_MULTIPLIER: f64 = 1.022;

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
