// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use core::cmp::Ordering;
use std::sync::Arc;

use bytes::{Buf, Bytes};
use clara_fts::{IndexReader, Query, ScoredResult};
use futures::{stream::FuturesUnordered, StreamExt};
use kvenginepb::FtsL2Info;
use ordered_float::OrderedFloat;
use tipb::FtsQueryInfo;
use tokio::task;

use super::fts_index::FtsItem;
use crate::table::{
    fts::{
        CommonPk, DedicatedFile, EDedicatedFile, EPackedFileLp, FtsLevels, IntPk, PackedFileLp,
        PkReader,
    },
    Error, Result,
};

#[derive(Debug)]
pub struct ScoreHeapItem {
    pub score: OrderedFloat<f32>,
    pub seq: usize,
    pub item: FtsItem,
}

impl PartialEq for ScoreHeapItem {
    fn eq(&self, other: &Self) -> bool {
        self.score == other.score && self.seq == other.seq
    }
}

impl Eq for ScoreHeapItem {}

impl Ord for ScoreHeapItem {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .score
            .cmp(&self.score)
            .then_with(|| other.seq.cmp(&self.seq))
    }
}

impl PartialOrd for ScoreHeapItem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

pub enum HandleBounds {
    Common {
        start: Option<Vec<u8>>,
        end: Option<Vec<u8>>,
    },
    Int {
        start: Option<i64>,
        end: Option<i64>,
    },
}

pub fn handle_in_range(bounds: &HandleBounds, handle: &[u8]) -> bool {
    match bounds {
        HandleBounds::Common { start, end } => {
            let ge_start = start.as_ref().map_or(true, |s| handle >= s.as_slice());
            let lt_end = end.as_ref().map_or(true, |e| handle < e.as_slice());
            ge_start && lt_end
        }
        HandleBounds::Int { start, end } => {
            let mut bytes = handle;
            let handle_int = bytes.get_i64_le();
            let ge_start = start.map_or(true, |s| handle_int >= s);
            let lt_end = end.map_or(true, |e| handle_int < e);
            ge_start && lt_end
        }
    }
}

#[derive(Clone)]
pub(crate) enum FtsPartition {
    LpInt(PackedFileLp<IntPk>),
    LpCommon(PackedFileLp<CommonPk>),
    DedInt(DedicatedFile<FtsL2Info, IntPk>),
    DedCommon(DedicatedFile<FtsL2Info, CommonPk>),
}

impl FtsPartition {
    async fn build_index_reader(&self) -> Result<Arc<IndexReader>> {
        match self {
            FtsPartition::LpInt(lp) => build_reader_from_bytes(lp.tantivy_index_data().clone()),
            FtsPartition::LpCommon(lp) => build_reader_from_bytes(lp.tantivy_index_data().clone()),
            FtsPartition::DedInt(file) => {
                let reader = file
                    .read_tantivy_index()
                    .await
                    .map_err(|e| Error::Other(e.to_string()))?;
                Ok(Arc::new(reader))
            }
            FtsPartition::DedCommon(file) => {
                let reader = file
                    .read_tantivy_index()
                    .await
                    .map_err(|e| Error::Other(e.to_string()))?;
                Ok(Arc::new(reader))
            }
        }
    }

    async fn doc_count(&self) -> Result<usize> {
        match self {
            FtsPartition::LpInt(lp) => Ok(lp.props().get_n_pk() as usize),
            FtsPartition::LpCommon(lp) => Ok(lp.props().get_n_pk() as usize),
            FtsPartition::DedInt(file) => file.total_pk().map_err(|e| Error::Other(e.to_string())),
            FtsPartition::DedCommon(file) => {
                file.total_pk().map_err(|e| Error::Other(e.to_string()))
            }
        }
    }

    async fn handle_at(&self, doc_id: usize) -> Bytes {
        match self {
            FtsPartition::LpInt(lp) => lp.get_handle_by_idx(doc_id),
            FtsPartition::LpCommon(lp) => lp.get_handle_by_idx(doc_id),
            FtsPartition::DedInt(file) => file.get_handle_by_idx(doc_id).await,
            FtsPartition::DedCommon(file) => file.get_handle_by_idx(doc_id).await,
        }
    }

    async fn version_at(&self, doc_id: usize) -> u64 {
        match self {
            FtsPartition::LpInt(lp) => lp.version_at(doc_id),
            FtsPartition::LpCommon(lp) => lp.version_at(doc_id),
            FtsPartition::DedInt(file) => file.version_at(doc_id).await,
            FtsPartition::DedCommon(file) => file.version_at(doc_id).await,
        }
    }

    async fn is_deleted_at(&self, doc_id: usize) -> u8 {
        match self {
            FtsPartition::LpInt(lp) => lp.is_deleted_at(doc_id),
            FtsPartition::LpCommon(lp) => lp.is_deleted_at(doc_id),
            FtsPartition::DedInt(file) => file.is_deleted_at(doc_id).await,
            FtsPartition::DedCommon(file) => file.is_deleted_at(doc_id).await,
        }
    }

    #[allow(dead_code)]
    fn is_common_handle(&self) -> bool {
        matches!(self, FtsPartition::LpCommon(_) | FtsPartition::DedCommon(_))
    }

    pub(crate) async fn has_newer_version(
        &self,
        handle: &[u8],
        ver: u64,
        read_ts: u64,
    ) -> Result<bool> {
        match self {
            FtsPartition::LpInt(lp) => lp
                .has_newer_version(handle, ver, read_ts)
                .await
                .map_err(|e| Error::Other(e.to_string())),
            FtsPartition::LpCommon(lp) => lp
                .has_newer_version(handle, ver, read_ts)
                .await
                .map_err(|e| Error::Other(e.to_string())),
            FtsPartition::DedInt(file) => file
                .has_newer_version(handle, ver, read_ts)
                .await
                .map_err(|e| Error::Other(e.to_string())),
            FtsPartition::DedCommon(file) => file
                .has_newer_version(handle, ver, read_ts)
                .await
                .map_err(|e| Error::Other(e.to_string())),
        }
    }
}

impl From<EPackedFileLp> for FtsPartition {
    fn from(lp: EPackedFileLp) -> Self {
        match lp {
            EPackedFileLp::Int(inner) => FtsPartition::LpInt(inner),
            EPackedFileLp::Common(inner) => FtsPartition::LpCommon(inner),
        }
    }
}

impl From<EDedicatedFile<FtsL2Info>> for FtsPartition {
    fn from(file: EDedicatedFile<FtsL2Info>) -> Self {
        match file {
            EDedicatedFile::Int(inner) => FtsPartition::DedInt(inner),
            EDedicatedFile::Common(inner) => FtsPartition::DedCommon(inner),
        }
    }
}

#[derive(Clone)]
pub(crate) struct FtsSearchTask {
    pub(crate) partition: FtsPartition,
    pub(crate) level: u8,
    pub(crate) file_idx: u32,
}

pub(crate) struct FtsSearchPlan {
    pub l0: Vec<FtsSearchTask>,
    pub l1: Vec<FtsSearchTask>,
    pub l2: Vec<FtsSearchTask>,
}

pub(crate) struct SearchCtx {
    pub query_info: Arc<FtsQueryInfo>,
    pub read_ts: u64,
}

impl SearchCtx {
    pub fn new(query_info: Arc<FtsQueryInfo>, read_ts: u64) -> Self {
        Self {
            query_info,
            read_ts,
        }
    }
}

pub(crate) async fn build_tasks(levels: &FtsLevels, lp_key: &[u8]) -> Result<FtsSearchPlan> {
    let l0_partitions = collect_l0_partitions(levels, lp_key).await?;
    let l0_tasks = build_l0_tasks(&l0_partitions);

    let l1_tasks = collect_l1_partitions(levels, lp_key)
        .await?
        .into_iter()
        .map(|(partition, idx)| FtsSearchTask {
            partition,
            level: 1,
            file_idx: idx as u32,
        })
        .collect();

    let l2_tasks = find_l2_partition(levels, lp_key)
        .map(|(partition, idx)| FtsSearchTask {
            partition,
            level: 2,
            file_idx: idx as u32,
        })
        .into_iter()
        .collect();

    Ok(FtsSearchPlan {
        l0: l0_tasks,
        l1: l1_tasks,
        l2: l2_tasks,
    })
}

pub(crate) async fn run_tasks(tasks: Vec<FtsSearchTask>, ctx: &SearchCtx) -> Result<Vec<FtsItem>> {
    if tasks.len() == 0 {
        return Ok(Vec::new());
    }
    let mut futs = FuturesUnordered::new();
    for task in tasks {
        let query_info = ctx.query_info.clone();
        let read_ts = ctx.read_ts;
        futs.push(async move {
            let reader = task.partition.build_index_reader().await?;
            let scored = search_partition(reader, query_info).await?;
            if scored.is_empty() {
                return Ok(Vec::new());
            }
            extract_items_from_partition(
                &task.partition,
                scored,
                read_ts,
                task.level,
                task.file_idx,
            )
            .await
        });
    }

    let mut results = Vec::new();
    while let Some(res) = futs.next().await {
        let mut items = res?;
        results.append(&mut items);
    }
    Ok(results)
}

async fn search_partition(
    reader: Arc<IndexReader>,
    query_info: Arc<FtsQueryInfo>,
) -> Result<Vec<ScoredResult>> {
    let scored = task::spawn_blocking(move || {
        let query = Query::new((*query_info).clone()).map_err(|e| Error::Other(e.to_string()))?;
        let mut scored = Vec::new();
        reader
            .search(&query, &mut scored)
            .map_err(|e| Error::Other(e.to_string()))?;
        Ok::<_, Error>(scored)
    })
    .await
    .map_err(|e| Error::Other(format!("spawn_blocking panicked: {e}")))??;

    Ok(scored)
}

async fn extract_items_from_partition(
    partition: &FtsPartition,
    scored: Vec<ScoredResult>,
    read_ts: u64,
    level: u8,
    file_idx: u32,
) -> Result<Vec<FtsItem>> {
    if scored.is_empty() {
        return Ok(Vec::new());
    }

    let total = partition.doc_count().await?;
    let mut items = Vec::with_capacity(scored.len());
    for scored_item in scored {
        let doc_id = scored_item.doc_id as usize;
        if doc_id >= total {
            continue;
        }

        let handle_bytes = partition.handle_at(doc_id).await;

        let version = partition.version_at(doc_id).await;
        if version > read_ts {
            continue;
        }

        if partition.is_deleted_at(doc_id).await != 0 {
            continue;
        }

        items.push(FtsItem {
            handle: handle_bytes.to_vec(),
            version,
            score: scored_item.score,
            level,
            idx: file_idx,
        });
    }

    Ok(items)
}

async fn collect_l0_partitions(
    levels: &FtsLevels,
    lp_key: &[u8],
) -> Result<Vec<(FtsPartition, usize)>> {
    let mut partitions = Vec::new();
    for (idx, file) in levels.l0().iter().enumerate() {
        let lp = file
            .get_logical_partition(lp_key)
            .await
            .map_err(|e| Error::Other(e.to_string()))?;
        if let Some(lp) = lp {
            partitions.push((FtsPartition::from(lp), idx));
        }
    }
    Ok(partitions)
}

async fn collect_l1_partitions(
    levels: &FtsLevels,
    lp_key: &[u8],
) -> Result<Vec<(FtsPartition, usize)>> {
    let mut partitions = Vec::new();
    for (idx, file) in levels.l1().iter().enumerate() {
        let smallest = file.info().get_smallest_lp_key();
        let largest = file.info().get_largest_lp_key();
        if lp_key < smallest || lp_key > largest {
            continue;
        }

        if let Some(lp) = file
            .get_logical_partition(lp_key)
            .await
            .map_err(|e| Error::Other(e.to_string()))?
        {
            partitions.push((FtsPartition::from(lp), idx));
        }
    }
    Ok(partitions)
}

fn find_l2_partition(levels: &FtsLevels, lp_key: &[u8]) -> Option<(FtsPartition, usize)> {
    levels.l2().get(lp_key).and_then(|files| {
        files
            .iter()
            .enumerate()
            .next()
            .map(|(idx, file)| (FtsPartition::from((**file).clone()), idx))
    })
}

fn build_l0_tasks(l0_partitions: &[(FtsPartition, usize)]) -> Vec<FtsSearchTask> {
    l0_partitions
        .iter()
        .map(|(partition, idx)| FtsSearchTask {
            partition: partition.clone(),
            level: 0,
            file_idx: *idx as u32,
        })
        .collect()
}

fn build_reader_from_bytes(bytes: Bytes) -> Result<Arc<IndexReader>> {
    let reader = IndexReader::new_bytes(bytes).map_err(|e| Error::Other(e.to_string()))?;
    Ok(Arc::new(reader))
}
