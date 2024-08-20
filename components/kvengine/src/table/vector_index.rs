// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::HashSet, ops::Deref, sync::Arc};

use bytes::{Buf, BufMut, Bytes};
use usearch::IndexOptions;

use crate::{
    table,
    table::{columnar::Block, file::File, Error::Other},
};

const CONNECTIVITY: usize = 16;
const EXPANSION_ADD: usize = 128;
const EXPANSION_SEARCH: usize = 64;

const QUANTIZATION: usearch::ScalarKind = usearch::ScalarKind::F32;

#[derive(Clone)]
pub struct VectorIndex {
    pub table_id: i64,
    pub index_id: i64,
    pub(crate) files: Vec<VectorIndexFile>,
}

impl VectorIndex {
    pub(crate) fn new(table_id: i64, index_id: i64) -> VectorIndex {
        VectorIndex {
            table_id,
            index_id,
            files: vec![],
        }
    }

    pub(crate) fn sort(&mut self) {
        self.files
            .sort_by(|a, b| b.snap_version().cmp(&a.snap_version()));
    }

    pub fn snap_version(&self) -> u64 {
        self.files[0].snap_version
    }

    pub fn search(
        &self,
        target: &[f32],
        count: usize,
        start_ts: u64,
    ) -> table::Result<Vec<VectorItem>> {
        let mut results = vec![];
        let mut handles_dedup = HashSet::new();
        for file in &self.files {
            let items = file.search(target, count, start_ts)?;
            for item in items {
                if handles_dedup.contains(&item.handle) {
                    continue;
                }
                handles_dedup.insert(item.handle);
                results.push(item);
            }
        }
        results.sort_by(|a, b| a.distance.partial_cmp(&b.distance).unwrap());
        Ok(results)
    }
}

#[derive(Clone)]
pub struct VectorIndexFile {
    core: Arc<VectorIndexFileCore>,
}

impl VectorIndexFile {
    pub fn file_id(&self) -> u64 {
        self.core.file_id
    }

    pub fn file_size(&self) -> u64 {
        self.core.data.len() as u64
    }

    pub(crate) fn snap_version(&self) -> u64 {
        self.core.snap_version
    }
}

impl Deref for VectorIndexFile {
    type Target = VectorIndexFileCore;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

pub struct VectorIndexFileCore {
    file_id: u64,
    snap_version: u64,
    _inner_lower_bound: Vec<u8>,
    _inner_upper_bound: Vec<u8>,
    int_handles: Bytes,
    versions: Bytes,
    data: Bytes,
    index: usearch::Index,
}

unsafe impl Send for VectorIndexFileCore {}
unsafe impl Sync for VectorIndexFileCore {}

impl VectorIndexFile {
    pub fn new(
        snap_version: u64,
        _inner_lower_bound: Vec<u8>,
        _inner_upper_bound: Vec<u8>,
        file: Arc<dyn File>,
    ) -> Self {
        let mut opts = new_index_opts();
        let data = file.read(0, file.size() as usize).unwrap();
        let num_entries = (&data[..4]).get_u32_le() as usize;
        opts.metric.repr = (&data[4..8]).get_i32_le();
        let mut offset = 8;
        let length = num_entries * 8;
        let int_handles = data.slice(offset..offset + length);
        offset += length;
        let versions = data.slice(offset..offset + length);
        offset += length;
        let index = usearch::Index::new(&opts).unwrap();
        index.load_from_buffer(&data[offset..]).unwrap();
        VectorIndexFile {
            core: Arc::new(VectorIndexFileCore {
                file_id: file.id(),
                snap_version,
                _inner_lower_bound,
                _inner_upper_bound,
                int_handles,
                versions,
                data,
                index,
            }),
        }
    }

    pub fn search(
        &self,
        target: &[f32],
        count: usize,
        start_ts: u64,
    ) -> table::Result<Vec<VectorItem>> {
        let int_handles: &[i64] = bytemuck::cast_slice(self.int_handles.chunk());
        let versions: &[u64] = bytemuck::cast_slice(self.versions.chunk());
        let mut results = vec![];
        let matches = self
            .index
            .filtered_search(target, count, |key| {
                let handle = int_handles[key as usize];
                let version = versions[key as usize];
                if version > start_ts {
                    return false;
                }
                if key > 0 {
                    let prev_off = (key - 1) as usize;
                    let prev_handle = int_handles[prev_off];
                    if prev_handle == handle {
                        let prev_version = versions[prev_off];
                        debug_assert!(prev_version > version);
                        if prev_version > start_ts {
                            return false;
                        }
                    }
                }
                true
            })
            .map_err(|e| Other(e.to_string()))?;
        for i in 0..matches.keys.len() {
            let handle = (&self.int_handles[i * 8..]).get_i64_le();
            let version = (&self.versions[i * 8..]).get_u64_le();
            let mut value = vec![0f32; self.index.dimensions()];
            self.index
                .get(matches.keys[i], &mut value)
                .map_err(|e| Other(e.to_string()))?;
            let item = VectorItem {
                handle,
                version,
                distance: matches.distances[i],
                value,
            };
            results.push(item);
        }
        Ok(results)
    }
}

pub struct VectorItem {
    pub handle: i64,
    pub version: u64,
    pub distance: f32,
    pub value: Vec<f32>,
}

pub struct VectorIndexBuilder {
    opts: IndexOptions,
    offset: u64,
    index: usearch::Index,
    int_handles: Vec<i64>,
    versions: Vec<i64>,
}

impl VectorIndexBuilder {
    pub fn new(dimension: usize, metric: &str) -> table::Result<Self> {
        let mut opts = new_index_opts();
        opts.dimensions = dimension;
        opts.metric = match metric {
            "l2" => usearch::MetricKind::L2sq,
            "cosine" => usearch::MetricKind::Cos,
            _ => usearch::MetricKind::Cos,
        };
        let index = usearch::Index::new(&opts).map_err(|e| Other(e.to_string()))?;
        Ok(VectorIndexBuilder {
            opts,
            offset: 0,
            index,
            int_handles: vec![],
            versions: vec![],
        })
    }

    pub fn add_block(&mut self, block: &Block, vec_col_off: usize) -> table::Result<()> {
        let vec_column = &block.get_columns()[vec_col_off];
        self.index
            .reserve(self.index.size() + vec_column.length())
            .unwrap();
        for i in 0..vec_column.length() {
            let handle = block.handles.get_int_handle_value(i);
            let version = block.versions.get_version(i);
            if let Some(vec_val) = vec_column.get_value(i) {
                let vec_f32: &[f32] = bytemuck::cast_slice(&vec_val[4..]);
                self.index
                    .add(self.offset, vec_f32)
                    .map_err(|e| Other(e.to_string()))?;
                self.int_handles.push(handle);
                self.versions.push(version as i64);
                self.offset += 1;
            }
        }
        Ok(())
    }

    pub fn build(&mut self) -> table::Result<Vec<u8>> {
        let entry_count = self.offset as usize;
        let handles_size = entry_count * 8;
        let versions_size = entry_count * 8;
        let index_size = self.index.serialized_length();
        let mut buf = Vec::with_capacity(8 + handles_size + versions_size + index_size);
        buf.put_u32_le(entry_count as u32);
        buf.put_i32_le(self.opts.metric.repr);
        buf.extend_from_slice(bytemuck::cast_slice(&self.int_handles));
        buf.extend_from_slice(bytemuck::cast_slice(&self.versions));
        let offset = buf.len();
        buf.resize(offset + index_size, 0);
        let idx_buf = &mut buf[offset..];
        self.index
            .save_to_buffer(idx_buf)
            .map_err(|e| Other(e.to_string()))?;
        Ok(buf)
    }
}

fn new_index_opts() -> IndexOptions {
    let mut opts = IndexOptions::default();
    opts.connectivity = CONNECTIVITY;
    opts.expansion_add = EXPANSION_ADD;
    opts.expansion_search = EXPANSION_SEARCH;
    opts.quantization = QUANTIZATION;
    opts
}
