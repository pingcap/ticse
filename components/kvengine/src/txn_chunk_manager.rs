// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    default::Default,
    fs, io,
    ops::Deref,
    path::PathBuf,
    sync::{Arc, RwLock},
};

use bytes::{Buf, Bytes};
use dashmap::DashMap;
use regex::Regex;
use tikv_util::HandyRwLock;

use crate::{dfs::Dfs, table::txn_file::TxnChunkId};

#[derive(Clone)]
pub struct TxnChunkManager {
    core: Arc<TxnChunkManagerCore>,
}

impl TxnChunkManager {
    pub fn new(local_path: PathBuf, dfs: Arc<dyn Dfs>) -> Self {
        let manager = Self {
            core: Arc::new(TxnChunkManagerCore {
                local_path,
                dfs,
                txn_chunks: DashMap::new(),
            }),
        };
        manager.init().unwrap();
        manager
    }
}

impl Deref for TxnChunkManager {
    type Target = TxnChunkManagerCore;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

pub struct TxnChunkManagerCore {
    local_path: PathBuf,
    dfs: Arc<dyn Dfs>,
    txn_chunks: DashMap<TxnChunkId, Arc<TxnChunkEntry>>,
}

#[derive(Hash, PartialEq, Eq)]
pub struct RegionTxnChunksKey {
    region_id: u64,
    region_ver: u64,
    start_ts: u64,
}

impl RegionTxnChunksKey {
    pub fn new(region_id: u64, region_ver: u64, start_ts: u64) -> Self {
        Self {
            region_id,
            region_ver,
            start_ts,
        }
    }
}

struct TxnChunkEntry {
    chunk_data: RwLock<Option<Bytes>>,
}

impl Default for TxnChunkEntry {
    fn default() -> Self {
        Self {
            chunk_data: RwLock::new(None),
        }
    }
}

impl TxnChunkManagerCore {
    fn init(&self) -> io::Result<()> {
        if !self.local_path.exists() {
            fs::create_dir_all(&self.local_path)?;
        }
        if self.local_path.is_dir() {
            let read_dir = fs::read_dir(&self.local_path)?;
            for entry in read_dir.flatten() {
                let file_name = entry.file_name();
                if let Some(txn_file_id) = parse_txn_chunk_id(file_name.to_str().unwrap()) {
                    let data = fs::read(entry.path())?;
                    let files_entry = self.txn_chunks.entry(txn_file_id).or_default().clone();
                    let mut guard = files_entry.chunk_data.wl();
                    *guard = Some(data.into())
                }
            }
        }
        Ok(())
    }

    pub fn prepare(&self, txn_chunk_id: TxnChunkId) -> Result<(), String> {
        let entry = self.txn_chunks.entry(txn_chunk_id).or_default().clone();
        let mut guard = entry.chunk_data.write().unwrap();
        if guard.is_some() {
            return Ok(());
        }
        let local_file = self.local_file_path(txn_chunk_id);
        if !local_file.exists() {
            let file_name = txn_chunk_id.to_string();
            let runtime = self.dfs.get_runtime();
            let file_data = runtime
                .block_on(self.dfs.read_txn_chunk(txn_chunk_id))
                .map_err(|e| e.to_string())?;
            let txn_file_tmp_path = self.local_path.join(format!("{}.tmp", file_name));
            fs::write(&txn_file_tmp_path, file_data.chunk()).unwrap();
            fs::rename(&txn_file_tmp_path, self.local_file_path(txn_chunk_id)).unwrap();
            *guard = Some(file_data);
        } else {
            let file_data = fs::read(local_file).unwrap();
            *guard = Some(file_data.into());
        }
        Ok(())
    }

    pub fn get(&self, txn_chunk_id: TxnChunkId) -> Option<Bytes> {
        let entry = self.txn_chunks.get(&txn_chunk_id).unwrap().clone();
        let guard = entry.chunk_data.rl();
        guard.clone()
    }

    #[allow(unused)]
    pub fn remove(&self, txn_chunk_id: TxnChunkId) -> bool {
        let _ = fs::remove_file(self.local_file_path(txn_chunk_id));
        self.txn_chunks.remove(&txn_chunk_id).is_some()
    }

    fn local_file_path(&self, txn_chunk_id: TxnChunkId) -> PathBuf {
        self.local_path.join(txn_chunk_id.to_string())
    }
}

pub fn parse_txn_chunk_id(txn_chunk_name: &str) -> Option<TxnChunkId> {
    lazy_static::lazy_static! {
        static ref RE: Regex = Regex::new(r"([0-9a-fA-F]{16})_([0-9a-fA-F]{8})\.txn$").unwrap();
    }
    let caps = RE.captures(txn_chunk_name)?;
    let start_ts = u64::from_str_radix(&caps[1], 16).unwrap();
    let chunk_id = u32::from_str_radix(&caps[2], 16).unwrap();
    Some(TxnChunkId::new(start_ts, chunk_id))
}
