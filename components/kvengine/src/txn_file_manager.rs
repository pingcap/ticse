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

use crate::{dfs::Dfs, table::txn_file::TxnFileId};

#[derive(Clone)]
pub struct TxnFileManager {
    core: Arc<TxnFileManagerCore>,
}

impl TxnFileManager {
    pub fn new(local_path: PathBuf, dfs: Arc<dyn Dfs>) -> Self {
        let manager = Self {
            core: Arc::new(TxnFileManagerCore {
                local_path,
                dfs,
                files: DashMap::new(),
                txn_file_chunks: DashMap::new(),
            }),
        };
        manager.init().unwrap();
        manager
    }
}

impl Deref for TxnFileManager {
    type Target = TxnFileManagerCore;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

pub struct TxnFileManagerCore {
    local_path: PathBuf,
    dfs: Arc<dyn Dfs>,
    files: DashMap<TxnFileId, Arc<TxnFileEntry>>,
    txn_file_chunks: DashMap<RegionTxnChunksKey, Vec<u32>>,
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

struct TxnFileEntry {
    file_data: RwLock<Option<Bytes>>,
}

impl Default for TxnFileEntry {
    fn default() -> Self {
        Self {
            file_data: RwLock::new(None),
        }
    }
}

impl TxnFileManagerCore {
    fn init(&self) -> io::Result<()> {
        if !self.local_path.exists() {
            fs::create_dir_all(&self.local_path)?;
        }
        if self.local_path.is_dir() {
            let read_dir = fs::read_dir(&self.local_path)?;
            for entry in read_dir.flatten() {
                let file_name = entry.file_name();
                if let Some(txn_file_id) = parse_txn_file_id(file_name.to_str().unwrap()) {
                    let data = fs::read(entry.path())?;
                    let files_entry = self.files.entry(txn_file_id).or_default().clone();
                    let mut guard = files_entry.file_data.wl();
                    *guard = Some(data.into())
                }
            }
        }
        Ok(())
    }

    pub fn prepare(&self, txn_file_id: TxnFileId) -> Result<(), String> {
        let entry = self.files.entry(txn_file_id).or_default().clone();
        let mut guard = entry.file_data.write().unwrap();
        if guard.is_some() {
            return Ok(());
        }
        let local_file = self.local_file_path(txn_file_id);
        if !local_file.exists() {
            let file_name = txn_file_id.to_string();
            let runtime = self.dfs.get_runtime();
            let file_data = runtime
                .block_on(self.dfs.read_txn_file(txn_file_id))
                .map_err(|e| e.to_string())?;
            let txn_file_tmp_path = self.local_path.join(format!("{}.tmp", file_name));
            fs::write(&txn_file_tmp_path, file_data.chunk()).unwrap();
            fs::rename(&txn_file_tmp_path, self.local_file_path(txn_file_id)).unwrap();
            *guard = Some(file_data);
        } else {
            let file_data = fs::read(local_file).unwrap();
            *guard = Some(file_data.into());
        }
        Ok(())
    }

    pub fn get(&self, txn_file_id: TxnFileId) -> Option<Bytes> {
        let entry = self.files.get(&txn_file_id).unwrap().clone();
        let guard = entry.file_data.rl();
        guard.clone()
    }

    pub fn set_region_txn_chunks(&self, key: RegionTxnChunksKey, chunk_ids: Vec<u32>) {
        self.txn_file_chunks.insert(key, chunk_ids);
    }

    pub fn get_region_txn_chunks(&self, key: RegionTxnChunksKey) -> Vec<u32> {
        if let Some(chunk_ids) = self.txn_file_chunks.get(&key) {
            return chunk_ids.value().clone();
        }
        panic!("chunk_ids not found")
    }

    #[allow(unused)]
    pub fn remove(&self, txn_file_id: TxnFileId) -> bool {
        let _ = fs::remove_file(self.local_file_path(txn_file_id));
        self.files.remove(&txn_file_id).is_some()
    }

    fn local_file_path(&self, txn_file_id: TxnFileId) -> PathBuf {
        self.local_path.join(txn_file_id.to_string())
    }
}

pub fn parse_txn_file_id(txn_file_name: &str) -> Option<TxnFileId> {
    lazy_static::lazy_static! {
        static ref RE: Regex = Regex::new(r"([0-9a-fA-F]{16})_([0-9a-fA-F]{8})\.txn$").unwrap();
    }
    let caps = RE.captures(txn_file_name)?;
    let start_ts = u64::from_str_radix(&caps[1], 16).unwrap();
    let chunk_id = u32::from_str_radix(&caps[2], 16).unwrap();
    Some(TxnFileId::new(start_ts, chunk_id))
}
