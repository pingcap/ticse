// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

// Require "debug_assertions" to ensure that the tracer codes are not in
// release build.
#![cfg(all(debug_assertions, feature = "debug-trace-mem-table"))]

use std::sync::{Arc, Mutex};

use crossbeam::queue::ArrayQueue;
use dashmap::{mapref::entry::Entry, DashMap};
use log_wrappers::hex_encode;
use crate::Shard;
use crate::table::memtable;

const RAFT_LOG_QUEUE_CAP: usize = 1024;

#[derive(Clone, Debug)]
pub enum MemTableAction {
    Write {
        store_id: u64,
        skl_size: u64,
        txn_files_size: u64,
        mem_tbl_size: u64,
    },
    Switch {
        store_id: u64,
        mem_tbl_ver: u64,
        mem_tbl_size: u64,
        txn_files_size: u64,
    },
}

impl MemTableAction {
    fn is_match(&self, other: &Self) -> bool {
        match (self, other) {
            (
                Self::Write {
                    mem_tbl_size: ma,
                    txn_files_size: ta,
                    ..
                },
                Self::Write {
                    mem_tbl_size: mb,
                    txn_files_size: tb,
                    ..
                },
            ) => *ma == *mb && *ta == *tb,
            (
                Self::Switch {
                    mem_tbl_ver: va,
                    mem_tbl_size: ma,
                    txn_files_size: ta,
                    ..
                },
                Self::Switch {
                    mem_tbl_ver: vb,
                    mem_tbl_size: mb,
                    txn_files_size: tb,
                    ..
                },
            ) => *va == *vb && *ma == *mb && *ta == *tb,
            _ => false,
        }
    }

    fn store_id(&self) -> u64 {
        match self {
            Self::Write { store_id, .. } => *store_id,
            Self::Switch { store_id, .. } => *store_id,
        }
    }
}

type MemTableMap =
DashMap<u64 /* region_id */, Arc<DashMap<u64 /* log_idx */, MemTableAction>>>;

struct RaftLog {
    region_id: u64,
    store_id: u64,
    log_idx: u64,
    data: Vec<u8>,
}

pub struct Tracer {
    mem_tables: MemTableMap,

    raft_log_queue: ArrayQueue<RaftLog>,
    raft_log_printer: Mutex<Option<fn(&[u8]) -> String>>,
}

impl Default for Tracer {
    fn default() -> Self {
        Self {
            mem_tables: Default::default(),
            raft_log_queue: ArrayQueue::new(RAFT_LOG_QUEUE_CAP),
            raft_log_printer: Mutex::new(None),
        }
    }
}

lazy_static::lazy_static! {
    pub static ref TRACER: Tracer = Tracer::default();
}

impl Tracer {
    pub fn trace_mem_table(
        &self,
        region_id: u64,
        log_idx: u64,
        action: MemTableAction,
        raft_log: &[u8],
    ) {
        let store_id = action.store_id();
        let region_map = self
            .mem_tables
            .entry(region_id)
            .or_default()
            .value()
            .clone();
        match region_map.entry(log_idx) {
            Entry::Occupied(e) => {
                let previous = e.get();
                if !previous.is_match(&action) {
                    error!(
                        "mem table action mismatch, region {}, log_idx {}, previous {:?}, incoming {:?}",
                        region_id, log_idx, previous, action
                    );
                    drop(e);

                    let actions = self.get_mem_table_actions(region_id);
                    info!("mem table actions: region {}: {:?}", region_id, actions);

                    let raft_logs = self.drain_raft_logs(region_id, log_idx);
                    for rl in raft_logs {
                        info!(
                            "raft log: store {}, data {}",
                            rl.store_id,
                            hex_encode(&rl.data)
                        );
                    }
                    info!("raft log incoming: {}", hex_encode(raft_log));

                    panic!("mem table action mismatch");
                }
            }
            Entry::Vacant(e) => {
                e.insert(action);
            }
        }

        self.raft_log_queue.force_push(RaftLog {
            region_id,
            store_id,
            log_idx,
            data: raft_log.to_vec(),
        });
    }

    pub fn get_mem_table_actions(
        &self,
        region_id: u64,
    ) -> Vec<(u64 /* log_idx */, MemTableAction)> {
        let Some(region_map) = self.mem_tables.get(&region_id).map(|x| x.value().clone()) else {
            return vec![];
        };
        let mut actions = region_map
            .iter()
            .map(|r| (*r.key(), r.value().clone()))
            .collect::<Vec<_>>();
        actions.sort_unstable_by_key(|x| (x.0, x.1.store_id()));
        actions
    }

    pub fn set_raft_log_printer(&self, printer: fn(&[u8]) -> String) {
        *self.raft_log_printer.lock().unwrap() = Some(printer);
    }

    fn drain_raft_logs(&self, region_id: u64, log_idx: u64) -> Vec<RaftLog> {
        let mut res = vec![];
        while let Some(raft_log) = self.raft_log_queue.pop() {
            if raft_log.region_id == region_id && raft_log.log_idx == log_idx {
                res.push(raft_log);
            }
        }
        res
    }
}

pub(crate) fn trace_write_mem_table(
    shard: &Shard,
    mem_tbl: &memtable::CfTable,
    mem_tbl_size: usize,
    log_idx: u64,
    raft_log: &[u8],
) {
    let action = MemTableAction::Write {
        store_id: shard.engine_id,
        skl_size: mem_tbl.skl_size(),
        mem_tbl_size: mem_tbl.size(),
        txn_files_size: mem_tbl.txn_files_size(),
    };
    TRACER.trace_mem_table(shard.id, log_idx, action, raft_log);
}

pub(crate) fn dump_mem_table_actions(region_id: u64) {
    let actions = TRACER.get_mem_table_actions(region_id);
    info!("mem table actions: region {}: {:?}", region_id, actions);
}
