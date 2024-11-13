// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

// Require "debug_assertions" to ensure that the tracer codes are not in
// release build.
#![cfg(all(debug_assertions, feature = "debug-trace"))]

use std::{
    collections::{hash_map::Entry, HashMap},
    sync::Arc,
};

use dashmap::DashMap;

#[derive(Clone, Debug)]
pub enum MemTableAction {
    Write {
        log_idx: u64,
        mem_tbl_size: u64,
        txn_files_size: u64,
    },
    Switch {
        log_idx: u64,
        mem_tbl_ver: u64,
        mem_tbl_size: u64,
        txn_files_size: u64,
    },
}

type MemTableMap =
    DashMap<u64 /* region_id */, Arc<DashMap<u64 /* store_id */, Vec<MemTableAction>>>>;

#[derive(Default)]
pub struct Tracer {
    mem_tables: MemTableMap,
}

lazy_static::lazy_static! {
    pub static ref TRACER: Tracer = Tracer::default();
}

impl Tracer {
    pub fn trace_mem_table(&self, region_id: u64, store_id: u64, action: MemTableAction) {
        let store_map = self
            .mem_tables
            .entry(region_id)
            .or_default()
            .value()
            .clone();
        store_map.entry(store_id).or_default().push(action);
    }

    pub fn get_mem_table_actions(
        &self,
        region_id: u64,
    ) -> Vec<(u64 /* store_id */, Vec<MemTableAction>)> {
        let Some(store_map) = self.mem_tables.get(&region_id).map(|x| x.value().clone()) else {
            return vec![];
        };
        store_map
            .iter()
            .map(|r| (*r.key(), r.value().clone()))
            .collect()
    }

    // Note: this method will block the `mem_tables`.
    pub fn verify_mem_table_actions(&self) {
        // For write mem tables actions with same log index, the size must be the same.
        let mut region_err: Option<(u64 /* region_id */, u64 /* log_idx */)> = None;
        'OUTER: for r in self.mem_tables.iter() {
            let region_id = *r.key();
            let store_map = r.value().clone();
            drop(r);

            let mut m: HashMap<
                u64, // log_idx
                (u64 /* mem_tbl_size */, u64 /* txn_files_size */),
            > = HashMap::new();
            for r in store_map.iter() {
                let actions = r.value();
                for act in actions {
                    if let MemTableAction::Write {
                        log_idx,
                        mem_tbl_size,
                        txn_files_size,
                    } = act
                    {
                        let size = (*mem_tbl_size, *txn_files_size);
                        match m.entry(*log_idx) {
                            Entry::Occupied(e) => {
                                if *e.get() != size {
                                    region_err = Some((region_id, *log_idx));
                                    break 'OUTER;
                                }
                            }
                            Entry::Vacant(e) => {
                                e.insert(size);
                            }
                        }
                    }
                }
            }
        }

        if let Some((region_id, log_idx)) = region_err {
            let store_map = self.mem_tables.get(&region_id).unwrap();
            panic!(
                "mem table size not match, region {}, log_idx {}, actions {:?}",
                region_id,
                log_idx,
                store_map.value()
            );
        }
    }
}
