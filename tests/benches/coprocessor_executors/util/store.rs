// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use tikv::storage::txn::{FixtureStore, Store};

/// `MemStore` is a store provider that operates directly over a BTreeMap.
#[allow(dead_code)]
pub type MemStore = FixtureStore;

#[allow(dead_code)]
pub trait StoreDescriber {
    /// Describes a store for Criterion to output.
    fn name() -> String;
}

impl<S: Store> StoreDescriber for S {
    default fn name() -> String {
        unimplemented!()
    }
}

impl StoreDescriber for MemStore {
    fn name() -> String {
        "Memory".to_owned()
    }
}
