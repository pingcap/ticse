// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2023 PingCAP, Inc.

use std::sync::{Arc, Mutex};

use fail::fail_point;
use kvenginepb::ChangeSet;
use tikv_util::{
    info, mpsc,
    mpsc::{Receiver, Sender},
};

use crate::store::{BlackList, Callback, StoreMsg};

#[derive(Clone)]
pub struct Engines {
    pub kv: kvengine::Engine,
    pub raft: rfengine::RfEngine,
    #[allow(clippy::type_complexity)]
    pub meta_change_channel: Arc<Mutex<Option<(Sender<StoreMsg>, Receiver<StoreMsg>)>>>,
    pub black_list: Option<BlackList>,
}

impl Engines {
    pub fn new(
        kv: kvengine::Engine,
        raft: rfengine::RfEngine,
        meta_change_channel: (Sender<StoreMsg>, Receiver<StoreMsg>),
        black_list: Option<BlackList>,
    ) -> Self {
        Self {
            kv,
            raft,
            meta_change_channel: Arc::new(Mutex::new(Some(meta_change_channel))),
            black_list,
        }
    }
}

#[derive(Clone)]
pub struct MetaChangeListener {
    pub sender: mpsc::Sender<StoreMsg>,
}

impl kvengine::MetaChangeListener for MetaChangeListener {
    fn on_change_set(&self, cs: ChangeSet) {
        fail_point!("rfstore_before_publish_flush", cs.has_flush(), |_| ());
        fail_point!(
            "rfstore_before_publish_row_compaction",
            cs.has_compaction() && !cs.get_compaction().get_table_creates().is_empty(),
            |_| ()
        );
        self.send(StoreMsg::GenerateEngineChangeSet(cs, Callback::None));
    }

    fn on_columnar_gc(&self, cs: ChangeSet, task_id: u64) {
        self.send(StoreMsg::ColumnarGcFinished(cs, task_id));
    }
}

impl MetaChangeListener {
    fn send(&self, msg: StoreMsg) {
        if let Err(e) = self.sender.send(msg) {
            info!(
                "failed to to send meta change message, are we shutting down?";
                "err" => ?e,
            )
        }
    }
}
